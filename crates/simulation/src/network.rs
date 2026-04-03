//! Turmoil-compatible network implementation for RAFT.
//!
//! This module provides a network layer that uses turmoil's simulated
//! TCP for RAFT communication, enabling deterministic network testing.

use resilient_relay_core::raft::network::{ForwardError, Forwarder};
use resilient_relay_core::raft::types::{
    Command, Node, NodeId, Response, SerializableRelayMessage, TypeConfig,
};
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// RPC type identifier for the wire protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RpcType {
    Vote = 1,
    AppendEntries = 2,
    InstallSnapshot = 3,
    ForwardEnqueue = 4,
    ForwardAck = 5,
    ForwardNack = 6,
    /// Generic command forwarding for any Command type.
    ForwardCommand = 7,
}

impl TryFrom<u8> for RpcType {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(RpcType::Vote),
            2 => Ok(RpcType::AppendEntries),
            3 => Ok(RpcType::InstallSnapshot),
            4 => Ok(RpcType::ForwardEnqueue),
            5 => Ok(RpcType::ForwardAck),
            6 => Ok(RpcType::ForwardNack),
            7 => Ok(RpcType::ForwardCommand),
            _ => Err(()),
        }
    }
}

/// Backoff state for connection retries.
struct BackoffState {
    backoff_until: Option<Instant>,
    current_backoff: Duration,
    failures: u32,
}

impl BackoffState {
    const MIN_BACKOFF: Duration = Duration::from_millis(10);
    const MAX_BACKOFF: Duration = Duration::from_millis(100);

    fn new() -> Self {
        Self {
            backoff_until: None,
            current_backoff: Self::MIN_BACKOFF,
            failures: 0,
        }
    }

    /// Returns the remaining backoff duration if we should wait, None if ready to proceed.
    fn remaining_backoff(&self) -> Option<Duration> {
        if let Some(until) = self.backoff_until {
            let now = Instant::now();
            if now < until {
                Some(until - now)
            } else {
                None
            }
        } else {
            None
        }
    }

    fn record_failure(&mut self) {
        self.failures += 1;
        self.current_backoff = std::cmp::min(self.current_backoff * 2, Self::MAX_BACKOFF);
        self.backoff_until = Some(Instant::now() + self.current_backoff);
    }

    fn record_success(&mut self) {
        self.failures = 0;
        self.current_backoff = Self::MIN_BACKOFF;
        self.backoff_until = None;
    }
}

/// Turmoil-compatible RAFT network factory.
pub struct TurmoilNetworkFactory;

impl TurmoilNetworkFactory {
    /// Create a new turmoil network factory.
    pub fn new() -> Self {
        Self
    }
}

impl Default for TurmoilNetworkFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl RaftNetworkFactory<TypeConfig> for TurmoilNetworkFactory {
    type Network = TurmoilNetwork;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> Self::Network {
        TurmoilNetwork::new(target, node.rpc_addr.clone())
    }
}

/// Turmoil-compatible RAFT network client.
pub struct TurmoilNetwork {
    #[allow(dead_code)] // Stored for potential debugging/logging
    target: NodeId,
    target_addr: String,
    connection: Mutex<Option<turmoil::net::TcpStream>>,
    backoff: Mutex<BackoffState>,
}

impl TurmoilNetwork {
    /// Create a new turmoil network client.
    pub fn new(target: NodeId, target_addr: String) -> Self {
        Self {
            target,
            target_addr,
            connection: Mutex::new(None),
            backoff: Mutex::new(BackoffState::new()),
        }
    }

    /// Parse address from "host:port" format into (host, port) tuple.
    fn parse_addr(addr: &str) -> Result<(String, u16), NetworkError> {
        // Strip any http:// or https:// prefix
        let addr = addr
            .trim_start_matches("http://")
            .trim_start_matches("https://");

        let parts: Vec<&str> = addr.split(':').collect();
        if parts.len() != 2 {
            return Err(NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Invalid address format: {}", addr),
            )));
        }

        let host = parts[0].to_string();
        let port: u16 = parts[1].parse().map_err(|_| {
            NetworkError::new(&std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Invalid port in address: {}", addr),
            ))
        })?;

        Ok((host, port))
    }

    /// Get or create a connection.
    async fn get_connection(&self) -> Result<turmoil::net::TcpStream, NetworkError> {
        // Check backoff - IMPORTANT: sleep instead of returning error to let turmoil advance time
        {
            let backoff = self.backoff.lock().await;
            if let Some(remaining) = backoff.remaining_backoff() {
                drop(backoff); // Release lock before sleeping
                tokio::time::sleep(remaining).await;
            }
        }

        // Try to reuse existing connection
        {
            let mut conn_guard = self.connection.lock().await;
            if let Some(conn) = conn_guard.take() {
                return Ok(conn);
            }
        }

        // Create new connection
        let (host, port) = Self::parse_addr(&self.target_addr)?;
        match turmoil::net::TcpStream::connect((host.as_str(), port)).await {
            Ok(stream) => {
                self.backoff.lock().await.record_success();
                Ok(stream)
            }
            Err(e) => {
                self.backoff.lock().await.record_failure();
                Err(NetworkError::new(&e))
            }
        }
    }

    /// Return a connection to the pool.
    async fn return_connection(&self, stream: turmoil::net::TcpStream) {
        *self.connection.lock().await = Some(stream);
    }

    /// Clear the cached connection.
    async fn clear_connection(&self) {
        *self.connection.lock().await = None;
    }

    /// Send an RPC and receive a response.
    async fn send_rpc<Req, Resp>(
        &self,
        rpc_type: RpcType,
        request: &Req,
    ) -> Result<Resp, NetworkError>
    where
        Req: serde::Serialize,
        Resp: serde::de::DeserializeOwned,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = self.get_connection().await?;

        // Serialize request
        let payload = bincode::serialize(request).map_err(|e| NetworkError::new(&e))?;

        // Write: [rpc_type: 1 byte][length: 4 bytes][payload]
        let mut header = [0u8; 5];
        header[0] = rpc_type as u8;
        header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());

        if let Err(e) = stream.write_all(&header).await {
            self.clear_connection().await;
            return Err(NetworkError::new(&e));
        }

        if let Err(e) = stream.write_all(&payload).await {
            self.clear_connection().await;
            return Err(NetworkError::new(&e));
        }

        // Read response: [length: 4 bytes][payload]
        let mut len_buf = [0u8; 4];
        if let Err(e) = stream.read_exact(&mut len_buf).await {
            self.clear_connection().await;
            return Err(NetworkError::new(&e));
        }

        let len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; len];
        if let Err(e) = stream.read_exact(&mut resp_buf).await {
            self.clear_connection().await;
            return Err(NetworkError::new(&e));
        }

        // Return connection to pool
        self.return_connection(stream).await;

        // Deserialize response
        let response: Resp = bincode::deserialize(&resp_buf).map_err(|e| NetworkError::new(&e))?;

        Ok(response)
    }
}

impl RaftNetwork<TypeConfig> for TurmoilNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        self.send_rpc(RpcType::AppendEntries, &rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, InstallSnapshotError>>,
    > {
        self.send_rpc(RpcType::InstallSnapshot, &rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        self.send_rpc(RpcType::Vote, &rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

/// Turmoil-compatible forwarder for testing.
///
/// Implements the Forwarder trait using turmoil's simulated TCP,
/// allowing leader forwarding to work in simulation tests.
#[derive(Clone)]
pub struct TurmoilForwarder;

impl TurmoilForwarder {
    pub fn new() -> Self {
        Self
    }

    /// Forward an ack command to the leader.
    pub async fn forward_ack(
        &self,
        target_addr: &str,
        sequence_id: u64,
    ) -> Result<Response, ForwardError> {
        self.forward_rpc(target_addr, RpcType::ForwardAck, &sequence_id)
            .await
    }

    /// Forward a nack command to the leader.
    pub async fn forward_nack(
        &self,
        target_addr: &str,
        sequence_id: u64,
        error: String,
    ) -> Result<Response, ForwardError> {
        self.forward_rpc(target_addr, RpcType::ForwardNack, &(sequence_id, error))
            .await
    }

    /// Forward any RAFT command to the leader.
    ///
    /// Used for forwarding ForwardedAck/ForwardedNack from a previous leader
    /// that rejoined after partition.
    pub async fn forward_command(
        &self,
        target_addr: &str,
        cmd: &Command,
    ) -> Result<Response, ForwardError> {
        self.forward_rpc(target_addr, RpcType::ForwardCommand, cmd)
            .await
    }

    /// Generic RPC forwarding helper with timeout.
    async fn forward_rpc<T: serde::Serialize>(
        &self,
        target_addr: &str,
        rpc_type: RpcType,
        payload: &T,
    ) -> Result<Response, ForwardError> {
        // Use timeout to prevent hanging on partitioned nodes
        match tokio::time::timeout(
            Duration::from_secs(2),
            self.forward_rpc_inner(target_addr, rpc_type, payload),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ForwardError::Network("forward timeout".to_string())),
        }
    }

    /// Inner implementation of forward_rpc without timeout.
    async fn forward_rpc_inner<T: serde::Serialize>(
        &self,
        target_addr: &str,
        rpc_type: RpcType,
        payload: &T,
    ) -> Result<Response, ForwardError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let addr = target_addr
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        let parts: Vec<&str> = addr.split(':').collect();
        if parts.len() != 2 {
            return Err(ForwardError::Network(format!(
                "Invalid address format: {}",
                addr
            )));
        }

        let host = parts[0];
        let port: u16 = parts[1]
            .parse()
            .map_err(|_| ForwardError::Network(format!("Invalid port in address: {}", addr)))?;

        let mut stream = turmoil::net::TcpStream::connect((host, port))
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let payload_bytes = bincode::serialize(payload)
            .map_err(|e| ForwardError::Network(format!("serialization error: {}", e)))?;

        let mut header = [0u8; 5];
        header[0] = rpc_type as u8;
        header[1..5].copy_from_slice(&(payload_bytes.len() as u32).to_be_bytes());

        stream
            .write_all(&header)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;
        stream
            .write_all(&payload_bytes)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let mut len_buf = [0u8; 4];
        stream
            .read_exact(&mut len_buf)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; len];
        stream
            .read_exact(&mut resp_buf)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let response: Response = bincode::deserialize(&resp_buf)
            .map_err(|e| ForwardError::Network(format!("deserialization error: {}", e)))?;

        Ok(response)
    }
}

impl Default for TurmoilForwarder {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Forwarder for TurmoilForwarder {
    async fn forward_enqueue(
        &self,
        target_addr: &str,
        message: SerializableRelayMessage,
    ) -> Result<Response, ForwardError> {
        // Use timeout to prevent hanging on partitioned nodes
        match tokio::time::timeout(
            Duration::from_secs(2),
            self.forward_enqueue_inner(target_addr, message),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ForwardError::Network("forward timeout".to_string())),
        }
    }

    async fn forward_enqueue_batch(
        &self,
        target_addr: &str,
        messages: Vec<SerializableRelayMessage>,
    ) -> Result<Vec<Response>, ForwardError> {
        // For simulation, just forward each message individually
        // Production uses a proper batch RPC, but turmoil tests don't need that optimization
        let mut results = Vec::with_capacity(messages.len());
        for message in messages {
            let response = self.forward_enqueue(target_addr, message).await?;
            results.push(response);
        }
        Ok(results)
    }
}

impl TurmoilForwarder {
    /// Inner implementation of forward_enqueue without timeout.
    async fn forward_enqueue_inner(
        &self,
        target_addr: &str,
        message: SerializableRelayMessage,
    ) -> Result<Response, ForwardError> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Parse address (strip http:// prefix if present)
        let addr = target_addr
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        let parts: Vec<&str> = addr.split(':').collect();
        if parts.len() != 2 {
            return Err(ForwardError::Network(format!(
                "Invalid address format: {}",
                addr
            )));
        }

        let host = parts[0];
        let port: u16 = parts[1]
            .parse()
            .map_err(|_| ForwardError::Network(format!("Invalid port in address: {}", addr)))?;

        // Connect using turmoil
        let mut stream = turmoil::net::TcpStream::connect((host, port))
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        // Serialize message
        let payload = bincode::serialize(&message)
            .map_err(|e| ForwardError::Network(format!("serialization error: {}", e)))?;

        // Write: [rpc_type: 1 byte][length: 4 bytes][payload]
        let mut header = [0u8; 5];
        header[0] = RpcType::ForwardEnqueue as u8;
        header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());

        stream
            .write_all(&header)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;
        stream
            .write_all(&payload)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        // Read response: [length: 4 bytes][payload]
        let mut len_buf = [0u8; 4];
        stream
            .read_exact(&mut len_buf)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_buf = vec![0u8; len];
        stream
            .read_exact(&mut resp_buf)
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        // Deserialize response
        let response: Response = bincode::deserialize(&resp_buf)
            .map_err(|e| ForwardError::Network(format!("deserialization error: {}", e)))?;

        Ok(response)
    }
}

/// Turmoil RAFT server that handles incoming RPCs.
pub async fn serve_raft_turmoil(
    raft: Arc<openraft::Raft<TypeConfig>>,
    port: u16,
) -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = turmoil::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)).await?;

    loop {
        let (mut stream, _addr) = listener.accept().await?;
        let raft = raft.clone();

        tokio::spawn(async move {
            loop {
                // Read header: [rpc_type: 1 byte][length: 4 bytes]
                let mut header = [0u8; 5];
                if stream.read_exact(&mut header).await.is_err() {
                    break;
                }

                let rpc_type = match RpcType::try_from(header[0]) {
                    Ok(t) => t,
                    Err(_) => break,
                };

                let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;

                // Read payload
                let mut payload = vec![0u8; len];
                if stream.read_exact(&mut payload).await.is_err() {
                    break;
                }

                // Handle RPC
                let response = match rpc_type {
                    RpcType::Vote => {
                        let req: VoteRequest<NodeId> = match bincode::deserialize(&payload) {
                            Ok(r) => r,
                            Err(_) => break,
                        };
                        match raft.vote(req).await {
                            Ok(resp) => bincode::serialize(&resp).unwrap_or_default(),
                            Err(_) => break,
                        }
                    }
                    RpcType::AppendEntries => {
                        let req: AppendEntriesRequest<TypeConfig> =
                            match bincode::deserialize(&payload) {
                                Ok(r) => r,
                                Err(_) => break,
                            };
                        match raft.append_entries(req).await {
                            Ok(resp) => bincode::serialize(&resp).unwrap_or_default(),
                            Err(_) => break,
                        }
                    }
                    RpcType::InstallSnapshot => {
                        let req: InstallSnapshotRequest<TypeConfig> =
                            match bincode::deserialize(&payload) {
                                Ok(r) => r,
                                Err(_) => break,
                            };
                        match raft.install_snapshot(req).await {
                            Ok(resp) => bincode::serialize(&resp).unwrap_or_default(),
                            Err(_) => break,
                        }
                    }
                    RpcType::ForwardEnqueue => {
                        let message: SerializableRelayMessage = match bincode::deserialize(&payload)
                        {
                            Ok(m) => m,
                            Err(_) => break,
                        };
                        let cmd = Command::Enqueue { message };
                        let response: Response = match raft.client_write(cmd).await {
                            Ok(result) => result.data,
                            Err(e) => Response::Error(e.to_string()),
                        };
                        bincode::serialize(&response).unwrap_or_default()
                    }
                    RpcType::ForwardAck => {
                        let sequence_id: u64 = match bincode::deserialize(&payload) {
                            Ok(s) => s,
                            Err(_) => break,
                        };
                        let cmd = Command::Ack { sequence_id };
                        let response: Response = match raft.client_write(cmd).await {
                            Ok(result) => result.data,
                            Err(e) => Response::Error(e.to_string()),
                        };
                        bincode::serialize(&response).unwrap_or_default()
                    }
                    RpcType::ForwardNack => {
                        let (sequence_id, error): (u64, String) =
                            match bincode::deserialize(&payload) {
                                Ok(s) => s,
                                Err(_) => break,
                            };
                        let cmd = Command::Nack { sequence_id, error };
                        let response: Response = match raft.client_write(cmd).await {
                            Ok(result) => result.data,
                            Err(e) => Response::Error(e.to_string()),
                        };
                        bincode::serialize(&response).unwrap_or_default()
                    }
                    RpcType::ForwardCommand => {
                        let cmd: Command = match bincode::deserialize(&payload) {
                            Ok(c) => c,
                            Err(_) => break,
                        };
                        let response: Response = match raft.client_write(cmd).await {
                            Ok(result) => result.data,
                            Err(e) => Response::Error(e.to_string()),
                        };
                        bincode::serialize(&response).unwrap_or_default()
                    }
                };

                // Write response: [length: 4 bytes][payload]
                let len_bytes = (response.len() as u32).to_be_bytes();
                if stream.write_all(&len_bytes).await.is_err() {
                    break;
                }
                if stream.write_all(&response).await.is_err() {
                    break;
                }
            }
        });
    }
}
