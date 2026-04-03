//! gRPC-based network implementation for RAFT communication.
//!
//! This module provides the network layer for RAFT RPCs between cluster nodes.

use crate::raft::types::{Node, NodeId, Response, SerializableRelayMessage, TypeConfig};
use resilient_relay_proto::raft::raft_service_client::RaftServiceClient;
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, SnapshotMismatch, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tonic::transport::Channel;

/// Error type for forwarding operations.
#[derive(Error, Debug)]
pub enum ForwardError {
    #[error("No leader available")]
    NoLeader,

    #[error("Network error: {0}")]
    Network(String),

    #[error("Remote error: {0}")]
    Remote(String),
}

/// Trait for forwarding enqueue requests to the leader.
///
/// This abstracts the network transport used for forwarding, allowing
/// different implementations for production (gRPC) and testing (turmoil).
#[async_trait::async_trait]
pub trait Forwarder: Send + Sync + 'static {
    /// Forward an enqueue request to the specified target address.
    async fn forward_enqueue(
        &self,
        target_addr: &str,
        message: SerializableRelayMessage,
    ) -> Result<Response, ForwardError>;

    /// Forward a batch of enqueue requests to the specified target address.
    /// Returns a Response for each message in the batch.
    async fn forward_enqueue_batch(
        &self,
        target_addr: &str,
        messages: Vec<SerializableRelayMessage>,
    ) -> Result<Vec<Response>, ForwardError>;
}

/// gRPC-based forwarder implementation.
#[derive(Clone)]
pub struct GrpcForwarder;

impl GrpcForwarder {
    pub fn new() -> Self {
        Self
    }
}

impl Default for GrpcForwarder {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Forwarder for GrpcForwarder {
    async fn forward_enqueue(
        &self,
        target_addr: &str,
        message: SerializableRelayMessage,
    ) -> Result<Response, ForwardError> {
        // Create connection
        let endpoint = tonic::transport::Endpoint::from_shared(target_addr.to_string())
            .map_err(|e| ForwardError::Network(e.to_string()))?
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(30));

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let mut client = RaftServiceClient::new(channel);

        // Serialize the message
        let payload = bincode::serialize(&message)
            .map_err(|e| ForwardError::Network(format!("serialization error: {}", e)))?;

        let request = resilient_relay_proto::raft::ForwardEnqueueRequest { payload };

        match client.forward_enqueue(request).await {
            Ok(response) => {
                let resp = response.into_inner();
                if resp.success {
                    Ok(Response::Enqueued {
                        sequence_id: resp.sequence_id,
                    })
                } else if resp.duplicate {
                    Ok(Response::Duplicate)
                } else if resp.queue_full {
                    Ok(Response::QueueFull)
                } else {
                    Ok(Response::Error(resp.error))
                }
            }
            Err(status) => Err(ForwardError::Remote(status.message().to_string())),
        }
    }

    async fn forward_enqueue_batch(
        &self,
        target_addr: &str,
        messages: Vec<SerializableRelayMessage>,
    ) -> Result<Vec<Response>, ForwardError> {
        if messages.is_empty() {
            return Ok(vec![]);
        }

        // Create connection
        let endpoint = tonic::transport::Endpoint::from_shared(target_addr.to_string())
            .map_err(|e| ForwardError::Network(e.to_string()))?
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(60)); // Longer timeout for batches

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| ForwardError::Network(e.to_string()))?;

        let mut client = RaftServiceClient::new(channel);

        // Serialize all messages
        let payloads: Result<Vec<Vec<u8>>, _> = messages
            .iter()
            .map(|m| bincode::serialize(m))
            .collect();
        let payloads = payloads
            .map_err(|e| ForwardError::Network(format!("serialization error: {}", e)))?;

        let request = resilient_relay_proto::raft::ForwardEnqueueBatchRequest { payloads };

        match client.forward_enqueue_batch(request).await {
            Ok(response) => {
                let resp = response.into_inner();
                let results: Vec<Response> = resp
                    .results
                    .into_iter()
                    .map(|r| {
                        if r.success {
                            Response::Enqueued {
                                sequence_id: r.sequence_id,
                            }
                        } else if r.duplicate {
                            Response::Duplicate
                        } else if r.queue_full {
                            Response::QueueFull
                        } else {
                            Response::Error(r.error)
                        }
                    })
                    .collect();
                Ok(results)
            }
            Err(status) => Err(ForwardError::Remote(status.message().to_string())),
        }
    }
}

/// Result of probing a peer for cluster status.
#[derive(Debug, Clone)]
pub struct PeerStatus {
    /// The peer's node ID.
    pub node_id: NodeId,
    /// The peer's current term.
    pub current_term: u64,
    /// Whether the peer is currently the leader.
    pub is_leader: bool,
    /// Whether the peer has a valid cluster membership.
    pub has_membership: bool,
    /// Current voter IDs if the peer has membership.
    pub voter_ids: Vec<u64>,
}

/// Result of a join cluster request.
#[derive(Debug, Clone)]
pub struct JoinResult {
    /// Whether the join was successful.
    pub success: bool,
    /// Error message if not successful.
    pub error: Option<String>,
    /// If this node wasn't the leader, the leader's address.
    pub leader_addr: Option<String>,
}

/// Request to join an existing cluster.
///
/// This sends a join request to a peer. If the peer is the leader, it will
/// add the new node as a learner. If not, it will return the leader's address.
///
/// Returns None if the peer is unreachable.
pub async fn request_join_cluster(
    peer_addr: &str,
    node_id: u64,
    rpc_addr: &str,
) -> Option<JoinResult> {
    let endpoint = match tonic::transport::Endpoint::from_shared(peer_addr.to_string()) {
        Ok(e) => e.connect_timeout(std::time::Duration::from_secs(5)),
        Err(_) => return None,
    };

    let channel = match endpoint.connect().await {
        Ok(c) => c,
        Err(_) => return None,
    };

    let mut client = RaftServiceClient::new(channel);

    let request = resilient_relay_proto::raft::JoinClusterRequest {
        node_id,
        rpc_addr: rpc_addr.to_string(),
    };

    match client.join_cluster(request).await {
        Ok(response) => {
            let resp = response.into_inner();
            Some(JoinResult {
                success: resp.success,
                error: if resp.error.is_empty() {
                    None
                } else {
                    Some(resp.error)
                },
                leader_addr: if resp.leader_addr.is_empty() {
                    None
                } else {
                    Some(resp.leader_addr)
                },
            })
        }
        Err(e) => {
            tracing::debug!("Join cluster request failed: {}", e);
            None
        }
    }
}

/// Probe a peer to get its full cluster status.
///
/// This queries the peer's current state including:
/// - Whether it's the leader
/// - Whether it has valid cluster membership
/// - Current voter IDs
///
/// Returns None if the peer is unreachable or fails to respond.
pub async fn probe_peer_status(peer_addr: &str) -> Option<PeerStatus> {
    let endpoint = match tonic::transport::Endpoint::from_shared(peer_addr.to_string()) {
        Ok(e) => e.connect_timeout(std::time::Duration::from_secs(2)),
        Err(_) => return None,
    };

    let channel = match endpoint.connect().await {
        Ok(c) => c,
        Err(_) => return None,
    };

    let mut client = RaftServiceClient::new(channel);

    let request = resilient_relay_proto::raft::GetStatusRequest {};

    match client.get_status(request).await {
        Ok(response) => {
            let resp = response.into_inner();
            Some(PeerStatus {
                node_id: resp.node_id,
                current_term: resp.current_term,
                is_leader: resp.is_leader,
                has_membership: resp.has_membership,
                voter_ids: resp.voter_ids,
            })
        }
        Err(_) => None,
    }
}

/// gRPC network factory for creating RAFT network connections.
pub struct GrpcNetworkFactory {
    /// Connection cache for reusing connections.
    connections: Arc<RwLock<HashMap<NodeId, RaftServiceClient<Channel>>>>,
}

impl GrpcNetworkFactory {
    /// Create a new gRPC network factory.
    pub fn new() -> Self {
        Self {
            connections: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for GrpcNetworkFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl RaftNetworkFactory<TypeConfig> for GrpcNetworkFactory {
    type Network = GrpcNetwork;

    async fn new_client(&mut self, target: NodeId, node: &Node) -> Self::Network {
        GrpcNetwork::new(target, node.rpc_addr.clone(), self.connections.clone())
    }
}

/// gRPC network client for RAFT RPCs.
pub struct GrpcNetwork {
    target: NodeId,
    target_addr: String,
    connections: Arc<RwLock<HashMap<NodeId, RaftServiceClient<Channel>>>>,
}

impl GrpcNetwork {
    /// Create a new gRPC network client.
    pub fn new(
        target: NodeId,
        target_addr: String,
        connections: Arc<RwLock<HashMap<NodeId, RaftServiceClient<Channel>>>>,
    ) -> Self {
        Self {
            target,
            target_addr,
            connections,
        }
    }

    /// Get or create a client connection.
    async fn get_client(&self) -> Result<RaftServiceClient<Channel>, NetworkError> {
        // Check cache first
        {
            let cache = self.connections.read();
            if let Some(client) = cache.get(&self.target) {
                return Ok(client.clone());
            }
        }

        // Create new connection
        let endpoint = tonic::transport::Endpoint::from_shared(self.target_addr.clone())
            .map_err(|e| NetworkError::new(&e))?
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(30));

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| NetworkError::new(&e))?;

        // 256MB message size limit to handle large RAFT replication batches
        const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;
        let client = RaftServiceClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE);

        // Cache the connection
        self.connections.write().insert(self.target, client.clone());

        Ok(client)
    }

    /// Clear the cached connection for this target.
    fn clear_connection(&self) {
        self.connections.write().remove(&self.target);
    }
}

impl RaftNetwork<TypeConfig> for GrpcNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        let mut client = self
            .get_client()
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;

        // Serialize the request
        let payload =
            bincode::serialize(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let request = resilient_relay_proto::raft::AppendEntriesRequest { payload };

        match client.append_entries(request).await {
            Ok(response) => {
                let payload = response.into_inner().payload;
                let resp: AppendEntriesResponse<NodeId> = bincode::deserialize(&payload)
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                Ok(resp)
            }
            Err(status) => {
                self.clear_connection();
                Err(RPCError::Network(NetworkError::new(&status)))
            }
        }
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, InstallSnapshotError>>,
    > {
        let mut client = self
            .get_client()
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;

        let payload =
            bincode::serialize(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let request = resilient_relay_proto::raft::InstallSnapshotRequest { payload };

        match client.install_snapshot(request).await {
            Ok(response) => {
                let payload = response.into_inner().payload;
                let resp: InstallSnapshotResponse<NodeId> = bincode::deserialize(&payload)
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                Ok(resp)
            }
            Err(status) => {
                self.clear_connection();
                // Check if this is a snapshot mismatch error - if so, return RemoteError
                // so openraft knows to restart the snapshot transfer from the beginning
                let msg = status.message();
                if msg.contains("snapshot segment id mismatch") {
                    use openraft::error::RemoteError;
                    Err(RPCError::RemoteError(RemoteError::new(
                        self.target,
                        RaftError::APIError(InstallSnapshotError::SnapshotMismatch(
                            SnapshotMismatch {
                                expect: openraft::SnapshotSegmentId {
                                    id: Default::default(),
                                    offset: 0,
                                },
                                got: openraft::SnapshotSegmentId {
                                    id: Default::default(),
                                    offset: 1, // Non-zero to indicate mismatch
                                },
                            },
                        )),
                    )))
                } else {
                    Err(RPCError::Network(NetworkError::new(&status)))
                }
            }
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        let mut client = self
            .get_client()
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;

        let payload =
            bincode::serialize(&rpc).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;

        let request = resilient_relay_proto::raft::VoteRequest { payload };

        match client.vote(request).await {
            Ok(response) => {
                let payload = response.into_inner().payload;
                let resp: VoteResponse<NodeId> = bincode::deserialize(&payload)
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                Ok(resp)
            }
            Err(status) => {
                self.clear_connection();
                Err(RPCError::Network(NetworkError::new(&status)))
            }
        }
    }
}
