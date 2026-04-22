//! High-level RAFT node wrapper.
//!
//! This module provides a user-friendly API for interacting with the RAFT cluster.

use resilient_relay_types::config::QueueConfig;
use resilient_relay_source::ClusterInfo;
use crate::queue::QueueState;
use crate::raft::network::{ForwardError, Forwarder, GrpcForwarder, GrpcNetworkFactory};
use crate::raft::storage::RocksRaftStorage;
use crate::raft::types::*;
use resilient_relay_proto::RelayMessage;
use metrics_helper_macros::instrument_metrics;
use openraft::error::{ClientWriteError, RaftError as OpenRaftError};
use openraft::storage::Adaptor;
use openraft::Raft as OpenRaft;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use thiserror::Error;

/// Error type for enqueue operations.
#[derive(Error, Debug)]
pub enum EnqueueError {
    /// Raft consensus error.
    #[error("Raft error: {0}")]
    Raft(String),

    /// No leader available (caller should buffer locally).
    #[error("No leader available")]
    NoLeader,

    /// Failed to forward to leader.
    #[error("Forward failed: {0}")]
    ForwardFailed(String),

    /// This node is not the leader (for batch operations that don't support forwarding).
    #[error("Not leader, leader is: {leader_id:?}")]
    NotLeader { leader_id: Option<NodeId> },
}

/// Configuration for a RAFT node.
#[derive(Debug, Clone)]
pub struct RaftNodeConfig {
    /// This node's ID.
    pub node_id: NodeId,

    /// This node's RPC address.
    pub rpc_addr: String,

    /// Peer nodes (node_id -> rpc_addr).
    pub peers: Vec<(NodeId, String)>,

    /// Path to the data directory.
    pub data_dir: std::path::PathBuf,

    /// Queue configuration.
    pub queue_config: QueueConfig,
}

impl RaftNodeConfig {
    /// Create a new configuration for a single-node cluster.
    pub fn single_node(node_id: NodeId, rpc_addr: String, data_dir: impl AsRef<Path>) -> Self {
        Self {
            node_id,
            rpc_addr,
            peers: Vec::new(),
            data_dir: data_dir.as_ref().to_path_buf(),
            queue_config: QueueConfig::default(),
        }
    }

    /// Add a peer to the configuration.
    pub fn with_peer(mut self, node_id: NodeId, rpc_addr: String) -> Self {
        self.peers.push((node_id, rpc_addr));
        self
    }

    /// Set the queue configuration.
    pub fn with_queue_config(mut self, config: QueueConfig) -> Self {
        self.queue_config = config;
        self
    }
}

/// A RAFT node for the relay queue.
///
/// Generic over `F`, the forwarder implementation used to forward enqueue
/// requests to the leader when this node is not the leader.
pub struct RaftNode<F: Forwarder = GrpcForwarder> {
    raft: Arc<OpenRaft<TypeConfig>>,
    storage: RocksRaftStorage,
    config: RaftNodeConfig,
    forwarder: Arc<F>,
}

impl RaftNode<GrpcForwarder> {
    /// Create a new RAFT node with the given configuration.
    ///
    /// Uses gRPC for both RAFT communication and leader forwarding.
    pub async fn new(
        config: RaftNodeConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let db = RocksRaftStorage::open_db(&config.data_dir)?;
        let storage = RocksRaftStorage::new(db, config.queue_config.clone())?;

        let raft_config = default_config();
        let network = GrpcNetworkFactory::new();

        // Use Adaptor to convert RaftStorage to the sealed log_store and state_machine traits
        let (log_store, state_machine) = Adaptor::new(storage.clone());

        let raft = OpenRaft::new(
            config.node_id,
            raft_config,
            network,
            log_store,
            state_machine,
        )
        .await?;

        Ok(Self {
            raft: Arc::new(raft),
            storage,
            config,
            forwarder: Arc::new(GrpcForwarder::new()),
        })
    }

    /// Create a RAFT node with a custom network factory (for testing).
    pub async fn with_network<N>(
        config: RaftNodeConfig,
        db: Arc<rocksdb::DB>,
        network: N,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>>
    where
        N: openraft::network::RaftNetworkFactory<TypeConfig>,
    {
        let storage = RocksRaftStorage::new(db, config.queue_config.clone())?;

        let raft_config = default_config();

        // Use Adaptor to convert RaftStorage to the sealed log_store and state_machine traits
        let (log_store, state_machine) = Adaptor::new(storage.clone());

        let raft = OpenRaft::new(
            config.node_id,
            raft_config,
            network,
            log_store,
            state_machine,
        )
        .await?;

        Ok(Self {
            raft: Arc::new(raft),
            storage,
            config,
            forwarder: Arc::new(GrpcForwarder::new()),
        })
    }
}

impl<F: Forwarder> RaftNode<F> {
    /// Create a RAFT node with custom network and forwarder (for testing).
    pub async fn with_network_and_forwarder<N>(
        config: RaftNodeConfig,
        db: Arc<rocksdb::DB>,
        network: N,
        forwarder: F,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>>
    where
        N: openraft::network::RaftNetworkFactory<TypeConfig>,
    {
        let storage = RocksRaftStorage::new(db, config.queue_config.clone())?;

        let raft_config = default_config();

        // Use Adaptor to convert RaftStorage to the sealed log_store and state_machine traits
        let (log_store, state_machine) = Adaptor::new(storage.clone());

        let raft = OpenRaft::new(
            config.node_id,
            raft_config,
            network,
            log_store,
            state_machine,
        )
        .await?;

        Ok(Self {
            raft: Arc::new(raft),
            storage,
            config,
            forwarder: Arc::new(forwarder),
        })
    }

    /// Initialize the cluster with this node and its peers.
    ///
    /// This should only be called once, on one node, when first setting up the cluster.
    /// Before initializing, probes peers to check if a cluster already exists.
    /// If any peer has membership (even without a current leader), skips initialization
    /// to avoid creating a split-brain situation. The existing cluster will eventually
    /// elect a new leader.
    pub async fn initialize_cluster(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Probe all peers to check if a cluster already exists
        for (peer_id, peer_addr) in &self.config.peers {
            if let Some(status) = crate::raft::network::probe_peer_status(peer_addr).await {
                // If ANY peer has membership, a cluster exists - don't create a new one
                // The existing cluster will elect a new leader if needed
                if status.has_membership {
                    tracing::info!(
                        "Existing cluster detected: peer {} has membership with {} voters (leader: {:?}), skipping initialization",
                        peer_id,
                        status.voter_ids.len(),
                        if status.is_leader { Some(peer_id) } else { None }
                    );
                    return Ok(());
                }
            }
        }

        // No peer has membership - this is truly a fresh cluster
        tracing::info!("No existing cluster detected, initializing new cluster");

        let mut members = BTreeMap::new();

        // Add self
        members.insert(
            self.config.node_id,
            Node {
                rpc_addr: self.config.rpc_addr.clone(),
            },
        );

        // Add peers
        for (peer_id, peer_addr) in &self.config.peers {
            members.insert(
                *peer_id,
                Node {
                    rpc_addr: peer_addr.clone(),
                },
            );
        }

        match self.raft.initialize(members).await {
            Ok(_) => {
                tracing::info!("Cluster initialized successfully");
                Ok(())
            }
            Err(e) => {
                // If the node already has state (from replication or a prior
                // initialize), this is not an error — it means we're already
                // part of a cluster. Log and return Ok.
                let err_str = e.to_string();
                if err_str.contains("not allowed")
                    || err_str.contains("already initialized")
                    || err_str.contains("not in clean state")
                {
                    tracing::info!(
                        "Node already has cluster state, skipping initialization: {}",
                        err_str
                    );
                    Ok(())
                } else {
                    Err(e.into())
                }
            }
        }
    }

    /// Enqueue a message for relay.
    ///
    /// This is a consensus operation - the message will be replicated to a majority
    /// of nodes before returning.
    ///
    /// If this node is not the leader, the request is automatically forwarded
    /// to the current leader. If no leader is available, returns `EnqueueError::NoLeader`
    /// and the caller should buffer the message locally.
    ///
    /// Returns the sequence ID if successful, or an error if:
    /// - The message is a duplicate (already enqueued)
    /// - The queue is full
    /// - No leader available
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "enqueue", message.type_url),
    )]
    pub async fn enqueue(&self, message: RelayMessage) -> Result<Response, EnqueueError> {
        // Convert to serializable form for RAFT storage
        let message: SerializableRelayMessage = message.into();
        let cmd = Command::Enqueue {
            message: message.clone(),
        };

        match self.raft.client_write(cmd).await {
            Ok(result) => Ok(result.data),
            Err(raft_err) => {
                // Check if this is a "forward to leader" error
                if let openraft::error::RaftError::APIError(ClientWriteError::ForwardToLeader(
                    forward_info,
                )) = &raft_err
                {
                    // Get leader info
                    let leader_node = forward_info.leader_node.as_ref();

                    if let Some(node) = leader_node {
                        // Forward to leader using the configured forwarder
                        match self
                            .forwarder
                            .forward_enqueue(&node.rpc_addr, message)
                            .await
                        {
                            Ok(response) => return Ok(response),
                            Err(ForwardError::NoLeader) => return Err(EnqueueError::NoLeader),
                            Err(e) => return Err(EnqueueError::ForwardFailed(e.to_string())),
                        }
                    } else {
                        // No leader available
                        return Err(EnqueueError::NoLeader);
                    }
                }

                // Other RAFT errors
                Err(EnqueueError::Raft(raft_err.to_string()))
            }
        }
    }

    /// Enqueue multiple messages in a single RAFT operation.
    ///
    /// This is a throughput optimization - batching N messages into a single
    /// RAFT log entry reduces consensus overhead from N round-trips to 1.
    ///
    /// Returns a BatchResult containing individual results for each message.
    /// If this node is not the leader, falls back to individual enqueues
    /// (which support forwarding to the leader).
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "enqueue_batch")
    )]
    pub async fn enqueue_batch(
        &self,
        messages: Vec<RelayMessage>,
    ) -> Result<Response, EnqueueError> {
        if messages.is_empty() {
            return Ok(Response::BatchResult { results: vec![] });
        }

        // Convert all messages to serializable form
        let serializable: Vec<SerializableRelayMessage> =
            messages.iter().map(|m| m.clone().into()).collect();

        let cmd = Command::EnqueueBatch {
            messages: serializable.clone(),
        };

        match self.raft.client_write(cmd).await {
            Ok(result) => Ok(result.data),
            Err(raft_err) => {
                // If not leader, forward batch to leader
                if let openraft::error::RaftError::APIError(ClientWriteError::ForwardToLeader(
                    forward_info,
                )) = &raft_err
                {
                    // Get leader info
                    let leader_node = forward_info.leader_node.as_ref();

                    if let Some(node) = leader_node {
                        // Forward the entire batch to leader in a single RPC
                        match self
                            .forwarder
                            .forward_enqueue_batch(&node.rpc_addr, serializable)
                            .await
                        {
                            Ok(responses) => {
                                // Convert Vec<Response> to Vec<BatchItemResult>
                                let results: Vec<BatchItemResult> = responses
                                    .into_iter()
                                    .map(|r| match r {
                                        Response::Enqueued { sequence_id } => {
                                            BatchItemResult::Enqueued { sequence_id }
                                        }
                                        Response::Duplicate => BatchItemResult::Duplicate,
                                        Response::QueueFull => BatchItemResult::QueueFull,
                                        Response::Error(msg) => BatchItemResult::Error(msg),
                                        other => BatchItemResult::Error(format!("{:?}", other)),
                                    })
                                    .collect();
                                return Ok(Response::BatchResult { results });
                            }
                            Err(ForwardError::NoLeader) => return Err(EnqueueError::NoLeader),
                            Err(e) => return Err(EnqueueError::ForwardFailed(e.to_string())),
                        }
                    } else {
                        // No leader available
                        return Err(EnqueueError::NoLeader);
                    }
                }
                Err(EnqueueError::Raft(raft_err.to_string()))
            }
        }
    }

    /// Acknowledge a message as successfully relayed.
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "ack")
    )]
    pub async fn ack(
        &self,
        sequence_id: u64,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::Ack { sequence_id };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Acknowledge multiple messages in a single RAFT operation.
    ///
    /// This is a throughput optimization - batching N acks into a single
    /// RAFT log entry reduces consensus overhead from N round-trips to 1.
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "ack_batch")
    )]
    pub async fn ack_batch(
        &self,
        sequence_ids: Vec<u64>,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        if sequence_ids.is_empty() {
            return Ok(Response::AckBatchResult { acked: 0 });
        }
        let cmd = Command::AckBatch { sequence_ids };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Mark a message as failed.
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "nack")
    )]
    pub async fn nack(
        &self,
        sequence_id: u64,
        error: String,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::Nack { sequence_id, error };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Update the current timestamp for dedup expiration.
    pub async fn update_time(
        &self,
        time_secs: u64,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::UpdateTime { time_secs };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Update the last seen timestamp (leader only).
    ///
    /// This is the timestamp of the newest message the leader has processed.
    /// Followers use this to determine if they're ahead of the leader.
    pub async fn update_last_seen(
        &self,
        timestamp_ms: u64,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::UpdateLastSeen { timestamp_ms };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Clear the deduplication cache.
    ///
    /// Used to reset dedup state after rolling restarts when the source
    /// resets but the dedup cache still has old hashes.
    pub async fn clear_dedup_cache(
        &self,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::ClearDedupCache;
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Retry a dead-lettered message.
    pub async fn retry_dead_letter(
        &self,
        index: usize,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::RetryDeadLetter { index };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Force a message to be dead-lettered immediately, bypassing retry logic.
    ///
    /// Used for ambiguous failures (timeouts, connection errors) where we can't
    /// determine if the sink actually processed the message. These messages go
    /// to the dead-letter queue for handling via a separate low-volume path
    /// that can afford consumer-side deduplication.
    #[instrument_metrics(
        counter = "raft_command_total",
        histogram = "raft_command_duration_seconds",
        error_counter = "raft_command_errors_total",
        labels(operation = "force_dead_letter")
    )]
    pub async fn force_dead_letter(
        &self,
        sequence_id: u64,
        reason: String,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::ForceDeadLetter {
            sequence_id,
            reason,
        };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Report this node's capabilities to the cluster.
    ///
    /// This should be called after the node joins the cluster and periodically
    /// to ensure the cluster knows what snapshot versions this node supports.
    /// This enables automatic snapshot version negotiation during rolling upgrades.
    ///
    /// Returns `Ok(())` if the capabilities were reported successfully, or an error
    /// if the RAFT command failed (e.g., no leader available).
    pub async fn report_capabilities(
        &self,
    ) -> Result<Response, OpenRaftError<NodeId, ClientWriteError<NodeId, Node>>> {
        let cmd = Command::ReportCapabilities {
            node_id: self.config.node_id,
            max_snapshot_version: SNAPSHOT_VERSION,
        };
        let result = self.raft.client_write(cmd).await?;
        Ok(result.data)
    }

    /// Get the underlying RAFT instance (for building the gRPC server).
    pub fn raft(&self) -> Arc<OpenRaft<TypeConfig>> {
        self.raft.clone()
    }

    /// Get access to the queue state.
    pub fn queue_state(&self) -> Arc<RwLock<QueueState>> {
        self.storage.queue_state()
    }

    /// Get current RAFT metrics.
    pub fn metrics(&self) -> RaftMetrics {
        self.raft.metrics().borrow().clone()
    }

    /// Check if this node is the current leader.
    pub fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow().clone();
        metrics.current_leader == Some(self.config.node_id)
    }

    /// Get the current leader ID, if known.
    pub fn current_leader(&self) -> Option<NodeId> {
        self.raft.metrics().borrow().current_leader
    }

    /// Get the current leader's RPC address, if known.
    pub fn leader_rpc_addr(&self) -> Option<String> {
        let metrics = self.raft.metrics().borrow().clone();
        metrics.current_leader.and_then(|leader_id| {
            metrics
                .membership_config
                .membership()
                .get_node(&leader_id)
                .map(|n| n.rpc_addr.clone())
        })
    }

    /// Get this node's ID.
    pub fn node_id(&self) -> NodeId {
        self.config.node_id
    }

    /// Wait for this node to become leader or for a leader to be elected.
    pub async fn wait_for_leader(&self, timeout: std::time::Duration) -> Option<NodeId> {
        let start = std::time::Instant::now();
        while start.elapsed() < timeout {
            if let Some(leader) = self.current_leader() {
                return Some(leader);
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        None
    }

    /// Shutdown the RAFT node gracefully.
    pub async fn shutdown(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.raft.shutdown().await?;
        Ok(())
    }

    /// Check if the RAFT core is still running.
    ///
    /// This performs an active check by attempting to read the RAFT state.
    /// Returns `true` if the core is running, `false` if it has crashed or shut down.
    pub async fn is_raft_running(&self) -> bool {
        // Try to read RAFT state - this will fail if the core is dead
        self.raft
            .with_raft_state(|state| *state.vote_ref())
            .await
            .is_ok()
    }

    /// Get the current voter IDs from the cluster membership.
    ///
    /// Returns a sorted list of node IDs that are currently voters.
    /// Returns an empty list if membership is not yet established.
    pub fn voter_ids(&self) -> Vec<NodeId> {
        let metrics = self.raft.metrics().borrow().clone();
        let mut voters: Vec<NodeId> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .collect();
        voters.sort();
        voters
    }
}

/// Implement ClusterInfo for RaftNode to enable dynamic partition assignment.
///
/// This allows the partitioned message source to adapt to cluster membership
/// changes in real-time.
impl<F: Forwarder> ClusterInfo for RaftNode<F> {
    fn node_id(&self) -> u64 {
        self.config.node_id
    }

    fn voter_ids(&self) -> Vec<u64> {
        RaftNode::voter_ids(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_single_node_cluster() {
        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9000".to_string(), temp_dir.path());

        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();

        // Wait for leader election
        let leader = node
            .wait_for_leader(std::time::Duration::from_secs(5))
            .await;
        assert_eq!(leader, Some(1));
        assert!(node.is_leader());

        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_enqueue_message() {
        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9001".to_string(), temp_dir.path());

        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();
        node.wait_for_leader(std::time::Duration::from_secs(5))
            .await;

        let msg = RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: resilient_relay_types::hash::ContentHash::compute("test/type", b"hello").to_vec(),
            source_host: "host-1".to_string(),
        };

        let response = node.enqueue(msg).await.unwrap();
        assert!(response.is_ok());

        // Verify the message is in the queue
        let queue = node.queue_state();
        assert_eq!(queue.read().pending_count(), 1);

        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_duplicate_rejected() {
        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9002".to_string(), temp_dir.path());

        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();
        node.wait_for_leader(std::time::Duration::from_secs(5))
            .await;

        let hash = resilient_relay_types::hash::ContentHash::compute("test/type", b"hello").to_vec();

        let msg1 = RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash.clone(),
            source_host: "host-1".to_string(),
        };

        let msg2 = RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash,
            source_host: "host-2".to_string(),
        };

        // First enqueue succeeds
        let r1 = node.enqueue(msg1).await.unwrap();
        assert!(r1.is_ok());

        // Second enqueue (duplicate) is rejected
        let r2 = node.enqueue(msg2).await.unwrap();
        assert!(r2.is_duplicate());

        // Only one message in queue
        assert_eq!(node.queue_state().read().pending_count(), 1);

        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_cluster_info_implementation() {
        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9003".to_string(), temp_dir.path());

        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();
        node.wait_for_leader(std::time::Duration::from_secs(5))
            .await;

        // Test ClusterInfo trait implementation
        let cluster_info: &dyn ClusterInfo = &node;

        // node_id should match the configured node ID
        assert_eq!(cluster_info.node_id(), 1);

        // voter_ids should contain this node after cluster initialization
        let voters = cluster_info.voter_ids();
        assert_eq!(voters, vec![1], "single-node cluster should have one voter");

        // Also test the direct method
        assert_eq!(node.voter_ids(), vec![1]);

        node.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_partition_config_with_raft_cluster_info() {
        use resilient_relay_source::PartitionConfig;
        use resilient_relay_types::ContentHash;

        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9004".to_string(), temp_dir.path());

        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();
        node.wait_for_leader(std::time::Duration::from_secs(5))
            .await;

        // Create a partition config with overlap=1
        let partition_config = PartitionConfig::new(1);
        let hash = ContentHash::compute("test/type", b"test payload");

        // With a single-node cluster and overlap=1, this node should consume all messages
        assert!(
            partition_config.should_consume(&hash, &node),
            "single node with overlap=1 should consume all messages"
        );

        // Even with overlap=3, a single-node cluster should consume all messages (capped)
        let partition_config_3 = PartitionConfig::new(3);
        assert!(
            partition_config_3.should_consume(&hash, &node),
            "single node with overlap=3 (capped to 1) should consume all messages"
        );

        node.shutdown().await.unwrap();
    }
}
