//! Test harness for simulation testing.
//!
//! Provides utilities for setting up and running simulated RAFT clusters
//! using the actual production RaftNode with turmoil networking.

use crate::network::{TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::NodeId;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// RAFT port used for all simulation nodes.
pub const RAFT_PORT: u16 = 19000;

/// Helper to get a node's hostname from its ID.
pub fn node_host_name(node_id: NodeId) -> String {
    format!("node{}", node_id)
}

/// Helper to get a node's RPC address from its ID.
pub fn node_rpc_addr(node_id: NodeId) -> String {
    format!("http://{}:{}", node_host_name(node_id), RAFT_PORT)
}

/// Creates a RaftNode configured for turmoil simulation.
///
/// Uses the actual production RaftNode with:
/// - TurmoilNetworkFactory for RAFT network
/// - TurmoilForwarder for leader forwarding
/// - RocksDB storage in a temp directory
pub async fn create_test_node(
    node_id: NodeId,
    peers: &[NodeId],
    queue_config: QueueConfig,
    temp_dir: &TempDir,
) -> Result<Arc<RaftNode<TurmoilForwarder>>, Box<dyn std::error::Error + Send + Sync>> {
    let data_dir = temp_dir.path().join(format!("node{}", node_id));
    std::fs::create_dir_all(&data_dir)?;

    let config = RaftNodeConfig {
        node_id,
        rpc_addr: node_rpc_addr(node_id),
        peers: peers
            .iter()
            .filter(|&&id| id != node_id)
            .map(|&id| (id, node_rpc_addr(id)))
            .collect(),
        data_dir,
        queue_config,
    };

    let db = RocksRaftStorage::open_db(&config.data_dir)?;
    let network = TurmoilNetworkFactory::new();
    let forwarder = TurmoilForwarder::new();

    let node = RaftNode::with_network_and_forwarder(config, db, network, forwarder).await?;

    Ok(Arc::new(node))
}

/// Creates a test message with the given content.
pub fn make_test_message(content: &[u8], host: &str) -> resilient_relay_proto::RelayMessage {
    let hash = resilient_relay_core::ContentHash::compute("test/type", content);

    resilient_relay_proto::RelayMessage {
        type_url: "test/type".to_string(),
        payload: Some(prost_types::Any {
            type_url: "test/type".to_string(),
            value: content.to_vec(),
        }),
        received_at: Some(prost_types::Timestamp {
            seconds: chrono::Utc::now().timestamp(),
            nanos: 0,
        }),
        source_environment: "test".to_string(),
        content_hash: hash.to_vec(),
        source_host: host.to_string(),
    }
}

/// Helper struct for managing a cluster of test nodes.
pub struct TestCluster {
    pub nodes: Vec<Arc<RaftNode<TurmoilForwarder>>>,
    pub temp_dir: TempDir,
}

impl TestCluster {
    /// Create a new test cluster with the given node IDs.
    pub async fn new(
        node_ids: &[NodeId],
        queue_config: QueueConfig,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let temp_dir = TempDir::new()?;
        let mut nodes = Vec::new();

        for &node_id in node_ids {
            let node = create_test_node(node_id, node_ids, queue_config.clone(), &temp_dir).await?;
            nodes.push(node);
        }

        Ok(Self { nodes, temp_dir })
    }

    /// Get a node by ID.
    pub fn get_node(&self, node_id: NodeId) -> Option<&Arc<RaftNode<TurmoilForwarder>>> {
        self.nodes.iter().find(|n| n.node_id() == node_id)
    }

    /// Find the current leader.
    pub fn find_leader(&self) -> Option<&Arc<RaftNode<TurmoilForwarder>>> {
        self.nodes.iter().find(|n| n.is_leader())
    }

    /// Wait for a leader to be elected.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<NodeId> {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if let Some(node) = self.find_leader() {
                return Some(node.node_id());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }
}

/// Message statistics for test verification.
#[derive(Default)]
pub struct MessageStats {
    sent: AtomicU64,
    received: AtomicU64,
    duplicates: AtomicU64,
    errors: AtomicU64,
}

impl MessageStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_sent(&self) {
        self.sent.fetch_add(1, Ordering::SeqCst);
    }

    pub fn record_received(&self) {
        self.received.fetch_add(1, Ordering::SeqCst);
    }

    pub fn record_duplicate(&self) {
        self.duplicates.fetch_add(1, Ordering::SeqCst);
    }

    pub fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::SeqCst);
    }

    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }

    pub fn received(&self) -> u64 {
        self.received.load(Ordering::SeqCst)
    }

    pub fn duplicates(&self) -> u64 {
        self.duplicates.load(Ordering::SeqCst)
    }

    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::SeqCst)
    }
}
