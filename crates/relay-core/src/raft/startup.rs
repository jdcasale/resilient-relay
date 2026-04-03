//! Cluster bootstrap logic for RAFT node startup.
//!
//! When a node starts fresh (no persisted state), it needs to join an existing
//! cluster or help form a new one. This module encapsulates that decision.

use crate::raft::network::Forwarder;
use crate::raft::node::RaftNode;
use std::time::Duration;

/// Wait for this node to receive cluster membership via RAFT replication,
/// then fall through to initialize if membership never arrives.
///
/// This is called by non-ordinal-0 nodes during fresh cluster bootstrap.
/// The node's RAFT server must already be running so the leader can replicate
/// membership to us.
///
/// On timeout (membership not received), this function MUST fall through to
/// `initialize_cluster()` which has built-in split-brain protection. Returning
/// an error instead kills the node, which causes the leader to get "connection
/// refused" when trying to replicate — bricking the cluster.
pub async fn wait_for_membership_or_initialize<F: Forwarder>(
    node: &RaftNode<F>,
    timeout: Duration,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let node_id = node.node_id();
    let deadline = tokio::time::Instant::now() + timeout;

    while tokio::time::Instant::now() < deadline {
        if node.voter_ids().contains(&node_id) {
            tracing::info!(
                "Received cluster membership via replication (voters: {:?})",
                node.voter_ids()
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Not a voter after timeout — fall through to initialize_cluster().
    // This is safe because initialize_cluster() has split-brain protection:
    // it probes peers first, and if any peer has membership it returns Ok
    // without initializing. If the probe fails (e.g., network issues), the
    // node initializes with the same member set, and RAFT elections resolve
    // any conflicts.
    tracing::info!(
        "Not a voter after {}s, falling through to initialize_cluster()",
        timeout.as_secs()
    );
    node.initialize_cluster().await
}
