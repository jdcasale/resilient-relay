//! Replication tests for RAFT cluster simulation.
//!
//! These tests verify that data is correctly replicated across nodes
//! in the cluster.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{make_test_message, node_host_name, node_rpc_addr, RAFT_PORT};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use turmoil::Builder;

/// Create a RaftNode with turmoil networking for simulation.
async fn create_sim_node(
    node_id: u64,
    peers: &[u64],
    queue_config: QueueConfig,
    data_dir: std::path::PathBuf,
) -> Result<Arc<RaftNode<TurmoilForwarder>>, Box<dyn std::error::Error + Send + Sync>> {
    std::fs::create_dir_all(&data_dir)?;

    let config = RaftNodeConfig {
        node_id,
        rpc_addr: node_rpc_addr(node_id),
        peers: peers
            .iter()
            .filter(|&&id| id != node_id)
            .map(|&id| (id, node_rpc_addr(id)))
            .collect(),
        data_dir: data_dir.clone(),
        queue_config,
    };

    let db = RocksRaftStorage::open_db(&config.data_dir)?;
    let network = TurmoilNetworkFactory::new();
    let forwarder = TurmoilForwarder::new();

    let node = RaftNode::with_network_and_forwarder(config, db, network, forwarder).await?;
    Ok(Arc::new(node))
}

/// Test that replication works across nodes.
#[test]
fn test_replication_across_nodes() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let messages_written = Arc::new(AtomicU64::new(0));
    let node1_pending = Arc::new(AtomicU64::new(0));
    let node2_pending = Arc::new(AtomicU64::new(0));

    for node_id in 1..=2u64 {
        let host_name = node_host_name(node_id);
        let messages_written = messages_written.clone();
        let node1_pending = node1_pending.clone();
        let node2_pending = node2_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let messages_written = messages_written.clone();
            let node1_pending = node1_pending.clone();
            let node2_pending = node2_pending.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Write messages in background (wait for election first)
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(2)).await;

                        for i in 0..5 {
                            let msg =
                                make_test_message(format!("message-{}", i).as_bytes(), "node1");
                            if let Ok(response) = node.enqueue(msg).await {
                                if response.is_ok() {
                                    messages_written.fetch_add(1, Ordering::SeqCst);
                                }
                            }
                        }

                        tokio::time::sleep(Duration::from_secs(1)).await;
                        node1_pending.store(
                            node.queue_state().read().pending_count() as u64,
                            Ordering::SeqCst,
                        );

                        loop {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                    });

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                } else {
                    // Node 2 checks replicated state
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(6)).await;
                        node2_pending.store(
                            node.queue_state().read().pending_count() as u64,
                            Ordering::SeqCst,
                        );
                    });

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }
            }
        });
    }

    let written_verify = messages_written.clone();
    let n1_verify = node1_pending.clone();
    let n2_verify = node2_pending.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let written = written_verify.load(Ordering::SeqCst);
        let n1 = n1_verify.load(Ordering::SeqCst);
        let n2 = n2_verify.load(Ordering::SeqCst);

        if written == 5 && n1 == 5 && n2 == 5 {
            Ok(())
        } else {
            Err(format!(
                "Expected 5 written, 5 on node1, 5 on node2. Got: {} written, {} on node1, {} on node2",
                written, n1, n2
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
