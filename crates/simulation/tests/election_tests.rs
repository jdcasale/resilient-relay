//! Leader election tests for RAFT cluster simulation.
//!
//! These tests verify that leader election works correctly in various
//! cluster configurations. Leader election happens automatically via
//! OpenRAFT's internal timers.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{node_host_name, node_rpc_addr, RAFT_PORT};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

/// Test that a single node cluster can elect itself as leader (automatic election).
#[test]
fn test_single_node_leader_election() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(10))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let is_leader = Arc::new(AtomicBool::new(false));
    let is_leader_clone = is_leader.clone();

    sim.host("node1", move || {
        let is_leader = is_leader_clone.clone();
        let temp_path = temp_path.clone();
        async move {
            let data_dir = temp_path.join("node1");
            let node = create_sim_node(1, &[1], QueueConfig::default(), data_dir)
                .await
                .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            node.initialize_cluster().await.expect("init failed");

            // Check for leader in background
            let node_check = node.clone();
            let is_leader_check = is_leader.clone();
            tokio::spawn(async move {
                for _ in 0..50 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if node_check.current_leader() == Some(1) {
                        is_leader_check.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            });

            // Keep host running
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    });

    // Client drives the simulation and verifies results
    let is_leader_verify = is_leader.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(6)).await;

        if is_leader_verify.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err("Node should become leader".into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that a three-node cluster elects a leader (automatic election).
#[test]
fn test_three_node_cluster_leader_election() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let leader_elected = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let leader_elected = leader_elected.clone();
        let host_name = node_host_name(node_id);
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let leader_elected = leader_elected.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Node 1 initializes the cluster
                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.expect("init failed");

                    // Check for leader in background
                    let node_check = node.clone();
                    tokio::spawn(async move {
                        for _ in 0..100 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            if let Some(leader) = node_check.current_leader() {
                                leader_elected.store(leader, Ordering::SeqCst);
                                break;
                            }
                        }
                    });
                }

                // Keep host running
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });
    }

    // Client drives the simulation
    let leader_verify = leader_elected.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(10)).await;

        let leader = leader_verify.load(Ordering::SeqCst);
        if leader > 0 {
            Ok(())
        } else {
            Err("A leader should be elected".into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
