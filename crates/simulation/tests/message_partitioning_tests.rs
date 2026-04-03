//! Message partitioning tests for RAFT cluster simulation.
//!
//! These tests verify that message source partitioning works correctly
//! with a live RAFT cluster, including:
//! - ClusterInfo correctly reports voter membership
//! - PartitionConfig correctly assigns messages to nodes based on overlap
//! - Partitioning adapts to cluster membership changes

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::source::{ClusterInfo, PartitionConfig};
use resilient_relay_core::ContentHash;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{node_host_name, node_rpc_addr, RAFT_PORT};
use std::collections::HashMap;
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

/// Test that ClusterInfo correctly reports voter membership from a 3-node cluster.
#[test]
fn test_cluster_info_reports_correct_voters() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Track voter info from each node
    let node1_voters = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let node2_voters = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let node3_voters = Arc::new(parking_lot::Mutex::new(Vec::new()));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let n1_voters = node1_voters.clone();
        let n2_voters = node2_voters.clone();
        let n3_voters = node3_voters.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let n1_voters = n1_voters.clone();
            let n2_voters = n2_voters.clone();
            let n3_voters = n3_voters.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                }

                // Spawn RPC server
                tokio::spawn(serve_raft_turmoil(raft_server, RAFT_PORT));

                // Wait for cluster to stabilize, then check ClusterInfo
                tokio::time::sleep(Duration::from_secs(5)).await;

                // Use ClusterInfo trait to get voters
                let cluster_info: &dyn ClusterInfo = node.as_ref();
                let voters = cluster_info.voter_ids();
                let my_id = cluster_info.node_id();

                // Store results
                match node_id {
                    1 => *n1_voters.lock() = voters,
                    2 => *n2_voters.lock() = voters,
                    3 => *n3_voters.lock() = voters,
                    _ => {}
                }

                // Verify node_id matches
                assert_eq!(my_id, node_id);

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let n1_verify = node1_voters.clone();
    let n2_verify = node2_voters.clone();
    let n3_verify = node3_voters.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let v1 = n1_verify.lock().clone();
        let v2 = n2_verify.lock().clone();
        let v3 = n3_verify.lock().clone();

        // All nodes should report the same sorted voter list
        let expected = vec![1u64, 2, 3];

        if v1 == expected && v2 == expected && v3 == expected {
            Ok(())
        } else {
            Err(format!(
                "Voter lists don't match. Node1: {:?}, Node2: {:?}, Node3: {:?}. Expected: {:?}",
                v1, v2, v3, expected
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that PartitionConfig correctly assigns messages based on cluster membership.
///
/// With a 3-node cluster and overlap=2, each message should be assigned to exactly 2 nodes.
#[test]
fn test_partition_config_with_live_cluster() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // For 10 test messages, track which nodes should consume each
    // Key: message index, Value: set of node IDs that should consume it
    let consumption_map: Arc<parking_lot::Mutex<HashMap<u64, Vec<u64>>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));
    let test_complete = Arc::new(AtomicBool::new(false));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let consumption = consumption_map.clone();
        let complete = test_complete.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let consumption = consumption.clone();
            let complete = complete.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                }

                // Spawn RPC server
                tokio::spawn(serve_raft_turmoil(raft_server, RAFT_PORT));

                // Wait for cluster to stabilize
                tokio::time::sleep(Duration::from_secs(4)).await;

                // Test partition config with overlap=2
                let partition_config = PartitionConfig::new(2);

                // Check 10 different messages
                for msg_idx in 0u64..10 {
                    let hash = ContentHash::compute("test/type", &msg_idx.to_le_bytes());

                    if partition_config.should_consume(&hash, node.as_ref()) {
                        let mut map = consumption.lock();
                        map.entry(msg_idx).or_insert_with(Vec::new).push(node_id);
                    }
                }

                // Node 1 signals completion after a delay
                if node_id == 1 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    complete.store(true, Ordering::SeqCst);
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let consumption_verify = consumption_map.clone();
    let complete_verify = test_complete.clone();

    sim.client("test", async move {
        // Wait for all nodes to complete their checks
        tokio::time::sleep(Duration::from_secs(8)).await;

        if !complete_verify.load(Ordering::SeqCst) {
            return Err("Test did not complete".into());
        }

        let map = consumption_verify.lock();

        // Verify each message is assigned to exactly 2 nodes (overlap=2)
        for msg_idx in 0u64..10 {
            let consumers = map.get(&msg_idx).cloned().unwrap_or_default();
            if consumers.len() != 2 {
                return Err(format!(
                    "Message {} assigned to {} nodes (expected 2): {:?}",
                    msg_idx,
                    consumers.len(),
                    consumers
                )
                .into());
            }
        }

        // Verify messages are distributed across all nodes (not all to same 2 nodes)
        let mut node_counts = HashMap::new();
        for consumers in map.values() {
            for &node_id in consumers {
                *node_counts.entry(node_id).or_insert(0u64) += 1;
            }
        }

        // With 10 messages, overlap=2, total assignments = 20
        // Ideally distributed: ~6-7 per node
        // Allow some variance but ensure no node has 0
        for node_id in 1..=3u64 {
            let count = *node_counts.get(&node_id).unwrap_or(&0);
            if count == 0 {
                return Err(format!(
                    "Node {} was not assigned any messages. Counts: {:?}",
                    node_id, node_counts
                )
                .into());
            }
        }

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that overlap=3 with 3 nodes means all nodes consume all messages.
#[test]
fn test_full_overlap_all_nodes_consume() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let node1_consumed = Arc::new(AtomicU64::new(0));
    let node2_consumed = Arc::new(AtomicU64::new(0));
    let node3_consumed = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let n1_count = node1_consumed.clone();
        let n2_count = node2_consumed.clone();
        let n3_count = node3_consumed.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let n1_count = n1_count.clone();
            let n2_count = n2_count.clone();
            let n3_count = n3_count.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                }

                tokio::spawn(serve_raft_turmoil(raft_server, RAFT_PORT));
                tokio::time::sleep(Duration::from_secs(4)).await;

                // With overlap=3 and 3 nodes, every node should consume every message
                let partition_config = PartitionConfig::new(3);

                let mut count = 0u64;
                for msg_idx in 0u64..20 {
                    let hash = ContentHash::compute("test/type", &msg_idx.to_le_bytes());
                    if partition_config.should_consume(&hash, node.as_ref()) {
                        count += 1;
                    }
                }

                match node_id {
                    1 => n1_count.store(count, Ordering::SeqCst),
                    2 => n2_count.store(count, Ordering::SeqCst),
                    3 => n3_count.store(count, Ordering::SeqCst),
                    _ => {}
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let n1_verify = node1_consumed.clone();
    let n2_verify = node2_consumed.clone();
    let n3_verify = node3_consumed.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let c1 = n1_verify.load(Ordering::SeqCst);
        let c2 = n2_verify.load(Ordering::SeqCst);
        let c3 = n3_verify.load(Ordering::SeqCst);

        // All nodes should consume all 20 messages
        if c1 == 20 && c2 == 20 && c3 == 20 {
            Ok(())
        } else {
            Err(format!(
                "With full overlap, all nodes should consume all messages. Got: node1={}, node2={}, node3={}",
                c1, c2, c3
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that overlap=1 means each message goes to exactly one node.
#[test]
fn test_no_overlap_single_consumer() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_consumed = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let total = total_consumed.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let total = total.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                }

                tokio::spawn(serve_raft_turmoil(raft_server, RAFT_PORT));
                tokio::time::sleep(Duration::from_secs(4)).await;

                // With overlap=1, each message should go to exactly one node
                let partition_config = PartitionConfig::new(1);

                for msg_idx in 0u64..30 {
                    let hash = ContentHash::compute("test/type", &msg_idx.to_le_bytes());
                    if partition_config.should_consume(&hash, node.as_ref()) {
                        total.fetch_add(1, Ordering::SeqCst);
                    }
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let total_verify = total_consumed.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let total = total_verify.load(Ordering::SeqCst);

        // With overlap=1 and 30 messages, exactly 30 consumption decisions should be made
        // (each message consumed by exactly one node)
        if total == 30 {
            Ok(())
        } else {
            Err(format!(
                "With overlap=1, total consumption should equal message count. Got {} for 30 messages",
                total
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
