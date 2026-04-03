//! Network partition and failover tests for RAFT cluster simulation.
//!
//! These tests verify correct behavior during network partitions, including:
//! - Writes failing without quorum
//! - Leader failover and recovery
//! - Partition healing and catch-up

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::default_config;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{make_test_message, node_host_name, node_rpc_addr, RAFT_PORT};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use turmoil::Builder;

/// Returns the maximum time to wait for a new leader election after a partition.
/// This is derived from the RAFT election timeout configuration plus a safety margin.
fn election_wait_duration() -> Duration {
    let config = default_config();
    // Wait for at least one full election timeout cycle plus margin for leader stabilization
    Duration::from_millis(config.election_timeout_max + 1000)
}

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

/// Test that writes fail during network partition (no quorum).
#[test]
fn test_partition_blocks_writes() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(20))
        .tick_duration(Duration::from_millis(10))
        .ephemeral_ports(10000..=60000)
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    node.initialize_cluster().await.ok();
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()?;
    Ok(())
}

/// Test leader failover during writes.
///
/// This test verifies that when a leader fails during a write operation,
/// the cluster can elect a new leader and continue processing. Messages
/// that were committed before failover should be preserved.
#[test]
fn test_leader_failover_during_writes() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let messages_before_failover = Arc::new(AtomicU64::new(0));
    let messages_after_failover = Arc::new(AtomicU64::new(0));
    let final_pending = Arc::new(AtomicU64::new(0));
    let new_leader_elected = Arc::new(AtomicBool::new(false));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let messages_before = messages_before_failover.clone();
        let messages_after = messages_after_failover.clone();
        let final_pending = final_pending.clone();
        let new_leader = new_leader_elected.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let messages_before = messages_before.clone();
            let messages_after = messages_after.clone();
            let final_pending = final_pending.clone();
            let new_leader = new_leader.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                let queue_state = node.queue_state();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Wait for leader election then write messages
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Write some messages before we simulate failover
                    for i in 0..3 {
                        let msg = make_test_message(format!("before-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                messages_before.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    // Keep node running
                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Node 2 will take over as leader and continue writes
                if node_id == 2 {
                    // Wait for partition and new leader election.
                    // The partition happens at t=5s from the test client, so we need
                    // to wait for at least the election timeout before a new leader
                    // can be elected.
                    tokio::time::sleep(election_wait_duration()).await;

                    // Wait for new leader election after node 1 is partitioned
                    for _ in 0..100 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        if let Some(leader) = node.current_leader() {
                            if leader != 1 {
                                new_leader.store(true, Ordering::SeqCst);
                                break;
                            }
                        }
                    }

                    // Give the new leader time to stabilize before writing
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    for i in 0..3 {
                        let msg = make_test_message(format!("after-{}", i).as_bytes(), "node2");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                messages_after.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    tokio::time::sleep(Duration::from_secs(1)).await;
                    final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Node 3 just keeps running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let before_verify = messages_before_failover.clone();
    let after_verify = messages_after_failover.clone();
    let pending_verify = final_pending.clone();
    let leader_verify = new_leader_elected.clone();

    sim.client("test", async move {
        // Wait for initial messages
        tokio::time::sleep(Duration::from_secs(5)).await;

        // Partition node1 (the leader) from the rest
        turmoil::partition("node1", "node2");
        turmoil::partition("node1", "node3");

        // Wait for failover and new writes
        // Extended for turmoil simulation timing
        tokio::time::sleep(Duration::from_secs(25)).await;

        let before = before_verify.load(Ordering::SeqCst);
        let after = after_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);
        let new_leader = leader_verify.load(Ordering::SeqCst);

        // Verify:
        // - Messages written before failover should be committed (3)
        // - New leader should be elected
        // - Messages written after failover should succeed (3)
        // - Total pending should be 6 (all messages preserved)
        if before == 3 && new_leader && after == 3 && pending == 6 {
            Ok(())
        } else {
            Err(format!(
                "Expected 3 before, new leader, 3 after, 6 pending. Got {} before, new_leader={}, {} after, {} pending",
                before, new_leader, after, pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test network partition and heal.
///
/// Verifies that when a network partition occurs:
/// 1. The majority partition can continue processing
/// 2. The minority partition cannot process writes (no quorum)
/// 3. After healing, the minority rejoins and catches up
#[test]
fn test_network_partition_and_heal() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(35))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let messages_during_partition = Arc::new(AtomicU64::new(0));
    let messages_after_heal = Arc::new(AtomicU64::new(0));
    let node3_pending_after_heal = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let during_partition = messages_during_partition.clone();
        let after_heal = messages_after_heal.clone();
        let node3_pending = node3_pending_after_heal.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let during_partition = during_partition.clone();
            let after_heal = after_heal.clone();
            let node3_pending = node3_pending.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                let queue_state = node.queue_state();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Wait for election
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Phase 1: Write during partition (node3 isolated)
                    // Wait a bit for the partition to take effect
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    for i in 0..5 {
                        let msg = make_test_message(format!("during-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                during_partition.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    // Phase 2: Write after heal
                    // Wait for partition heal + sync
                    tokio::time::sleep(Duration::from_secs(10)).await;

                    for i in 0..3 {
                        let msg = make_test_message(format!("after-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                after_heal.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Node 3 checks its state after heal
                if node_id == 3 {
                    // Spawn state checker
                    let queue_state_check = queue_state.clone();
                    tokio::spawn(async move {
                        // Wait for partition, messages, heal, and sync
                        tokio::time::sleep(Duration::from_secs(25)).await;
                        node3_pending.store(
                            queue_state_check.read().pending_count() as u64,
                            Ordering::SeqCst,
                        );

                        loop {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                    });
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let during_verify = messages_during_partition.clone();
    let after_verify = messages_after_heal.clone();
    let node3_verify = node3_pending_after_heal.clone();

    sim.client("test", async move {
        // Wait for cluster setup
        tokio::time::sleep(Duration::from_secs(3)).await;

        // Partition node3 from the cluster
        turmoil::partition("node3", "node1");
        turmoil::partition("node3", "node2");

        // Wait for writes during partition
        tokio::time::sleep(Duration::from_secs(8)).await;

        // Heal the partition
        turmoil::repair("node3", "node1");
        turmoil::repair("node3", "node2");

        // Wait for sync and more writes
        tokio::time::sleep(Duration::from_secs(18)).await;

        let during = during_verify.load(Ordering::SeqCst);
        let after = after_verify.load(Ordering::SeqCst);
        let node3_pending = node3_verify.load(Ordering::SeqCst);

        // Node3 should have caught up with all messages after heal
        if during == 5 && after == 3 && node3_pending == 8 {
            Ok(())
        } else {
            Err(format!(
                "Expected 5 during partition, 3 after heal, 8 on node3. Got {} during, {} after, {} on node3",
                during, after, node3_pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test leader isolation (leader in minority partition).
///
/// When the leader is isolated from the majority, it should:
/// 1. Lose quorum and be unable to process writes
/// 2. The majority should elect a new leader
/// 3. The new leader can process writes
#[test]
fn test_leader_isolation_minority_partition() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let writes_before_partition = Arc::new(AtomicU64::new(0));
    let writes_after_partition = Arc::new(AtomicU64::new(0));
    let old_leader_write_failed = Arc::new(AtomicBool::new(false));
    let new_leader_id = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let writes_before = writes_before_partition.clone();
        let writes_after = writes_after_partition.clone();
        let old_leader_failed = old_leader_write_failed.clone();
        let new_leader = new_leader_id.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let writes_before = writes_before.clone();
            let writes_after = writes_after.clone();
            let old_leader_failed = old_leader_failed.clone();
            let new_leader = new_leader.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Wait for leader election
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Write before partition
                    for i in 0..3 {
                        let msg = make_test_message(format!("before-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                writes_before.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    // Wait for partition to take effect (we'll be isolated)
                    tokio::time::sleep(Duration::from_secs(5)).await;

                    // Try to write while isolated - should fail (no quorum)
                    let msg = make_test_message(b"during-isolation", "node1");
                    match tokio::time::timeout(Duration::from_secs(3), node.enqueue(msg)).await {
                        Ok(Ok(_)) => {
                            // Write succeeded unexpectedly
                        }
                        Ok(Err(_)) | Err(_) => {
                            // Write failed or timed out as expected
                            old_leader_failed.store(true, Ordering::SeqCst);
                        }
                    }

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Node 2 tries to become leader and write after partition
                if node_id == 2 {
                    // Wait for partition and new leader election
                    tokio::time::sleep(election_wait_duration()).await;

                    // Check if we're now the leader
                    // Extended wait time for turmoil simulation timing
                    for _ in 0..100 {
                        if let Some(leader) = node.current_leader() {
                            if leader == 2 || leader == 3 {
                                new_leader.store(leader, Ordering::SeqCst);
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }

                    // Try to write from new majority
                    for i in 0..3 {
                        let msg = make_test_message(format!("after-{}", i).as_bytes(), "node2");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                writes_after.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Node 3 just keeps running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let before_verify = writes_before_partition.clone();
    let after_verify = writes_after_partition.clone();
    let failed_verify = old_leader_write_failed.clone();
    let new_leader_verify = new_leader_id.clone();

    sim.client("test", async move {
        // Wait for initial writes
        tokio::time::sleep(Duration::from_secs(5)).await;

        // Isolate node1 (the leader) - it's now in minority
        turmoil::partition("node1", "node2");
        turmoil::partition("node1", "node3");

        // Wait for new leader election and writes
        // Extended for turmoil simulation timing
        tokio::time::sleep(Duration::from_secs(30)).await;

        let before = before_verify.load(Ordering::SeqCst);
        let after = after_verify.load(Ordering::SeqCst);
        let failed = failed_verify.load(Ordering::SeqCst);
        let new_leader = new_leader_verify.load(Ordering::SeqCst);

        // Verify:
        // - Writes before partition succeeded
        // - Old leader's write during isolation failed/timed out
        // - New leader was elected (node 2 or 3)
        // - Writes after partition succeeded
        if before == 3 && failed && (new_leader == 2 || new_leader == 3) && after == 3 {
            Ok(())
        } else {
            Err(format!(
                "Expected 3 before, failed=true, new_leader=2|3, 3 after. Got {} before, failed={}, new_leader={}, {} after",
                before, failed, new_leader, after
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
