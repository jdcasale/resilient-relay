//! Message deduplication tests for RAFT cluster simulation.
//!
//! These tests verify content-based deduplication works correctly across
//! various scenarios including single-node, multi-host, multi-node, and
//! deduplication window expiration.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::Command;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{make_test_message, node_host_name, node_rpc_addr, RAFT_PORT};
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

/// Test message deduplication.
#[test]
fn test_message_deduplication() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let enqueue_success = Arc::new(AtomicU64::new(0));
    let dedup_rejected = Arc::new(AtomicU64::new(0));

    let enqueue_clone = enqueue_success.clone();
    let dedup_clone = dedup_rejected.clone();

    sim.host("node1", move || {
        let enqueue_success = enqueue_clone.clone();
        let dedup_rejected = dedup_clone.clone();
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

            // Message operations in background
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;

                // First message should succeed
                let msg1 = make_test_message(b"hello world", "host-1");
                if let Ok(response) = node.enqueue(msg1).await {
                    if response.is_ok() {
                        enqueue_success.fetch_add(1, Ordering::SeqCst);
                    }
                }

                // Same content from different host = duplicate
                let msg2 = make_test_message(b"hello world", "host-2");
                if let Ok(response) = node.enqueue(msg2).await {
                    if response.is_duplicate() {
                        dedup_rejected.fetch_add(1, Ordering::SeqCst);
                    }
                }

                // Different content should succeed
                let msg3 = make_test_message(b"different content", "host-1");
                if let Ok(response) = node.enqueue(msg3).await {
                    if response.is_ok() {
                        enqueue_success.fetch_add(1, Ordering::SeqCst);
                    }
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            });

            // Keep host running
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    });

    // Client verifies results
    let enqueue_verify = enqueue_success.clone();
    let dedup_verify = dedup_rejected.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(5)).await;

        let successes = enqueue_verify.load(Ordering::SeqCst);
        let dups = dedup_verify.load(Ordering::SeqCst);

        if successes == 2 && dups == 1 {
            Ok(())
        } else {
            Err(format!(
                "Expected 2 successes and 1 duplicate, got {} and {}",
                successes, dups
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that the same message content from multiple source hosts is deduplicated (single node).
///
/// This tests content-based deduplication where the same logical message arrives
/// from different source hosts to a single RAFT node.
#[test]
fn test_multi_host_deduplication() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_attempts = Arc::new(AtomicU64::new(0));
    let duplicates = Arc::new(AtomicU64::new(0));
    let final_pending = Arc::new(AtomicU64::new(0));

    let attempts_clone = total_attempts.clone();
    let dups_clone = duplicates.clone();
    let pending_clone = final_pending.clone();

    sim.host("node1", move || {
        let attempts = attempts_clone.clone();
        let dups = dups_clone.clone();
        let pending = pending_clone.clone();
        let temp_path = temp_path.clone();
        async move {
            let data_dir = temp_path.join("node1");
            let node = create_sim_node(1, &[1], QueueConfig::default(), data_dir)
                .await
                .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            node.initialize_cluster().await.ok();

            tokio::spawn(async move {
                // Wait for automatic leader election
                tokio::time::sleep(Duration::from_secs(2)).await;

                let hosts = vec!["host-a", "host-b", "host-c"];
                let content = b"shared message content";

                for host in hosts {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let msg = make_test_message(content, host);
                    if let Ok(response) = node.enqueue(msg).await {
                        if response.is_duplicate() {
                            dups.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }

                pending.store(node.queue_state().read().pending_count() as u64, Ordering::SeqCst);

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            });

            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    });

    let attempts_verify = total_attempts.clone();
    let dups_verify = duplicates.clone();
    let pending_verify = final_pending.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(5)).await;

        let attempts = attempts_verify.load(Ordering::SeqCst);
        let dups = dups_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);

        if attempts == 3 && dups == 2 && pending == 1 {
            Ok(())
        } else {
            Err(format!(
                "Expected 3 attempts, 2 duplicates, 1 pending. Got {} attempts, {} duplicates, {} pending",
                attempts, dups, pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that the same message sent to different nodes in a cluster is deduplicated.
///
/// This tests the leader forwarding and deduplication across a multi-node cluster.
/// When multiple nodes receive the same message (simulating the same upstream message
/// arriving at different relay hosts), they all forward to the leader, and only one
/// should succeed while others are rejected as duplicates.
#[test]
fn test_multi_node_deduplication() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(20))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Track results from each node
    let node1_result = Arc::new(AtomicU64::new(0)); // 0=pending, 1=success, 2=duplicate, 3=error
    let node2_result = Arc::new(AtomicU64::new(0));
    let node3_result = Arc::new(AtomicU64::new(0));
    let final_pending = Arc::new(AtomicU64::new(0));

    // The same message content that all nodes will try to enqueue
    let shared_content = b"shared message across all nodes";

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let node1_result = node1_result.clone();
        let node2_result = node2_result.clone();
        let node3_result = node3_result.clone();
        let final_pending = final_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let node1_result = node1_result.clone();
            let node2_result = node2_result.clone();
            let node3_result = node3_result.clone();
            let final_pending = final_pending.clone();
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
                    node.initialize_cluster().await.ok();
                }

                // All nodes try to enqueue the same message after leader election
                let my_result = match node_id {
                    1 => node1_result.clone(),
                    2 => node2_result.clone(),
                    _ => node3_result.clone(),
                };
                let final_pending_clone = final_pending.clone();

                tokio::spawn(async move {
                    // Wait for leader election
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Each node sends the same message content (as if received from upstream)
                    // The source_host differs, but content_hash is the same
                    let source_host = format!("relay-host-{}", node_id);
                    let msg = make_test_message(shared_content, &source_host);

                    match node.enqueue(msg).await {
                        Ok(response) => {
                            if response.is_ok() {
                                my_result.store(1, Ordering::SeqCst); // success
                            } else if response.is_duplicate() {
                                my_result.store(2, Ordering::SeqCst); // duplicate
                            } else {
                                my_result.store(3, Ordering::SeqCst); // other
                            }
                        }
                        Err(_) => {
                            my_result.store(3, Ordering::SeqCst); // error
                        }
                    }

                    // Give time for all nodes to complete, then check pending count
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    if node_id == 1 {
                        final_pending_clone.store(
                            node.queue_state().read().pending_count() as u64,
                            Ordering::SeqCst,
                        );
                    }

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                });

                // Keep host running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let node1_verify = node1_result.clone();
    let node2_verify = node2_result.clone();
    let node3_verify = node3_result.clone();
    let pending_verify = final_pending.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(10)).await;

        let r1 = node1_verify.load(Ordering::SeqCst);
        let r2 = node2_verify.load(Ordering::SeqCst);
        let r3 = node3_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);

        // Count successes and duplicates
        let successes = [r1, r2, r3].iter().filter(|&&r| r == 1).count();
        let duplicates = [r1, r2, r3].iter().filter(|&&r| r == 2).count();

        // Expect exactly 1 success, 2 duplicates, 1 message in queue
        if successes == 1 && duplicates == 2 && pending == 1 {
            Ok(())
        } else {
            Err(format!(
                "Expected 1 success, 2 duplicates, 1 pending. Got {} successes (r1={}, r2={}, r3={}), {} duplicates, {} pending",
                successes, r1, r2, r3, duplicates, pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test deduplication window expiration.
///
/// Verifies that after the dedup window expires, the same content
/// can be enqueued again (not rejected as duplicate).
#[test]
fn test_dedup_window_expiration() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(20))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let first_enqueue = Arc::new(AtomicBool::new(false));
    let duplicate_rejected = Arc::new(AtomicBool::new(false));
    let after_expiry_enqueue = Arc::new(AtomicBool::new(false));
    let final_pending = Arc::new(AtomicU64::new(0));

    let first_clone = first_enqueue.clone();
    let dup_clone = duplicate_rejected.clone();
    let after_clone = after_expiry_enqueue.clone();
    let pending_clone = final_pending.clone();

    sim.host("node1", move || {
        let first = first_clone.clone();
        let dup = dup_clone.clone();
        let after = after_clone.clone();
        let pending = pending_clone.clone();
        let temp_path = temp_path.clone();
        async move {
            // Use a short dedup window for testing
            let queue_config = QueueConfig {
                dedup_window_secs: 2, // 2 second dedup window
                ..Default::default()
            };

            let data_dir = temp_path.join("node1");
            let node = create_sim_node(1, &[1], queue_config, data_dir)
                .await
                .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            node.initialize_cluster().await.ok();

            tokio::spawn(async move {
                // Wait for leader election
                tokio::time::sleep(Duration::from_secs(2)).await;

                let content = b"dedup-test-content";

                // First enqueue should succeed
                let msg1 = make_test_message(content, "host-1");
                if let Ok(response) = node.enqueue(msg1).await {
                    if response.is_ok() {
                        first.store(true, Ordering::SeqCst);
                    }
                }

                // Immediate duplicate should be rejected
                let msg2 = make_test_message(content, "host-2");
                if let Ok(response) = node.enqueue(msg2).await {
                    if response.is_duplicate() {
                        dup.store(true, Ordering::SeqCst);
                    }
                }

                // Ack the first message so it's removed from pending
                // (we need to get the sequence ID from queue state)
                let seq_id = node.queue_state().read().peek().map(|msg| msg.sequence_id);
                if let Some(seq_id) = seq_id {
                    let _ = node.ack(seq_id).await;
                }

                // Advance time past the dedup window
                // Update the node's time to trigger dedup cleanup
                let future_time = chrono::Utc::now().timestamp() as u64 + 5;
                let _ = node
                    .raft()
                    .client_write(Command::UpdateTime {
                        time_secs: future_time,
                    })
                    .await;

                // Wait a bit for the time update to take effect
                tokio::time::sleep(Duration::from_millis(500)).await;

                // Now the same content should be accepted again
                let msg3 = make_test_message(content, "host-3");
                if let Ok(response) = node.enqueue(msg3).await {
                    if response.is_ok() {
                        after.store(true, Ordering::SeqCst);
                    }
                }

                pending.store(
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
        }
    });

    let first_verify = first_enqueue.clone();
    let dup_verify = duplicate_rejected.clone();
    let after_verify = after_expiry_enqueue.clone();
    let pending_verify = final_pending.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(10)).await;

        let first = first_verify.load(Ordering::SeqCst);
        let dup = dup_verify.load(Ordering::SeqCst);
        let after = after_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);

        // Verify:
        // - First enqueue succeeded
        // - Immediate duplicate was rejected
        // - After expiry, same content was accepted
        // - One message pending (the re-enqueued one)
        if first && dup && after && pending == 1 {
            Ok(())
        } else {
            Err(format!(
                "Expected first=true, dup=true, after=true, pending=1. Got first={}, dup={}, after={}, pending={}",
                first, dup, after, pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
