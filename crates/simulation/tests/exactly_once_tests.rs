//! Tests for exactly-once delivery semantics at the RAFT/queue level.
//!
//! These tests verify that:
//! 1. Deduplication prevents the same message from being enqueued twice
//! 2. Force-dead-lettering for ambiguous failures bypasses retry logic
//! 3. Regular nack triggers retry until max_retries, then dead-letters
//! 4. Content hash deduplication works across cluster replication

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::queue::DeadLetterReason;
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

/// Test that duplicate messages are rejected via content hash deduplication.
#[test]
fn test_dedup_prevents_duplicate_enqueue() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    sim.host(node_host_name(1), move || {
        let temp_path = temp_path.clone();
        async move {
            let data_dir = temp_path.join("node1");
            let node = create_sim_node(1, &[1], QueueConfig::default(), data_dir)
                .await
                .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            // Initialize single-node cluster
            node.initialize_cluster()
                .await
                .expect("failed to initialize cluster");
            tokio::time::sleep(Duration::from_millis(500)).await;

            // Enqueue first message
            let msg1 = make_test_message(b"unique-content-1", "host-1");
            let response = node.enqueue(msg1).await.expect("enqueue failed");
            assert!(response.is_ok(), "First message should be enqueued");

            // Try to enqueue same message again (same content hash)
            let msg1_dup = make_test_message(b"unique-content-1", "host-1");
            let response = node.enqueue(msg1_dup).await.expect("enqueue call failed");
            assert!(
                response.is_duplicate(),
                "Duplicate message should be rejected"
            );

            // Enqueue different message (should succeed)
            let msg2 = make_test_message(b"unique-content-2", "host-1");
            let response = node.enqueue(msg2).await.expect("enqueue failed");
            assert!(response.is_ok(), "Second unique message should be enqueued");

            // Try duplicate of second message
            let msg2_dup = make_test_message(b"unique-content-2", "host-1");
            let response = node.enqueue(msg2_dup).await.expect("enqueue call failed");
            assert!(
                response.is_duplicate(),
                "Second duplicate should be rejected"
            );

            // Verify state
            let queue = node.queue_state();
            let guard = queue.read();

            // Should have exactly 2 pending (not 4)
            assert_eq!(
                guard.pending_count(),
                2,
                "Should have exactly 2 pending messages (duplicates rejected)"
            );

            // No dead letters
            assert_eq!(guard.dead_letter_count(), 0, "No dead letters expected");

            // Check dedup stats
            assert_eq!(
                guard.stats().total_deduplicated,
                2,
                "Should have deduplicated 2 messages"
            );

            Ok(())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that force_dead_letter bypasses retry logic for ambiguous failures.
#[test]
fn test_force_dead_letter_for_ambiguous_failure() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    sim.host(node_host_name(1), move || {
        let temp_path = temp_path.clone();
        async move {
            let data_dir = temp_path.join("node1");
            let node = create_sim_node(
                1,
                &[1],
                QueueConfig {
                    max_retries: 5, // High retry count to prove we bypass it
                    ..Default::default()
                },
                data_dir,
            )
            .await
            .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            node.initialize_cluster().await.ok();
            tokio::time::sleep(Duration::from_millis(500)).await;

            // Enqueue a message
            let msg = make_test_message(b"ambiguous-failure-msg", "host-1");
            let response = node.enqueue(msg).await.expect("enqueue failed");
            assert!(response.is_ok(), "Enqueue should succeed");

            // Get the sequence ID (should be 1 for first message)
            let seq = {
                let queue = node.queue_state();
                let guard = queue.read();
                let seq = guard.pending_messages().next().unwrap().sequence_id;
                seq
            };

            // Simulate ambiguous failure by force dead-lettering directly
            // In production, this is done by the relay service when sink times out
            {
                let queue = node.queue_state();
                let mut guard = queue.write();
                guard
                    .force_dead_letter(seq, "timeout - ambiguous delivery status".to_string())
                    .expect("force_dead_letter failed");
            }

            // Verify state
            let queue = node.queue_state();
            let guard = queue.read();

            // Message should be dead-lettered immediately (not pending)
            assert_eq!(
                guard.pending_count(),
                0,
                "Message should not be pending after force_dead_letter"
            );
            assert_eq!(
                guard.dead_letter_count(),
                1,
                "Message should be in dead-letter queue"
            );

            // Verify reason is AmbiguousFailure
            let dead_letter = guard.dead_letters().next().unwrap();
            assert!(
                matches!(&dead_letter.reason, DeadLetterReason::AmbiguousFailure { reason } if reason.contains("timeout")),
                "Dead-letter reason should indicate ambiguous failure"
            );

            Ok(())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that regular nack triggers retry until max_retries, then dead-letters.
#[test]
#[allow(clippy::await_holding_lock)]
fn test_nack_retry_then_dead_letter() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    sim.host(node_host_name(1), move || {
        let temp_path = temp_path.clone();
        async move {
            let max_retries = 3;
            let data_dir = temp_path.join("node1");
            let node = create_sim_node(
                1,
                &[1],
                QueueConfig {
                    max_retries,
                    ..Default::default()
                },
                data_dir,
            )
            .await
            .expect("failed to create node");

            // Start RAFT RPC server
            let raft = node.raft().clone();
            tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

            node.initialize_cluster().await.ok();
            tokio::time::sleep(Duration::from_millis(500)).await;

            // Enqueue a message
            let msg = make_test_message(b"retry-test-msg", "host-1");
            node.enqueue(msg).await.expect("enqueue failed");

            // Nack multiple times - message should stay pending until max_retries
            for i in 0..max_retries {
                let queue = node.queue_state();
                let guard = queue.read();
                let seq = guard.pending_messages().next().unwrap().sequence_id;
                let retry_count = guard.pending_messages().next().unwrap().retry_count;
                drop(guard);

                // Nack it
                node.nack(seq, format!("retry attempt {}", i + 1))
                    .await
                    .expect("nack failed");

                let queue = node.queue_state();
                let guard = queue.read();
                if i < max_retries - 1 {
                    // Should still be pending
                    assert_eq!(
                        guard.pending_count(),
                        1,
                        "Message should be pending after {} nacks (retry_count was {})",
                        i + 1,
                        retry_count
                    );
                    assert_eq!(guard.dead_letter_count(), 0);
                } else {
                    // Final nack should dead-letter it
                    assert_eq!(
                        guard.pending_count(),
                        0,
                        "Message should be dead-lettered after {} nacks",
                        max_retries
                    );
                    assert_eq!(guard.dead_letter_count(), 1);
                }
            }

            // Verify dead-letter reason
            let queue = node.queue_state();
            let guard = queue.read();
            let dead_letter = guard.dead_letters().next().unwrap();
            assert!(
                matches!(&dead_letter.reason, DeadLetterReason::MaxRetriesExceeded { retries, .. } if *retries == max_retries),
                "Dead-letter reason should indicate max retries exceeded"
            );

            Ok(())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that deduplication works across cluster replication.
#[test]
#[allow(clippy::await_holding_lock)]
fn test_dedup_across_replicated_cluster() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(20))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let node1_pending = Arc::new(AtomicU64::new(0));
    let node2_pending = Arc::new(AtomicU64::new(0));
    let node1_dedup_count = Arc::new(AtomicU64::new(0));
    let node2_dedup_count = Arc::new(AtomicU64::new(0));

    // Set up node 1 (will be leader)
    {
        let n1_pending = node1_pending.clone();
        let n1_dedup = node1_dedup_count.clone();
        let temp_path = temp_path.clone();
        sim.host(node_host_name(1), move || {
            let n1_pending = n1_pending.clone();
            let n1_dedup = n1_dedup.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                tokio::time::sleep(Duration::from_millis(200)).await;
                node.initialize_cluster().await.ok();

                // Wait for election
                tokio::time::sleep(Duration::from_secs(2)).await;

                // Enqueue unique messages
                for i in 0..5 {
                    let msg = make_test_message(format!("cluster-msg-{}", i).as_bytes(), "host-1");
                    node.enqueue(msg).await.ok();
                }

                // Try to enqueue duplicates (should be rejected)
                for i in 0..5 {
                    let msg = make_test_message(format!("cluster-msg-{}", i).as_bytes(), "host-1");
                    node.enqueue(msg).await.ok();
                }

                // Record state
                tokio::time::sleep(Duration::from_secs(2)).await;
                let queue = node.queue_state();
                let guard = queue.read();
                n1_pending.store(guard.pending_count() as u64, Ordering::SeqCst);
                n1_dedup.store(guard.stats().total_deduplicated, Ordering::SeqCst);
                drop(guard);

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    // Set up node 2 (follower)
    {
        let n2_pending = node2_pending.clone();
        let n2_dedup = node2_dedup_count.clone();
        let temp_path = temp_path.clone();
        sim.host(node_host_name(2), move || {
            let n2_pending = n2_pending.clone();
            let n2_dedup = n2_dedup.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node2");
                let node = create_sim_node(2, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Record state after replication
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                    let queue = node.queue_state();
                    let guard = queue.read();
                    n2_pending.store(guard.pending_count() as u64, Ordering::SeqCst);
                    n2_dedup.store(guard.stats().total_deduplicated, Ordering::SeqCst);
                });

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    // Verification client
    let n1_p = node1_pending.clone();
    let n2_p = node2_pending.clone();
    let n1_d = node1_dedup_count.clone();
    let n2_d = node2_dedup_count.clone();
    sim.client("verifier", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let n1_pending = n1_p.load(Ordering::SeqCst);
        let n2_pending = n2_p.load(Ordering::SeqCst);
        let n1_dedup = n1_d.load(Ordering::SeqCst);
        let n2_dedup = n2_d.load(Ordering::SeqCst);

        eprintln!(
            "Node1: pending={}, deduplicated={}; Node2: pending={}, deduplicated={}",
            n1_pending, n1_dedup, n2_pending, n2_dedup
        );

        // Both nodes should have exactly 5 pending (not 10)
        assert_eq!(
            n1_pending, 5,
            "Node 1 should have 5 pending (duplicates rejected)"
        );
        assert_eq!(
            n2_pending, 5,
            "Node 2 should have 5 pending (replicated state)"
        );

        // Node 1 (leader) should have recorded 5 deduplications
        assert_eq!(n1_dedup, 5, "Node 1 should have rejected 5 duplicates");

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test ack removes message and doesn't affect other pending messages.
#[test]
fn test_ack_removes_only_target_message() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    sim.host(node_host_name(1), move || {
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
            tokio::time::sleep(Duration::from_millis(500)).await;

            // Enqueue 3 messages
            for i in 0..3 {
                let msg = make_test_message(format!("ack-test-{}", i).as_bytes(), "host-1");
                node.enqueue(msg).await.expect("enqueue failed");
            }

            // Verify 3 pending
            {
                let queue = node.queue_state();
                let guard = queue.read();
                assert_eq!(guard.pending_count(), 3);
            }

            // Ack the middle one (sequence 2)
            node.ack(2).await.expect("ack failed");

            // Verify state
            let queue = node.queue_state();
            let guard = queue.read();
            assert_eq!(guard.pending_count(), 2, "Should have 2 pending after ack");
            assert_eq!(guard.dead_letter_count(), 0, "No dead letters");

            // Remaining should be seq 1 and 3
            let seqs: Vec<_> = guard.pending_messages().map(|m| m.sequence_id).collect();
            assert!(seqs.contains(&1), "Seq 1 should remain");
            assert!(seqs.contains(&3), "Seq 3 should remain");
            assert!(!seqs.contains(&2), "Seq 2 should be gone");

            Ok(())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
