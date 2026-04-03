//! Message lifecycle tests for RAFT cluster simulation.
//!
//! These tests verify correct handling of message acknowledgment,
//! negative acknowledgment, dead letter queue, and backpressure.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::Response;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{make_test_message, node_rpc_addr, RAFT_PORT};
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

/// Test message acknowledgment.
#[test]
fn test_message_ack() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(10))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let pending_after_ack = Arc::new(AtomicU64::new(999));
    let pending_clone = pending_after_ack.clone();

    sim.host("node1", move || {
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

                // Enqueue a message
                let msg = make_test_message(b"test message", "host-1");
                let response = node.enqueue(msg).await.expect("enqueue failed");

                let seq_id = match response {
                    Response::Enqueued { sequence_id } => sequence_id,
                    _ => panic!("expected Enqueued response"),
                };

                // Ack the message
                node.ack(seq_id).await.expect("ack failed");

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

    let pending_verify = pending_after_ack.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(5)).await;

        let pending = pending_verify.load(Ordering::SeqCst);
        if pending == 0 {
            Ok(())
        } else {
            Err(format!("Expected 0 pending after ack, got {}", pending).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test dead letter queue behavior.
///
/// Verifies that messages are moved to the dead letter queue after
/// exceeding the maximum retry count.
#[test]
fn test_dead_letter_after_max_retries() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let dead_letter_count = Arc::new(AtomicU64::new(0));
    let pending_count = Arc::new(AtomicU64::new(0));

    let dl_clone = dead_letter_count.clone();
    let pending_clone = pending_count.clone();

    sim.host("node1", move || {
        let dead_letter = dl_clone.clone();
        let pending = pending_clone.clone();
        let temp_path = temp_path.clone();
        async move {
            // Use a queue config with low max_retries for testing
            let queue_config = QueueConfig {
                max_retries: 2, // Fail after 2 retries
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
                tokio::time::sleep(Duration::from_secs(2)).await;

                // Enqueue a message
                let msg = make_test_message(b"will-fail", "host-1");
                let response = node.enqueue(msg).await.expect("enqueue failed");
                let seq_id = match response {
                    Response::Enqueued { sequence_id } => sequence_id,
                    _ => panic!("expected Enqueued response"),
                };

                // Nack it max_retries + 1 times (0, 1, 2 = 3 nacks for max_retries=2)
                for i in 0..3 {
                    let result = node.nack(seq_id, format!("error-{}", i)).await;
                    match result {
                        Ok(Response::DeadLettered) => {
                            // Message was dead-lettered
                            break;
                        }
                        Ok(Response::Ok) => {
                            // Message will be retried
                        }
                        Ok(other) => {
                            panic!("Unexpected nack response: {:?}", other);
                        }
                        Err(e) => {
                            panic!("Nack failed: {}", e);
                        }
                    }
                }

                // Check queue state
                let queue = node.queue_state();
                {
                    let q = queue.read();
                    dead_letter.store(q.dead_letter_count() as u64, Ordering::SeqCst);
                    pending.store(q.pending_count() as u64, Ordering::SeqCst);
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            });

            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    });

    let dl_verify = dead_letter_count.clone();
    let pending_verify = pending_count.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let dl = dl_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);

        if dl == 1 && pending == 0 {
            Ok(())
        } else {
            Err(format!(
                "Expected 1 dead letter, 0 pending. Got {} dead letters, {} pending",
                dl, pending
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test queue full backpressure.
///
/// Verifies that the queue correctly rejects messages when full.
#[test]
fn test_queue_full_backpressure() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(15))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let successful_enqueues = Arc::new(AtomicU64::new(0));
    let queue_full_responses = Arc::new(AtomicU64::new(0));

    let success_clone = successful_enqueues.clone();
    let full_clone = queue_full_responses.clone();

    sim.host("node1", move || {
        let successful = success_clone.clone();
        let queue_full = full_clone.clone();
        let temp_path = temp_path.clone();
        async move {
            // Use a queue config with very small max_pending_bytes (~3 messages worth)
            let queue_config = QueueConfig {
                max_pending_bytes: 500,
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
                tokio::time::sleep(Duration::from_secs(2)).await;

                // Try to enqueue more messages than the queue can hold
                for i in 0..10 {
                    let msg = make_test_message(format!("msg-{}", i).as_bytes(), "host-1");
                    if let Ok(response) = node.enqueue(msg).await {
                        match response {
                            Response::Enqueued { .. } => {
                                successful.fetch_add(1, Ordering::SeqCst);
                            }
                            Response::QueueFull => {
                                queue_full.fetch_add(1, Ordering::SeqCst);
                            }
                            _ => {}
                        }
                    }
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            });

            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        }
    });

    let success_verify = successful_enqueues.clone();
    let full_verify = queue_full_responses.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(8)).await;

        let successful = success_verify.load(Ordering::SeqCst);
        let queue_full = full_verify.load(Ordering::SeqCst);

        // Should have some successful and some queue full (exact count depends on message sizes)
        if (2..=5).contains(&successful) && queue_full >= 5 {
            Ok(())
        } else {
            Err(format!(
                "Expected 3 successful, 7 queue full. Got {} successful, {} queue full",
                successful, queue_full
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
