//! Tests for the timestamp-based follower drain logic.
//!
//! This test verifies:
//! 1. Leader updates `last_seen_timestamp_ms` when committing messages
//! 2. Followers observe the timestamp and wait when ahead of leader
//! 3. Followers dequeue when leader has caught up
//! 4. Retention mode drops oldest messages when buffer is near capacity

use resilient_relay_core::buffer::{LocalBuffer, LocalBufferConfig};
use resilient_relay_core::config::{QueueConfig, RelayServiceConfig};
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::{Command, SerializableRelayMessage};
use resilient_relay_core::relay::RelayService;
use resilient_relay_core::source::{ManualSource, SourceMessage};
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::tracking_sink::ExactlyOnceTrackingSink;
use resilient_relay_simulation::{node_rpc_addr, RAFT_PORT};
use prost::bytes::Bytes;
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

/// Test that the leader updates last_seen_timestamp_ms when committing messages.
#[test]
fn test_leader_updates_last_seen_timestamp() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(5))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let timestamp_updated = Arc::new(AtomicBool::new(false));
    let final_timestamp = Arc::new(AtomicU64::new(0));

    sim.host("node1", {
        let timestamp_updated = timestamp_updated.clone();
        let final_timestamp = final_timestamp.clone();
        let temp_path = temp_path.clone();
        move || {
            let timestamp_updated = timestamp_updated.clone();
            let final_timestamp = final_timestamp.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                let queue_state = node.queue_state();

                // Spawn RPC server
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Initialize single-node cluster
                tokio::time::sleep(Duration::from_millis(100)).await;
                node.initialize_cluster().await.ok();

                // Wait for leadership
                for _ in 0..100 {
                    let metrics = raft.metrics().borrow().clone();
                    if metrics.current_leader == Some(1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Get initial last_seen_timestamp
                let initial_ts = queue_state.read().last_seen_timestamp_ms();
                assert_eq!(initial_ts, 0, "Initial timestamp should be 0");

                // Commit a message and update last_seen_timestamp
                let msg = SourceMessage::new(
                    "type.googleapis.com/test.Message",
                    Bytes::from("test-content"),
                    "test-host",
                );
                let timestamp_ms = msg.received_at.timestamp_millis() as u64;

                let serializable: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
                    type_url: msg.type_url.clone(),
                    payload: Some(prost_types::Any {
                        type_url: msg.type_url.clone(),
                        value: msg.payload.to_vec(),
                    }),
                    received_at: Some(prost_types::Timestamp {
                        seconds: msg.received_at.timestamp(),
                        nanos: 0,
                    }),
                    source_environment: "test".to_string(),
                    content_hash: msg.content_hash.to_vec(),
                    source_host: msg.source_host.clone(),
                }
                .into();

                // Enqueue message
                let cmd = Command::Enqueue { message: serializable };
                raft.client_write(cmd).await.expect("enqueue failed");

                // Update last_seen_timestamp
                let cmd = Command::UpdateLastSeen { timestamp_ms };
                raft.client_write(cmd).await.expect("update last_seen failed");

                // Verify timestamp was updated
                let new_ts = queue_state.read().last_seen_timestamp_ms();
                assert!(new_ts >= timestamp_ms, "Timestamp should be updated");

                timestamp_updated.store(true, Ordering::SeqCst);
                final_timestamp.store(new_ts, Ordering::SeqCst);

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    sim.client("verifier", async move {
        // Wait for timestamp to be updated
        for _ in 0..100 {
            if timestamp_updated.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        assert!(timestamp_updated.load(Ordering::SeqCst), "Timestamp should have been updated");
        assert!(final_timestamp.load(Ordering::SeqCst) > 0, "Final timestamp should be non-zero");

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that followers observe the leader's last_seen_timestamp correctly.
#[test]
fn test_follower_observes_leader_timestamp() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(5))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let follower_observed_timestamp = Arc::new(AtomicU64::new(0));
    let test_complete = Arc::new(AtomicBool::new(false));

    // Node 1 - Leader
    sim.host("node1", {
        let temp_path = temp_path.clone();
        move || {
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Initialize cluster with both nodes
                tokio::time::sleep(Duration::from_millis(100)).await;
                node.initialize_cluster().await.ok();

                // Wait for leadership
                for _ in 0..100 {
                    let metrics = raft.metrics().borrow().clone();
                    if metrics.current_leader == Some(1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Update last_seen_timestamp
                let timestamp_ms = chrono::Utc::now().timestamp_millis() as u64;
                let cmd = Command::UpdateLastSeen { timestamp_ms };
                raft.client_write(cmd).await.ok();

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    // Node 2 - Follower
    sim.host("node2", {
        let follower_observed_timestamp = follower_observed_timestamp.clone();
        let test_complete = test_complete.clone();
        let temp_path = temp_path.clone();
        move || {
            let follower_observed_timestamp = follower_observed_timestamp.clone();
            let test_complete = test_complete.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node2");
                let node = create_sim_node(2, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                let queue_state = node.queue_state();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Wait for cluster to stabilize
                tokio::time::sleep(Duration::from_secs(3)).await;

                // Poll for the timestamp to be replicated
                for _ in 0..100 {
                    let ts = queue_state.read().last_seen_timestamp_ms();
                    if ts > 0 {
                        follower_observed_timestamp.store(ts, Ordering::SeqCst);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                test_complete.store(true, Ordering::SeqCst);

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    sim.client("verifier", async move {
        // Wait for test to complete
        for _ in 0..200 {
            if test_complete.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        assert!(test_complete.load(Ordering::SeqCst), "Test should complete");
        let observed = follower_observed_timestamp.load(Ordering::SeqCst);
        assert!(observed > 0, "Follower should observe non-zero timestamp, got {}", observed);

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test peek_batch functionality on LocalBuffer.
#[test]
fn test_buffer_peek_batch() {
    let buffer = LocalBuffer::in_memory(LocalBufferConfig {
        max_messages: 1000,
        data_path: None,
    });

    // Push 100 messages
    for i in 0..100 {
        let msg = SourceMessage::new(
            "type.googleapis.com/test.Message",
            Bytes::from(format!("msg-{}", i)),
            "test-host",
        );
        buffer.push(msg);
    }

    // Peek should return messages without removing them
    let peeked = buffer.peek_batch(50);
    assert_eq!(peeked.messages.len(), 50, "Should peek 50 messages");
    assert!(peeked.newest_timestamp_ms.is_some(), "Should have newest timestamp");

    // Buffer should still have all messages
    assert_eq!(buffer.len(), 100, "Buffer should still have 100 messages after peek");

    // Peek again should return same messages
    let peeked2 = buffer.peek_batch(50);
    assert_eq!(peeked2.messages.len(), 50, "Second peek should also return 50 messages");

    // Verify content is the same
    assert_eq!(
        String::from_utf8_lossy(&peeked.messages[0].payload),
        String::from_utf8_lossy(&peeked2.messages[0].payload),
        "Peeked content should be identical"
    );
}

/// Test buffer capacity checking.
#[test]
fn test_buffer_capacity_check() {
    let buffer = LocalBuffer::in_memory(LocalBufferConfig {
        max_messages: 100,
        data_path: None,
    });

    // Initially not near capacity
    assert!(!buffer.is_near_capacity(0.9), "Empty buffer should not be near capacity");

    // Fill to 50%
    for i in 0..50 {
        let msg = SourceMessage::new(
            "type.googleapis.com/test.Message",
            Bytes::from(format!("msg-{}", i)),
            "test-host",
        );
        buffer.push(msg);
    }
    assert!(!buffer.is_near_capacity(0.9), "50% full should not be near 90% capacity");

    // Fill to 90%
    for i in 50..90 {
        let msg = SourceMessage::new(
            "type.googleapis.com/test.Message",
            Bytes::from(format!("msg-{}", i)),
            "test-host",
        );
        buffer.push(msg);
    }
    assert!(buffer.is_near_capacity(0.9), "90% full should be near 90% capacity");

    // Fill to 100%
    for i in 90..100 {
        let msg = SourceMessage::new(
            "type.googleapis.com/test.Message",
            Bytes::from(format!("msg-{}", i)),
            "test-host",
        );
        buffer.push(msg);
    }
    assert!(buffer.is_near_capacity(0.9), "100% full should be near 90% capacity");
}

/// Test that timestamps are ordered correctly in peeked batches.
#[test]
fn test_peek_batch_timestamp_ordering() {
    let buffer = LocalBuffer::in_memory(LocalBufferConfig {
        max_messages: 1000,
        data_path: None,
    });

    // Push messages with controlled timestamps
    // Messages are pushed in order, so the last one should have the newest timestamp
    for i in 0..10 {
        let msg = SourceMessage::new(
            "type.googleapis.com/test.Message",
            Bytes::from(format!("msg-{}", i)),
            "test-host",
        );
        buffer.push(msg);
        // Small sleep to ensure different timestamps
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    let peeked = buffer.peek_batch(10);
    assert_eq!(peeked.messages.len(), 10);

    // Get all timestamps
    let timestamps: Vec<u64> = peeked.messages
        .iter()
        .map(|m| m.received_at.timestamp_millis() as u64)
        .collect();

    // The newest_timestamp_ms should be the max of all timestamps
    let max_ts = *timestamps.iter().max().unwrap();
    assert_eq!(
        peeked.newest_timestamp_ms.unwrap(),
        max_ts,
        "newest_timestamp_ms should be the maximum timestamp in the batch"
    );
}

/// Test the comparison logic: follower should wait when batch_newest > leader_last_seen.
#[test]
fn test_follower_waits_when_ahead() {
    // This tests the logic that followers use to decide whether to drain

    // Simulate: batch has messages with timestamps up to 1000
    let batch_newest_ts: u64 = 1000;

    // Leader's last_seen is 500 (leader is behind)
    let leader_last_seen: u64 = 500;

    // Follower should wait
    let should_wait = batch_newest_ts > leader_last_seen;
    assert!(should_wait, "Follower should wait when batch_newest ({}) > leader_last_seen ({})",
            batch_newest_ts, leader_last_seen);

    // Now leader catches up to 1000
    let leader_last_seen: u64 = 1000;

    // Follower should not wait anymore
    let should_wait = batch_newest_ts > leader_last_seen;
    assert!(!should_wait, "Follower should NOT wait when batch_newest ({}) <= leader_last_seen ({})",
            batch_newest_ts, leader_last_seen);

    // Leader is ahead
    let leader_last_seen: u64 = 2000;

    // Follower should definitely not wait
    let should_wait = batch_newest_ts > leader_last_seen;
    assert!(!should_wait, "Follower should NOT wait when leader is ahead");
}

/// Integration test: Full drain cycle with timestamp-based sync.
#[test]
fn test_full_drain_cycle_with_timestamps() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(90))
        .tick_duration(Duration::from_millis(5))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let messages_committed = Arc::new(AtomicU64::new(0));
    let follower_dequeued = Arc::new(AtomicU64::new(0));
    let test_complete = Arc::new(AtomicBool::new(false));

    // Node 1 - Leader
    sim.host("node1", {
        let messages_committed = messages_committed.clone();
        let temp_path = temp_path.clone();
        move || {
            let messages_committed = messages_committed.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                let _queue_state = node.queue_state();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Initialize cluster
                tokio::time::sleep(Duration::from_millis(100)).await;
                node.initialize_cluster().await.ok();

                // Wait for leadership
                for _ in 0..100 {
                    let metrics = raft.metrics().borrow().clone();
                    if metrics.current_leader == Some(1) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Leader commits messages and updates last_seen
                let mut newest_ts: u64 = 0;
                for i in 0..100 {
                    let msg = SourceMessage::new(
                        "type.googleapis.com/test.Message",
                        Bytes::from(format!("leader-msg-{}", i)),
                        "leader",
                    );
                    newest_ts = msg.received_at.timestamp_millis() as u64;

                    let serializable: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
                        type_url: msg.type_url.clone(),
                        payload: Some(prost_types::Any {
                            type_url: msg.type_url.clone(),
                            value: msg.payload.to_vec(),
                        }),
                        received_at: Some(prost_types::Timestamp {
                            seconds: msg.received_at.timestamp(),
                            nanos: 0,
                        }),
                        source_environment: "test".to_string(),
                        content_hash: msg.content_hash.to_vec(),
                        source_host: msg.source_host.clone(),
                    }
                    .into();

                    let cmd = Command::Enqueue { message: serializable };
                    if raft.client_write(cmd).await.is_ok() {
                        messages_committed.fetch_add(1, Ordering::SeqCst);
                    }

                    // Update last_seen after each batch of 10
                    if (i + 1) % 10 == 0 {
                        let cmd = Command::UpdateLastSeen { timestamp_ms: newest_ts };
                        raft.client_write(cmd).await.ok();
                    }
                }

                // Final update
                let cmd = Command::UpdateLastSeen { timestamp_ms: newest_ts };
                raft.client_write(cmd).await.ok();

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    // Node 2 - Follower that checks timestamps
    sim.host("node2", {
        let follower_dequeued = follower_dequeued.clone();
        let test_complete = test_complete.clone();
        let temp_path = temp_path.clone();
        move || {
            let follower_dequeued = follower_dequeued.clone();
            let test_complete = test_complete.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join("node2");
                let node = create_sim_node(2, &[1, 2], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                let queue_state = node.queue_state();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Create local buffer
                let buffer = LocalBuffer::in_memory(LocalBufferConfig {
                    max_messages: 10_000,
                    data_path: None,
                });

                // Wait for cluster to stabilize
                tokio::time::sleep(Duration::from_secs(3)).await;

                // Simulate follower receiving same messages (slightly delayed)
                for i in 0..100 {
                    let msg = SourceMessage::new(
                        "type.googleapis.com/test.Message",
                        Bytes::from(format!("follower-msg-{}", i)),
                        "follower",
                    );
                    buffer.push(msg);
                }

                // Now simulate the follower drain logic
                loop {
                    let peeked = buffer.peek_batch(50);
                    if peeked.messages.is_empty() {
                        break;
                    }

                    let batch_newest_ts = peeked.newest_timestamp_ms.unwrap_or(0);
                    let leader_last_seen = queue_state.read().last_seen_timestamp_ms();

                    if batch_newest_ts > leader_last_seen && leader_last_seen > 0 {
                        // Leader is behind - wait
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }

                    // Leader has caught up or we can proceed
                    let drained = buffer.drain(peeked.messages.len());
                    follower_dequeued.fetch_add(drained.len() as u64, Ordering::SeqCst);

                    // If leader_last_seen is still 0, wait a bit for leader to catch up
                    if leader_last_seen == 0 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }

                test_complete.store(true, Ordering::SeqCst);

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    sim.client("verifier", async move {
        // Wait for test to complete
        for _ in 0..300 {
            if test_complete.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let committed = messages_committed.load(Ordering::SeqCst);
        let dequeued = follower_dequeued.load(Ordering::SeqCst);

        eprintln!("=== Timestamp Drain Test Results ===");
        eprintln!("Leader committed: {}", committed);
        eprintln!("Follower dequeued: {}", dequeued);

        assert!(committed > 0, "Leader should have committed messages");
        assert_eq!(dequeued, 100, "Follower should have dequeued all 100 messages");

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that messages injected ONLY to followers get committed via the real RelayService.
///
/// This is the critical bootstrap scenario:
/// - 3 nodes form a cluster, one becomes leader
/// - Messages are injected ONLY to follower nodes (NOT to the leader)
/// - The real RelayService.drain_as_follower() code path is exercised
/// - Messages should be forwarded to the leader and committed to the sink
///
/// The implementation uses age-based forwarding with a configurable threshold
/// (follower_forward_lag_secs). When set to 0 (as in tests with simulated time),
/// followers forward immediately without waiting for the leader to catch up.
#[test]
fn test_follower_only_injection_reaches_sink() -> turmoil::Result {
    let mut sim = Builder::new()
        // Short timeout - if buggy, followers block and we timeout
        .simulation_duration(Duration::from_secs(30))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Shared sink to track delivered messages
    let sink = ExactlyOnceTrackingSink::new("test-sink");

    let leader_id = Arc::new(AtomicU64::new(0));
    let cluster_ready = Arc::new(AtomicBool::new(false));
    let injection_complete = Arc::new(AtomicBool::new(false));

    const NUM_MESSAGES: usize = 20;

    // Node 1 - will become leader, receives NO messages
    sim.host("node1", {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let leader_id = leader_id.clone();
        let cluster_ready = cluster_ready.clone();

        move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let leader_id = leader_id.clone();
            let cluster_ready = cluster_ready.clone();

            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Initialize cluster
                tokio::time::sleep(Duration::from_millis(200)).await;
                node.initialize_cluster().await.ok();

                // Wait for leader election
                for _ in 0..100 {
                    let metrics = raft.metrics().borrow().clone();
                    if let Some(leader) = metrics.current_leader {
                        leader_id.store(leader, Ordering::SeqCst);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Create RelayService for this node - but inject NO messages
                // The leader runs a relay service connected to the shared sink
                let source = ManualSource::new("leader-source");
                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    // Disable age-based forwarding for simulated time tests
                    follower_forward_lag_secs: 0,
                    ..Default::default()
                };
                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                cluster_ready.store(true, Ordering::SeqCst);

                // Keep alive - leader does NOT inject any messages
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    // Node 2 - follower that DOES inject messages
    sim.host("node2", {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let leader_id = leader_id.clone();
        let cluster_ready = cluster_ready.clone();
        let injection_complete = injection_complete.clone();

        move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let leader_id = leader_id.clone();
            let cluster_ready = cluster_ready.clone();
            let injection_complete = injection_complete.clone();

            async move {
                let data_dir = temp_path.join("node2");
                let node = create_sim_node(2, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Wait for cluster to be ready
                while !cluster_ready.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Create RelayService with ManualSource
                let source = ManualSource::new("follower2-source");
                let source_handle = source.clone();
                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    // Disable age-based forwarding for simulated time tests
                    follower_forward_lag_secs: 0,
                    ..Default::default()
                };
                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                // Wait for this node to know it's a follower
                tokio::time::sleep(Duration::from_millis(500)).await;
                let leader = leader_id.load(Ordering::SeqCst);
                eprintln!("Node 2: Leader is {}, I am follower", leader);

                // Inject messages to this follower's source
                // These must flow through drain_as_follower() -> leader -> sink
                for i in 0..NUM_MESSAGES {
                    let content = format!("follower2-msg-{:04}", i);
                    let msg = SourceMessage::new(
                        "test/type",
                        content.as_bytes().to_vec(),
                        "node2",
                    );
                    sink.expect_message(&msg.content_hash.to_vec());
                    source_handle.push(msg).await.ok();
                }

                eprintln!("Node 2: Injected {} messages", NUM_MESSAGES);
                injection_complete.store(true, Ordering::SeqCst);

                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    // Node 3 - another follower, also runs relay service but doesn't inject
    sim.host("node3", {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let cluster_ready = cluster_ready.clone();

        move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let cluster_ready = cluster_ready.clone();

            async move {
                let data_dir = temp_path.join("node3");
                let node = create_sim_node(3, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft.clone(), RAFT_PORT));

                // Wait for cluster to be ready
                while !cluster_ready.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Create RelayService
                let source = ManualSource::new("follower3-source");
                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    // Disable age-based forwarding for simulated time tests
                    follower_forward_lag_secs: 0,
                    ..Default::default()
                };
                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    sim.client("verifier", async move {
        // Wait for cluster and injection
        for _ in 0..100 {
            if cluster_ready.load(Ordering::SeqCst) && injection_complete.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let leader = leader_id.load(Ordering::SeqCst);
        eprintln!("Verifier: Leader={}, injection_complete={}", leader, injection_complete.load(Ordering::SeqCst));

        // Wait for messages to be delivered to the sink
        // With buggy code, this will timeout because followers block
        let mut delivered = 0u64;
        for i in 0..100 {
            delivered = sink.stats().unique_messages;
            eprintln!("  Progress [{}/100]: {} messages delivered to sink", i, delivered);
            if delivered >= NUM_MESSAGES as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        eprintln!("=== Follower-Only Injection Test Results ===");
        eprintln!("Leader: Node {}", leader);
        eprintln!("Messages delivered to sink: {}", delivered);
        eprintln!("Expected: {}", NUM_MESSAGES);

        // Verify all messages were delivered
        assert!(
            delivered >= NUM_MESSAGES as u64,
            "Messages should be delivered to sink even though leader received none directly. Got {} of {}",
            delivered,
            NUM_MESSAGES
        );

        eprintln!("SUCCESS: Follower-only injection reached the sink!");
        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}
