//! Leader failover test with local buffering.
//!
//! This test verifies that local buffering prevents message loss during leader failover.
//! Unlike the direct RAFT write tests, this test simulates the RelayService architecture:
//!
//! 1. All nodes receive and buffer messages locally (no RAFT writes from non-leaders)
//! 2. Only the leader drains its local buffer to RAFT
//! 3. On leader failover, the new leader drains its own buffer
//! 4. Deduplication at RAFT level handles messages buffered on multiple nodes
//!
//! This test should PASS, demonstrating that local buffering fixes the message loss bug.

use resilient_relay_core::buffer::{LocalBuffer, LocalBufferConfig};
use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::{Command, SerializableRelayMessage};
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{node_host_name, node_rpc_addr, RAFT_PORT};
use prost::bytes::Bytes;
use std::collections::HashSet;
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

/// Test that local buffering prevents message loss during leader failover.
///
/// Architecture:
/// - Each node has a LocalBuffer and buffers messages locally
/// - Only the leader drains buffer to RAFT
/// - On failover, the new leader has the same messages in its buffer
/// - This should result in ZERO message loss
#[test]
fn test_local_buffer_prevents_message_loss() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(90))
        .tick_duration(Duration::from_millis(5))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Track all messages that were "received" by any node
    let messages_received = Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
    // Track messages successfully committed to RAFT
    let messages_committed = Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
    // Signal when to start sending messages
    let start_sending = Arc::new(AtomicBool::new(false));
    // Signal when to partition the leader
    let partition_leader = Arc::new(AtomicBool::new(false));
    // Signal when sending is complete
    let sending_complete = Arc::new(AtomicBool::new(false));
    // Count of messages each node buffered
    let buffer_counts = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)]);

    // Spawn all 3 nodes
    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let messages_received = messages_received.clone();
        let messages_committed = messages_committed.clone();
        let start_sending = start_sending.clone();
        let partition_leader = partition_leader.clone();
        let sending_complete = sending_complete.clone();
        let buffer_counts = buffer_counts.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let messages_received = messages_received.clone();
            let messages_committed = messages_committed.clone();
            let start_sending = start_sending.clone();
            let partition_leader = partition_leader.clone();
            let sending_complete = sending_complete.clone();
            let buffer_counts = buffer_counts.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                // Create local buffer for this node (memory-based for simulation)
                let local_buffer = Arc::new(LocalBuffer::new(
                    LocalBufferConfig {
                        max_messages: 10_000,
                        data_path: None,
                    },
                    "memory",
                ));

                // Spawn RPC server for all nodes
                tokio::spawn(serve_raft_turmoil(raft_server.clone(), RAFT_PORT));

                if node_id == 1 {
                    // Node 1 initializes cluster
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }

                // Wait for cluster to be ready
                tokio::time::sleep(Duration::from_secs(3)).await;

                // Spawn the "drain task" - leader only drains buffer to RAFT
                let drain_raft = raft_server.clone();
                let drain_buffer = local_buffer.clone();
                let drain_committed = messages_committed.clone();
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(Duration::from_millis(10));
                    loop {
                        interval.tick().await;

                        // Check if we're the leader
                        let metrics = drain_raft.metrics().borrow().clone();
                        let is_leader = metrics.current_leader == Some(node_id);

                        if is_leader {
                            // Drain up to 50 messages from local buffer
                            let messages = drain_buffer.drain(50);
                            for msg in messages {
                                let serializable: SerializableRelayMessage =
                                    resilient_relay_proto::RelayMessage {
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
                                    }.into();

                                let cmd = Command::Enqueue { message: serializable };

                                match drain_raft.client_write(cmd).await {
                                    Ok(result) => {
                                        if result.data.is_ok() || result.data.is_duplicate() {
                                            // Extract content from payload to track
                                            let content = String::from_utf8_lossy(&msg.payload);
                                            drain_committed.lock().unwrap().insert(content.to_string());
                                        }
                                    }
                                    Err(_) => {
                                        // Re-buffer the message if write fails
                                        // (simulates what RelayService does)
                                        drain_buffer.push(msg);
                                    }
                                }
                            }
                        }
                    }
                });

                // Wait for signal to start sending
                while !start_sending.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }

                // Each node receives and buffers the SAME messages locally
                // This simulates a fanout where all nodes get the same stream
                for msg_id in 0..100 {
                    // All nodes receive the same message content
                    let content = format!("buffered-msg-{:04}", msg_id);

                    // Record that this message was "received" by at least one node
                    messages_received.lock().unwrap().insert(content.clone());

                    // Create source message and push to LOCAL BUFFER (not RAFT)
                    let source_msg = resilient_relay_core::source::SourceMessage::new(
                        "type.googleapis.com/test.Message",
                        Bytes::from(content.clone()),
                        &format!("node-{}", node_id),
                    );

                    local_buffer.push(source_msg);
                    buffer_counts[(node_id - 1) as usize].fetch_add(1, Ordering::SeqCst);

                    // Small delay between messages
                    tokio::time::sleep(Duration::from_millis(5)).await;

                    // Messages 30-70 are sent while leader is partitioned
                    if msg_id == 30 && node_id == 1 {
                        partition_leader.store(true, Ordering::SeqCst);
                    }
                }

                if node_id == 1 {
                    // Wait for drain tasks to process remaining messages
                    // Need longer wait because after partition heal, leadership may be unstable
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    sending_complete.store(true, Ordering::SeqCst);
                }

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let messages_received_verify = messages_received.clone();
    let messages_committed_verify = messages_committed.clone();
    let start_sending_ctrl = start_sending.clone();
    let partition_leader_ctrl = partition_leader.clone();
    let sending_complete_ctrl = sending_complete.clone();
    let buffer_counts_verify = buffer_counts.clone();

    sim.client("controller", async move {
        // Wait for cluster setup
        tokio::time::sleep(Duration::from_secs(5)).await;

        // Start sending messages
        eprintln!("Controller: Starting message stream with local buffering...");
        start_sending_ctrl.store(true, Ordering::SeqCst);

        // Wait for signal to partition the leader
        while !partition_leader_ctrl.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Partition node 1 (the initial leader) from the cluster
        eprintln!("Controller: Partitioning leader (node1)...");
        turmoil::partition("node1", "node2");
        turmoil::partition("node1", "node3");

        // Let the partition persist for a while (new leader election happens)
        // During this time, node2 or node3 becomes the new leader and drains its buffer
        tokio::time::sleep(Duration::from_secs(5)).await;

        // Heal the partition
        eprintln!("Controller: Healing partition...");
        turmoil::repair("node1", "node2");
        turmoil::repair("node1", "node3");

        // Wait for sending to complete
        while !sending_complete_ctrl.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Wait for cluster to stabilize and drain remaining buffers
        // Need longer wait for leadership to stabilize after partition heal
        eprintln!("Controller: Waiting for stabilization and buffer draining...");
        tokio::time::sleep(Duration::from_secs(20)).await;

        // Verify results
        let received = messages_received_verify.lock().unwrap();
        let committed = messages_committed_verify.lock().unwrap();

        let received_count = received.len();
        let committed_count = committed.len();

        // Find messages that were received but never committed
        let lost_messages: Vec<_> = received
            .iter()
            .filter(|m| !committed.contains(*m))
            .cloned()
            .collect();

        let buffered: Vec<u64> = (0..3)
            .map(|i| buffer_counts_verify[i].load(Ordering::SeqCst))
            .collect();

        eprintln!("=== Local Buffer Failover Test Results ===");
        eprintln!("Messages received by cluster: {}", received_count);
        eprintln!("Messages committed to RAFT:   {}", committed_count);
        eprintln!("Messages LOST:                {}", lost_messages.len());
        eprintln!("");
        eprintln!("Per-node messages buffered: {:?}", buffered);
        eprintln!("");

        if !lost_messages.is_empty() {
            eprintln!("Lost messages (first 10): {:?}", &lost_messages[..lost_messages.len().min(10)]);
        }

        // THE KEY ASSERTION:
        // With local buffering, every message should eventually be committed.
        // The new leader (after failover) has the same messages in its buffer
        // and drains them to RAFT.
        if lost_messages.is_empty() {
            eprintln!("SUCCESS: Local buffering prevented all message loss during failover!");
            Ok(())
        } else {
            Err(format!(
                "MESSAGE LOSS DETECTED: {} out of {} messages were lost. \
                This should not happen with local buffering - messages should be \
                drained by whichever node becomes the leader.",
                lost_messages.len(),
                received_count
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
