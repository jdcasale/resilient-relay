//! End-to-end exactly-once delivery tests with multi-node RAFT clusters.
//!
//! These tests use the actual production RaftNode and RelayService code,
//! with only the network layer swapped for turmoil simulation.
//!
//! Verifies:
//! 1. **No message loss**: Every message injected is delivered to the sink
//! 2. **No duplicates**: No message is delivered more than once

use resilient_relay_core::config::{LocalBufferConfig, QueueConfig, RelayServiceConfig, SinkConfig};
use resilient_relay_core::raft::node::RaftNode;
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::relay::RelayService;
use resilient_relay_core::source::ManualSource;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::tracking_sink::ExactlyOnceTrackingSink;
use resilient_relay_simulation::{make_test_message, node_host_name, node_rpc_addr, RAFT_PORT};
use std::sync::atomic::{AtomicBool, Ordering};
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

    let config = resilient_relay_core::raft::node::RaftNodeConfig {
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

/// Test exactly-once delivery during leader failover.
///
/// This test runs actual RelayService instances with turmoil networking.
/// It verifies that messages are delivered exactly once even when the
/// leader is partitioned mid-processing.
#[test]
fn test_leader_failover_exactly_once() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(Duration::from_millis(10))
        .build();

    // Shared state
    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let sink = ExactlyOnceTrackingSink::new("test-sink");
    let cluster_ready = Arc::new(AtomicBool::new(false));
    let ingestion_done = Arc::new(AtomicBool::new(false));
    let partition_active = Arc::new(AtomicBool::new(false));
    let test_complete = Arc::new(AtomicBool::new(false));

    const NUM_MESSAGES: usize = 100;

    // Node 1: Initial leader
    {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let cluster_ready = cluster_ready.clone();
        let ingestion_done = ingestion_done.clone();
        let partition_active = partition_active.clone();
        let test_complete = test_complete.clone();

        sim.host("node1", move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let cluster_ready = cluster_ready.clone();
            let ingestion_done = ingestion_done.clone();
            let partition_active = partition_active.clone();
            let test_complete = test_complete.clone();

            async move {
                let data_dir = temp_path.join("node1");
                let node = create_sim_node(1, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Initialize cluster
                tokio::time::sleep(Duration::from_millis(200)).await;
                node.initialize_cluster().await.ok();

                // Wait for leader election
                node.wait_for_leader(Duration::from_secs(10)).await;
                cluster_ready.store(true, Ordering::SeqCst);

                // Create source and service
                let source = ManualSource::new("test-source");
                let source_handle = source.clone();

                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    ..Default::default()
                };

                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));

                // Start the service
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                // Inject messages
                for i in 0..NUM_MESSAGES {
                    let content = format!("msg-{:06}", i);
                    let msg = resilient_relay_core::source::SourceMessage::new(
                        "test/type",
                        content.as_bytes().to_vec(),
                        "node1",
                    );
                    sink.expect_message(&msg.content_hash.to_vec());
                    source_handle.push(msg).await.ok();
                }

                ingestion_done.store(true, Ordering::SeqCst);
                eprintln!("Node 1: Injected {} messages", NUM_MESSAGES);

                // Wait for partition or completion
                while !partition_active.load(Ordering::SeqCst) && !test_complete.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }

                if partition_active.load(Ordering::SeqCst) {
                    eprintln!("Node 1: Partitioned, shutting down service");
                    service.shutdown();
                }

                while !test_complete.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }

                Ok(())
            }
        });
    }

    // Node 2: Takes over after partition
    {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let cluster_ready = cluster_ready.clone();
        let partition_active = partition_active.clone();
        let test_complete = test_complete.clone();

        sim.host("node2", move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let cluster_ready = cluster_ready.clone();
            let partition_active = partition_active.clone();
            let test_complete = test_complete.clone();

            async move {
                let data_dir = temp_path.join("node2");
                let node = create_sim_node(2, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Wait for cluster to be ready
                while !cluster_ready.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Create source and service (source won't receive messages, just for service)
                let source = ManualSource::new("node2-source");

                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    ..Default::default()
                };

                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));

                // Start the service
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                // Wait for partition
                while !partition_active.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                eprintln!("Node 2: Partition active, waiting for leader election");

                // Wait for new leader election
                for _ in 0..100 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    if node.is_leader() {
                        eprintln!("Node 2: Became leader");
                        break;
                    }
                    if let Some(leader) = node.current_leader() {
                        if leader != 1 {
                            eprintln!("Node 2: New leader is {}", leader);
                            break;
                        }
                    }
                }

                // Continue running until test complete
                while !test_complete.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }

                service.shutdown();
                Ok(())
            }
        });
    }

    // Node 3: Backup
    {
        let temp_path = temp_path.clone();
        let sink = sink.clone();
        let cluster_ready = cluster_ready.clone();
        let partition_active = partition_active.clone();
        let test_complete = test_complete.clone();

        sim.host("node3", move || {
            let temp_path = temp_path.clone();
            let sink = sink.clone();
            let cluster_ready = cluster_ready.clone();
            let partition_active = partition_active.clone();
            let test_complete = test_complete.clone();

            async move {
                let data_dir = temp_path.join("node3");
                let node = create_sim_node(3, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Wait for cluster ready
                while !cluster_ready.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                // Create source and service
                let source = ManualSource::new("node3-source");

                let config = RelayServiceConfig {
                    consume_interval: Duration::from_millis(50),
                    local_buffer_drain_interval: Duration::from_millis(50),
                    buffer_type: "memory".to_string(),
                    ..Default::default()
                };

                let service = Arc::new(RelayService::new(config, node.clone(), source, sink.clone()));

                // Start the service
                let service_handle = service.clone();
                tokio::spawn(async move {
                    let _ = service_handle.run().await;
                });

                // Wait for test complete
                while !test_complete.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }

                service.shutdown();
                Ok(())
            }
        });
    }

    // Controller
    let sink_ctrl = sink.clone();
    let cluster_ready_ctrl = cluster_ready.clone();
    let ingestion_done_ctrl = ingestion_done.clone();
    let partition_active_ctrl = partition_active.clone();
    let test_complete_ctrl = test_complete.clone();

    sim.client("controller", async move {
        // Wait for cluster ready
        while !cluster_ready_ctrl.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        eprintln!("Controller: Cluster ready");

        // Wait for ingestion
        while !ingestion_done_ctrl.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        eprintln!("Controller: Ingestion done");

        // Let some messages be processed before partition
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Check progress
        let stats = sink_ctrl.stats();
        eprintln!(
            "Controller: Before partition - delivered={}, duplicates={}",
            stats.unique_messages, stats.duplicate_count
        );

        // Partition node 1
        eprintln!("Controller: Partitioning node1");
        turmoil::partition("node1", "node2");
        turmoil::partition("node1", "node3");
        partition_active_ctrl.store(true, Ordering::SeqCst);

        // Wait for all messages to be delivered
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;

            let stats = sink_ctrl.stats();
            eprintln!(
                "Controller: Progress - delivered={}/{}",
                stats.unique_messages, NUM_MESSAGES
            );

            if stats.unique_messages >= NUM_MESSAGES as u64 {
                eprintln!("Controller: All messages delivered");
                break;
            }

            if tokio::time::Instant::now() > deadline {
                eprintln!("Controller: Timeout");
                break;
            }
        }

        // Signal completion
        test_complete_ctrl.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;

        // Verify exactly-once delivery
        match sink_ctrl.verify_exactly_once() {
            Ok(stats) => {
                eprintln!("=== SUCCESS ===");
                eprintln!("Delivered: {}", stats.unique_messages);
                eprintln!("Duplicates: {}", stats.duplicate_count);
                Ok(())
            }
            Err(e) => {
                eprintln!("=== FAILURE ===");
                eprintln!("{}", e);
                Err(e.into())
            }
        }
    });

    // Keep temp_dir alive for the duration of the simulation
    let _temp_dir = temp_dir;
    sim.run()
}
