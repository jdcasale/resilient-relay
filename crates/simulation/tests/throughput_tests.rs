//! High throughput tests for RAFT cluster simulation.
//!
//! These tests verify the cluster can handle high message volumes
//! from multiple concurrent writers while maintaining consistency.
//!
//! ## Latency Benchmark Tests
//!
//! The latency benchmark tests measure throughput under various network
//! latency conditions to understand real-world performance characteristics.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::{Command, SerializableRelayMessage};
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

/// Configuration for throughput benchmark tests.
#[derive(Clone)]
struct ThroughputBenchConfig {
    /// Number of messages to send.
    message_count: u64,
    /// Network latency in milliseconds (RTT/2 for each direction).
    latency_ms: u64,
    /// Batch size for enqueue operations.
    batch_size: usize,
    /// Number of concurrent writers.
    writer_count: u32,
}

impl ThroughputBenchConfig {
    fn with_latency(latency_ms: u64) -> Self {
        Self {
            message_count: 500,
            latency_ms,
            batch_size: 50,
            writer_count: 1,
        }
    }
}

/// Run a throughput benchmark with the given configuration.
/// Returns (messages_processed, elapsed_ms, throughput_per_sec).
fn run_throughput_benchmark(config: ThroughputBenchConfig) -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(300))
        .tick_duration(Duration::from_millis(1))
        .build();

    // Set network latency between all hosts
    if config.latency_ms > 0 {
        let latency = Duration::from_millis(config.latency_ms);
        sim.set_max_message_latency(latency);
    }

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_enqueued = Arc::new(AtomicU64::new(0));
    let total_acked = Arc::new(AtomicU64::new(0));
    let elapsed_ms = Arc::new(AtomicU64::new(0));
    let benchmark_done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let config_clone = config.clone();

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let enqueued = total_enqueued.clone();
        let acked = total_acked.clone();
        let elapsed = elapsed_ms.clone();
        let done = benchmark_done.clone();
        let cfg = config_clone.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let enqueued = enqueued.clone();
            let acked = acked.clone();
            let elapsed = elapsed.clone();
            let done = done.clone();
            let cfg = cfg.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();

                // Spawn RPC server for all nodes
                tokio::spawn(serve_raft_turmoil(raft_server.clone(), RAFT_PORT));

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Start timing from within the node
                    let start = tokio::time::Instant::now();

                    // Send messages in batches
                    let mut batch = Vec::new();
                    for msg_id in 0..cfg.message_count {
                        let content = format!("bench-msg-{:08}", msg_id);
                        let msg = make_test_message(content.as_bytes(), "bench-host");
                        let message: SerializableRelayMessage = msg.into();
                        batch.push(message);

                        if batch.len() >= cfg.batch_size || msg_id == cfg.message_count - 1 {
                            // Send batch
                            let cmd = Command::EnqueueBatch {
                                messages: batch.clone(),
                            };
                            match raft_server.client_write(cmd).await {
                                Ok(result) => {
                                    if let resilient_relay_core::raft::types::Response::BatchResult {
                                        results,
                                    } = result.data
                                    {
                                        for r in &results {
                                            if matches!(
                                                r,
                                                resilient_relay_core::raft::types::BatchItemResult::Enqueued { .. }
                                            ) {
                                                enqueued.fetch_add(1, Ordering::SeqCst);
                                            }
                                        }
                                    }
                                }
                                Err(_) => {}
                            }
                            batch.clear();
                        }
                    }

                    // Now ack all messages in batches to simulate relay
                    let queue_state = node.queue_state();
                    loop {
                        let pending: Vec<u64> = {
                            let queue = queue_state.read();
                            queue
                                .peek_batch(cfg.batch_size)
                                .iter()
                                .map(|m| m.sequence_id)
                                .collect()
                        };

                        if pending.is_empty() {
                            break;
                        }

                        let cmd = Command::AckBatch {
                            sequence_ids: pending.clone(),
                        };
                        match raft_server.client_write(cmd).await {
                            Ok(_) => {
                                acked.fetch_add(pending.len() as u64, Ordering::SeqCst);
                            }
                            Err(_) => {}
                        }
                    }

                    // Record elapsed time
                    elapsed.store(start.elapsed().as_millis() as u64, Ordering::SeqCst);
                    done.store(true, Ordering::SeqCst);
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let enqueued_verify = total_enqueued.clone();
    let acked_verify = total_acked.clone();
    let elapsed_verify = elapsed_ms.clone();
    let done_verify = benchmark_done.clone();
    let latency_ms = config.latency_ms;
    let message_count = config.message_count;
    let batch_size = config.batch_size;

    sim.client("benchmark", async move {
        // Wait for benchmark to complete
        while !done_verify.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let enqueued = enqueued_verify.load(Ordering::SeqCst);
        let acked = acked_verify.load(Ordering::SeqCst);
        let elapsed_ms = elapsed_verify.load(Ordering::SeqCst);

        // Calculate throughput based on simulated time
        let throughput = if elapsed_ms > 0 {
            (acked as f64 / elapsed_ms as f64) * 1000.0
        } else {
            0.0
        };

        eprintln!("=== Throughput Benchmark Results (latency={}ms, batch={}) ===", latency_ms, batch_size);
        eprintln!("Messages enqueued: {}", enqueued);
        eprintln!("Messages acked:    {}", acked);
        eprintln!("Simulated time:    {}ms", elapsed_ms);
        eprintln!("Throughput:        {:.1} msg/sec", throughput);
        eprintln!("");

        if acked >= message_count {
            Ok(())
        } else {
            Err(format!(
                "Only {} of {} messages were acked",
                acked, message_count
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test high-throughput with concurrent writers.
///
/// Verifies the cluster can handle many messages from multiple sources
/// while maintaining consistency.
#[test]
fn test_high_throughput_concurrent_writes() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(30))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_enqueued = Arc::new(AtomicU64::new(0));
    let total_duplicates = Arc::new(AtomicU64::new(0));
    let final_pending = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let enqueued = total_enqueued.clone();
        let duplicates = total_duplicates.clone();
        let pending = final_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let enqueued = enqueued.clone();
            let duplicates = duplicates.clone();
            let pending = pending.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();
                let queue_state = node.queue_state();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Spawn RPC server
                    tokio::spawn(serve_raft_turmoil(raft_server.clone(), RAFT_PORT));

                    // Wait for leader election
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Spawn multiple concurrent writers
                    let mut handles = Vec::new();
                    for writer_id in 0..5 {
                        let node_clone = node.raft().clone();
                        let enqueued = enqueued.clone();
                        let duplicates = duplicates.clone();

                        handles.push(tokio::spawn(async move {
                            for msg_id in 0..20 {
                                // Each writer sends unique messages
                                let content = format!("writer-{}-msg-{}", writer_id, msg_id);
                                let msg = make_test_message(
                                    content.as_bytes(),
                                    &format!("host-{}", writer_id),
                                );

                                let message: SerializableRelayMessage = msg.into();
                                let cmd = Command::Enqueue { message };

                                match node_clone.client_write(cmd).await {
                                    Ok(result) => {
                                        if result.data.is_ok() {
                                            enqueued.fetch_add(1, Ordering::SeqCst);
                                        } else if result.data.is_duplicate() {
                                            duplicates.fetch_add(1, Ordering::SeqCst);
                                        }
                                    }
                                    Err(_) => {}
                                }

                                // Small delay between messages
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                        }));
                    }

                    // Wait for all writers to complete
                    for handle in handles {
                        let _ = handle.await;
                    }

                    // Record final pending count
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    pending.store(queue_state.read().pending_count() as u64, Ordering::SeqCst);

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }

                // Other nodes just run RPC server
                serve_raft_turmoil(raft_server, RAFT_PORT)
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error> { e.to_string().into() })
            }
        });
    }

    let enqueued_verify = total_enqueued.clone();
    let duplicates_verify = total_duplicates.clone();
    let pending_verify = final_pending.clone();

    sim.client("test", async move {
        // Wait for all writes to complete
        tokio::time::sleep(Duration::from_secs(20)).await;

        let enqueued = enqueued_verify.load(Ordering::SeqCst);
        let duplicates = duplicates_verify.load(Ordering::SeqCst);
        let pending = pending_verify.load(Ordering::SeqCst);

        // 5 writers * 20 messages each = 100 unique messages
        // All should be enqueued (no duplicates since content is unique)
        if enqueued == 100 && duplicates == 0 && pending == 100 {
            Ok(())
        } else {
            Err(format!(
                "Expected 100 enqueued, 0 duplicates, 100 pending. Got {} enqueued, {} duplicates, {} pending",
                enqueued, duplicates, pending
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

// ============================================================================
// Latency Benchmark Tests
// ============================================================================
//
// These tests measure throughput under different network latency conditions.
// Run with: cargo test -p resilient-relay-simulation --test throughput_tests bench_latency -- --nocapture

/// Benchmark throughput with 0ms latency (local/ideal conditions).
#[test]
fn bench_latency_0ms() -> turmoil::Result {
    run_throughput_benchmark(ThroughputBenchConfig::with_latency(0))
}

/// Benchmark throughput with 1ms latency (same-rack/datacenter).
#[test]
fn bench_latency_1ms() -> turmoil::Result {
    run_throughput_benchmark(ThroughputBenchConfig::with_latency(1))
}

/// Benchmark throughput with 5ms latency (same datacenter, different racks).
#[test]
fn bench_latency_5ms() -> turmoil::Result {
    run_throughput_benchmark(ThroughputBenchConfig::with_latency(5))
}

/// Benchmark throughput with 20ms latency (cross-AZ within region).
#[test]
fn bench_latency_20ms() -> turmoil::Result {
    run_throughput_benchmark(ThroughputBenchConfig::with_latency(20))
}

/// Benchmark throughput with 50ms latency (cross-region).
#[test]
fn bench_latency_50ms() -> turmoil::Result {
    run_throughput_benchmark(ThroughputBenchConfig::with_latency(50))
}

/// Run all latency benchmarks and compare results.
#[test]
fn bench_latency_comparison() -> turmoil::Result {
    eprintln!("\n========================================");
    eprintln!("Running Latency Comparison Benchmarks");
    eprintln!("========================================\n");

    for latency in [0, 1, 5, 20, 50] {
        run_throughput_benchmark(ThroughputBenchConfig::with_latency(latency))?;
    }

    eprintln!("========================================");
    eprintln!("All latency benchmarks completed");
    eprintln!("========================================\n");

    Ok(())
}
