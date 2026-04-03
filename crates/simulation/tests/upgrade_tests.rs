//! Rolling upgrade and version negotiation tests for RAFT cluster simulation.
//!
//! These tests verify correct behavior during rolling upgrades, including
//! snapshot version negotiation and mixed-version cluster handling.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_core::raft::types::{Command, SNAPSHOT_VERSION};
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{node_host_name, node_rpc_addr, RAFT_PORT};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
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

/// Test zero-downtime upgrade behavior with automatic snapshot version negotiation.
///
/// This test simulates a rolling upgrade scenario where:
/// 1. Nodes start without reporting capabilities (effective version = 1)
/// 2. Nodes are "upgraded" one by one, reporting higher snapshot versions
/// 3. While any node hasn't reported or reports v1, effective version stays at 1
/// 4. Once all nodes report the new version, effective version upgrades automatically
///
/// This ensures that during a rolling upgrade, the leader always writes snapshots
/// in a format that all nodes can read.
#[test]
fn test_rolling_upgrade_snapshot_version_negotiation() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(25))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Track effective snapshot versions at different stages
    let version_before_any_report = Arc::new(AtomicU32::new(0));
    let version_after_partial_upgrade = Arc::new(AtomicU32::new(0));
    let version_after_full_upgrade = Arc::new(AtomicU32::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let version_before = version_before_any_report.clone();
        let version_partial = version_after_partial_upgrade.clone();
        let version_full = version_after_full_upgrade.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let version_before = version_before.clone();
            let version_partial = version_partial.clone();
            let version_full = version_full.clone();
            let temp_path = temp_path.clone();
            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // Node 1 initializes the cluster and runs the upgrade simulation
                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    let raft = node.raft().clone();
                    let queue_state = node.queue_state();

                    tokio::spawn(async move {
                        // Wait for leader election
                        tokio::time::sleep(Duration::from_secs(3)).await;

                        // Phase 1: Before any node reports capabilities
                        // Effective version should be 1 (unknown nodes assumed to be v1)
                        {
                            let queue = queue_state.read();
                            let members: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
                            let eff_version = queue.effective_snapshot_version(&members);
                            version_before.store(eff_version, Ordering::SeqCst);
                        }

                        // Phase 2: Simulate partial upgrade - nodes 1 and 2 report v2
                        // Node 3 hasn't reported yet, so effective version stays at 1
                        let cmd1 = Command::ReportCapabilities {
                            node_id: 1,
                            max_snapshot_version: 2,
                        };
                        raft.client_write(cmd1).await.ok();

                        let cmd2 = Command::ReportCapabilities {
                            node_id: 2,
                            max_snapshot_version: 2,
                        };
                        raft.client_write(cmd2).await.ok();

                        tokio::time::sleep(Duration::from_millis(500)).await;

                        {
                            let queue = queue_state.read();
                            let members: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
                            let eff_version = queue.effective_snapshot_version(&members);
                            version_partial.store(eff_version, Ordering::SeqCst);
                        }

                        // Phase 3: Complete the upgrade - node 3 reports v2
                        // Now all nodes support v2, effective version should be 2
                        let cmd3 = Command::ReportCapabilities {
                            node_id: 3,
                            max_snapshot_version: 2,
                        };
                        raft.client_write(cmd3).await.ok();

                        tokio::time::sleep(Duration::from_millis(500)).await;

                        {
                            let queue = queue_state.read();
                            let members: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
                            let eff_version = queue.effective_snapshot_version(&members);
                            version_full.store(eff_version, Ordering::SeqCst);
                        }

                        loop {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                    });

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                } else {
                    // Other nodes just keep running
                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }
            }
        });
    }

    let v_before = version_before_any_report.clone();
    let v_partial = version_after_partial_upgrade.clone();
    let v_full = version_after_full_upgrade.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(15)).await;

        let before = v_before.load(Ordering::SeqCst);
        let partial = v_partial.load(Ordering::SeqCst);
        let full = v_full.load(Ordering::SeqCst);

        // Verify upgrade progression:
        // - Before any reports: version 1 (unknown nodes = v1)
        // - After partial upgrade (2/3 nodes): still version 1 (node 3 unknown)
        // - After full upgrade (3/3 nodes): version 2 (or SNAPSHOT_VERSION if lower)
        let expected_full = std::cmp::min(2, SNAPSHOT_VERSION);

        if before == 1 && partial == 1 && full == expected_full {
            Ok(())
        } else {
            Err(format!(
                "Unexpected version progression. Before={} (expected 1), Partial={} (expected 1), Full={} (expected {})",
                before, partial, full, expected_full
            ).into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}

/// Test that nodes reporting mixed versions use the minimum.
///
/// Simulates a scenario where one node is running an older version that only
/// supports snapshot v1, while others support v2. The cluster should use v1
/// to ensure the older node can read snapshots.
#[test]
fn test_mixed_version_cluster_uses_minimum() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(20))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let effective_version = Arc::new(AtomicU32::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let eff_version = effective_version.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let eff_version = eff_version.clone();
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

                    let raft = node.raft().clone();
                    let queue_state = node.queue_state();

                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(3)).await;

                        // Node 1 and 2 support v2 (upgraded nodes)
                        let cmd1 = Command::ReportCapabilities {
                            node_id: 1,
                            max_snapshot_version: 2,
                        };
                        raft.client_write(cmd1).await.ok();

                        let cmd2 = Command::ReportCapabilities {
                            node_id: 2,
                            max_snapshot_version: 2,
                        };
                        raft.client_write(cmd2).await.ok();

                        // Node 3 only supports v1 (old node that can't be upgraded yet)
                        let cmd3 = Command::ReportCapabilities {
                            node_id: 3,
                            max_snapshot_version: 1,
                        };
                        raft.client_write(cmd3).await.ok();

                        tokio::time::sleep(Duration::from_millis(500)).await;

                        {
                            let queue = queue_state.read();
                            let members: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
                            let version = queue.effective_snapshot_version(&members);
                            eff_version.store(version, Ordering::SeqCst);
                        }

                        loop {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                    });

                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                } else {
                    // Other nodes just keep running
                    loop {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                }
            }
        });
    }

    let version_verify = effective_version.clone();

    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(10)).await;

        let version = version_verify.load(Ordering::SeqCst);

        // Should be v1 because node 3 only supports v1
        if version == 1 {
            Ok(())
        } else {
            Err(format!(
                "Expected effective version 1 (due to node 3), got {}",
                version
            )
            .into())
        }
    });

    let _temp_dir = temp_dir;
    sim.run()
}
