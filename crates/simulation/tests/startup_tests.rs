//! Cluster bootstrap startup tests.
//!
//! These tests exercise the production startup flow where all nodes start fresh
//! and must form a cluster. The key scenario is: what happens when a node can't
//! receive membership via RAFT replication during startup (e.g., network delays)?
//!
//! Production bug: Non-ordinal-0 nodes exited with a hard error when they
//! couldn't join the cluster within 30s. This killed their RAFT server, causing
//! the leader to get "connection refused" errors — bricking the entire cluster.
//!
//! Fix: All nodes fall through to initialize_cluster() on join failure, which
//! has built-in split-brain protection (probes peers before initializing).

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::startup::wait_for_membership_or_initialize;
use resilient_relay_core::raft::storage::RocksRaftStorage;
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

/// Test fresh cluster bootstrap when non-ordinal-0 nodes can't receive
/// membership via replication during startup.
///
/// This reproduces the exact production failure:
/// 1. All 3 nodes start fresh (ephemeral storage, no persisted state)
/// 2. Network partition prevents replication during startup window
/// 3. Node 1 (ordinal 0) initializes the cluster
/// 4. Nodes 2, 3 call wait_for_membership_or_initialize() — membership never
///    arrives because of the partition
/// 5. BUG: The function returns a hard error → nodes shut down → cluster bricked
/// 6. FIX: The function falls through to initialize_cluster() → cluster forms
///
/// The partition simulates real-world network delays during fresh cluster boot
/// where non-ordinal-0 nodes can't reach the leader in time.
#[test]
fn test_startup_join_failure_must_not_kill_node() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    // Track whether non-ordinal-0 nodes survived startup
    let node2_alive = Arc::new(AtomicBool::new(false));
    let node3_alive = Arc::new(AtomicBool::new(false));
    // Track write success
    let writes_succeeded = Arc::new(AtomicU64::new(0));
    // Track leader pending count for verification
    let leader_pending = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let node2_alive = node2_alive.clone();
        let node3_alive = node3_alive.clone();
        let writes_succeeded = writes_succeeded.clone();
        let leader_pending = leader_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let node2_alive = node2_alive.clone();
            let node3_alive = node3_alive.clone();
            let writes_succeeded = writes_succeeded.clone();
            let leader_pending = leader_pending.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server FIRST (this is correct in both broken and fixed code)
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                // === STARTUP LOGIC (mirrors production main.rs) ===
                if node_id == 1 {
                    // Ordinal 0: initialize the cluster.
                    // In production, this probes peers first. In turmoil, probes
                    // fail (no gRPC) so it always calls raft.initialize().
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    node.initialize_cluster().await.ok();
                } else {
                    // Non-ordinal-0 nodes: wait for membership via replication.
                    // With the partition active, replication can't reach us.
                    //
                    // The broken code returns an error here (killing the node).
                    // The fixed code falls through to initialize_cluster().
                    let result = wait_for_membership_or_initialize(
                        &node,
                        Duration::from_secs(5), // Short timeout for test
                    )
                    .await;

                    if result.is_err() {
                        // Startup failed — in production this kills the process,
                        // which tears down the RAFT server. Simulate by shutting
                        // down the raft instance.
                        node.shutdown().await.ok();
                        // Node is now dead. Exit the async block.
                        return Ok(());
                    }

                    // Mark node as alive (survived startup)
                    match node_id {
                        2 => node2_alive.store(true, Ordering::SeqCst),
                        3 => node3_alive.store(true, Ordering::SeqCst),
                        _ => {}
                    }
                }

                // === POST-STARTUP: wait for cluster to form, then write ===

                // Wait for partition to heal and leader to be elected
                tokio::time::sleep(Duration::from_secs(15)).await;

                let queue_state = node.queue_state();

                // If we're the leader, write messages
                if node.is_leader() {
                    for i in 0..5 {
                        let msg = make_test_message(
                            format!("startup-test-{}", i).as_bytes(),
                            &format!("node{}", node_id),
                        );
                        match node.enqueue(msg).await {
                            Ok(resp) if resp.is_ok() => {
                                writes_succeeded.fetch_add(1, Ordering::SeqCst);
                            }
                            _ => {}
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }

                    // Wait for replication
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    leader_pending.store(
                        queue_state.read().pending_count() as u64,
                        Ordering::SeqCst,
                    );
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    // Verification and partition control
    let node2_alive_check = node2_alive.clone();
    let node3_alive_check = node3_alive.clone();
    let writes_check = writes_succeeded.clone();
    let pending_check = leader_pending.clone();

    sim.client("test", async move {
        // Immediately partition node1 from nodes 2, 3.
        // This simulates network delays during fresh cluster bootstrap.
        turmoil::partition("node1", "node2");
        turmoil::partition("node1", "node3");

        // Wait for join timeout to expire (5s) plus buffer
        tokio::time::sleep(Duration::from_secs(8)).await;

        // Repair the partition — in production, network eventually recovers
        turmoil::repair("node1", "node2");
        turmoil::repair("node1", "node3");

        // Wait for cluster to form and writes to complete
        tokio::time::sleep(Duration::from_secs(30)).await;

        // === VERIFICATION ===
        let n2_alive = node2_alive_check.load(Ordering::SeqCst);
        let n3_alive = node3_alive_check.load(Ordering::SeqCst);
        let writes = writes_check.load(Ordering::SeqCst);
        let pending = pending_check.load(Ordering::SeqCst);

        // Non-ordinal-0 nodes must survive startup
        if !n2_alive || !n3_alive {
            return Err(format!(
                "Non-ordinal-0 nodes died during startup (node2={}, node3={}). \
                 This is the production bug: wait_for_membership_or_initialize() \
                 returned a hard error instead of falling through to \
                 initialize_cluster(). In production this kills the RAFT server, \
                 causing 'connection refused' errors from the leader.",
                if n2_alive { "alive" } else { "DEAD" },
                if n3_alive { "alive" } else { "DEAD" },
            )
            .into());
        }

        // Writes must succeed (cluster formed properly)
        if writes == 0 {
            return Err(
                "No writes succeeded — cluster failed to form even though all nodes survived"
                    .into(),
            );
        }

        // Leader should have pending messages
        if pending == 0 {
            return Err("Leader has 0 pending messages — writes not committed".into());
        }

        Ok(())
    });

    let _temp_dir = temp_dir;
    sim.run()
}
