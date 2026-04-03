//! Node restart simulation tests for RAFT cluster.
//!
//! These tests verify that nodes correctly recover after crashing and restarting,
//! catching up with messages committed while they were down. This was the root
//! cause of a production bug where restarting any pod would brick the cluster.

use resilient_relay_core::config::QueueConfig;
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

/// Test that a crashed follower catches up after restart.
///
/// This reproduces the production bug where restarting a pod would brick
/// the RAFT cluster. The fix was to start the RAFT RPC server before the
/// join loop, so the leader can replicate to the restarted node.
///
/// The test verifies:
/// 1. Messages committed before crash are preserved
/// 2. Messages committed during downtime reach the restarted node
/// 3. Messages committed after restart also replicate
/// 4. The restarted node's state matches the leader's state
#[test]
fn test_follower_crash_and_restart_catches_up() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_enqueued = Arc::new(AtomicU64::new(0));
    let node2_final_pending = Arc::new(AtomicU64::new(0));
    let leader_final_pending = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let total_enqueued = total_enqueued.clone();
        let node2_final_pending = node2_final_pending.clone();
        let leader_final_pending = leader_final_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let total_enqueued = total_enqueued.clone();
            let node2_final_pending = node2_final_pending.clone();
            let leader_final_pending = leader_final_pending.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                // Start RAFT RPC server immediately (this is critical - the fix
                // was moving this before any join/initialization logic)
                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                let queue_state = node.queue_state();

                if node_id == 1 {
                    // Leader: initialize cluster and write messages in phases
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Wait for leader election
                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Phase 1: Write messages before crash (t≈3.2s - t≈4.2s)
                    for i in 0..5 {
                        let msg =
                            make_test_message(format!("before-crash-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                total_enqueued.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }

                    // Wait for crash to happen (t≈5s) then write during downtime
                    tokio::time::sleep(Duration::from_secs(2)).await;

                    // Phase 2: Write messages while node2 is down (t≈7s - t≈8s)
                    // With 3 nodes and node2 down, quorum is still met (nodes 1+3)
                    for i in 0..5 {
                        let msg = make_test_message(
                            format!("during-down-{}", i).as_bytes(),
                            "node1",
                        );
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                total_enqueued.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }

                    // Wait for bounce to happen (t≈12s) then write more
                    tokio::time::sleep(Duration::from_secs(5)).await;

                    // Phase 3: Write messages after node2 restarts (t≈14s - t≈15s)
                    for i in 0..5 {
                        let msg = make_test_message(
                            format!("after-restart-{}", i).as_bytes(),
                            "node1",
                        );
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                total_enqueued.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }

                    // Wait for replication to settle, then record leader state
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    leader_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                if node_id == 2 {
                    // Follower that gets crashed and bounced.
                    // On first run: this just waits (gets crashed at t≈5s).
                    // On second run (after bounce at t≈12s): waits for catch-up,
                    // then records pending count.
                    tokio::time::sleep(Duration::from_secs(25)).await;
                    node2_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    // Run simulation in phases using step()
    let tick_ms = 10;
    let steps_per_sec = 1000 / tick_ms;

    // Phase 1: Let cluster form and write initial messages (0s - 5s)
    for _ in 0..(5 * steps_per_sec) {
        sim.step()?;
    }

    // Crash node2 (simulates pod kill)
    sim.crash("node2");

    // Phase 2: Write messages while node2 is down (5s - 12s)
    for _ in 0..(7 * steps_per_sec) {
        sim.step()?;
    }

    // Bounce node2 (simulates pod restart - re-runs the host closure)
    // The node will re-open its RocksDB and recover persisted RAFT state
    sim.bounce("node2");

    // Phase 3: Write more messages, wait for catch-up (12s - 45s)
    for _ in 0..(33 * steps_per_sec) {
        sim.step()?;
    }

    // Verify results
    let enqueued = total_enqueued.load(Ordering::SeqCst);
    let node2_pending = node2_final_pending.load(Ordering::SeqCst);
    let leader_pending = leader_final_pending.load(Ordering::SeqCst);

    if enqueued < 10 {
        return Err(format!(
            "Expected at least 10 messages enqueued, got {}",
            enqueued
        )
        .into());
    }

    if leader_pending == 0 {
        return Err("Leader has 0 pending messages - writes may have failed".into());
    }

    if node2_pending == 0 {
        return Err(
            "Node 2 has 0 pending messages after restart - failed to catch up via replication"
                .into(),
        );
    }

    if node2_pending != leader_pending {
        return Err(format!(
            "Node 2 pending ({}) != leader pending ({}) - incomplete replication after restart",
            node2_pending, leader_pending
        )
        .into());
    }

    Ok(())
}

/// Test that the leader can be crashed and bounced while followers continue.
///
/// When the leader crashes:
/// 1. A new leader is elected from the remaining nodes
/// 2. Writes continue on the new leader
/// 3. When the old leader bounces, it catches up as a follower
#[test]
fn test_leader_crash_and_restart() -> turmoil::Result {
    use std::sync::atomic::AtomicBool;

    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let phase1_enqueued = Arc::new(AtomicU64::new(0));
    let phase2_enqueued = Arc::new(AtomicU64::new(0));
    let node1_final_pending = Arc::new(AtomicU64::new(0));
    let node2_final_pending = Arc::new(AtomicU64::new(0));
    // Track whether node1's first run has completed initialization
    let node1_initialized = Arc::new(AtomicBool::new(false));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let phase1_enqueued = phase1_enqueued.clone();
        let phase2_enqueued = phase2_enqueued.clone();
        let node1_final_pending = node1_final_pending.clone();
        let node2_final_pending = node2_final_pending.clone();
        let node1_initialized = node1_initialized.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let phase1_enqueued = phase1_enqueued.clone();
            let phase2_enqueued = phase2_enqueued.clone();
            let node1_final_pending = node1_final_pending.clone();
            let node2_final_pending = node2_final_pending.clone();
            let node1_initialized = node1_initialized.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                let queue_state = node.queue_state();

                if node_id == 1 {
                    let is_first_run = !node1_initialized.swap(true, Ordering::SeqCst);

                    if is_first_run {
                        // First run: initialize cluster and write phase 1 messages
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        node.initialize_cluster().await.ok();

                        tokio::time::sleep(Duration::from_secs(3)).await;

                        // Write phase 1 messages (before crash)
                        for i in 0..5 {
                            let msg = make_test_message(
                                format!("leader-phase1-{}", i).as_bytes(),
                                "node1",
                            );
                            if let Ok(response) = node.enqueue(msg).await {
                                if response.is_ok() {
                                    phase1_enqueued.fetch_add(1, Ordering::SeqCst);
                                }
                            }
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    } else {
                        // Second run (after bounce): just wait for catch-up via replication.
                        // The RAFT server started above handles incoming AppendEntries.
                        // openraft will replay committed entries from the log store and
                        // receive new entries from the current leader.
                        tokio::time::sleep(Duration::from_secs(20)).await;
                    }

                    // Record final state
                    node1_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                if node_id == 2 {
                    // After node1 crashes, node2 or node3 becomes leader.
                    // Node 2 waits for new leader, then writes phase 2 messages.
                    tokio::time::sleep(Duration::from_secs(15)).await;

                    // Wait for a non-node1 leader
                    for _ in 0..200 {
                        if let Some(leader) = node.current_leader() {
                            if leader != 1 {
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }

                    tokio::time::sleep(Duration::from_millis(500)).await;

                    // Write phase 2 messages
                    for i in 0..5 {
                        let msg = make_test_message(
                            format!("new-leader-phase2-{}", i).as_bytes(),
                            "node2",
                        );
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                phase2_enqueued.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }

                    // Record node2's state after all writes + replication settle
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    node2_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                // Keep running
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let tick_ms = 10;
    let steps_per_sec = 1000 / tick_ms;

    // Phase 1: Cluster formation and initial writes (0s - 6s)
    for _ in 0..(6 * steps_per_sec) {
        sim.step()?;
    }

    // Crash node1 (the leader)
    sim.crash("node1");

    // Phase 2: New leader election and writes (6s - 20s)
    for _ in 0..(14 * steps_per_sec) {
        sim.step()?;
    }

    // Bounce node1 (old leader restarts as follower)
    sim.bounce("node1");

    // Phase 3: Catch-up and final verification (20s - 60s)
    for _ in 0..(40 * steps_per_sec) {
        sim.step()?;
    }

    // Verify results
    let p1 = phase1_enqueued.load(Ordering::SeqCst);
    let p2 = phase2_enqueued.load(Ordering::SeqCst);
    let node1_pending = node1_final_pending.load(Ordering::SeqCst);
    let node2_pending = node2_final_pending.load(Ordering::SeqCst);

    if p1 < 3 {
        return Err(format!("Phase 1: expected at least 3 messages, got {}", p1).into());
    }

    if p2 < 3 {
        return Err(format!(
            "Phase 2: expected at least 3 messages from new leader, got {}",
            p2
        )
        .into());
    }

    if node2_pending == 0 {
        return Err("Node 2 (new leader) has 0 pending messages".into());
    }

    if node1_pending == 0 {
        return Err(format!(
            "Node 1 has 0 pending after restart - failed to catch up as follower. \
             Phase 1 enqueued: {}, Phase 2 enqueued: {}, Node 2 pending: {}",
            p1, p2, node2_pending,
        )
        .into());
    }

    // Old leader should have caught up with all messages
    if node1_pending != node2_pending {
        return Err(format!(
            "Node 1 pending ({}) != Node 2 pending ({}) - old leader didn't fully catch up",
            node1_pending, node2_pending
        )
        .into());
    }

    Ok(())
}

/// Test multiple sequential restarts of the same node.
///
/// Verifies the cluster remains healthy even when a node is repeatedly
/// crashed and restarted. Each restart should recover state from RocksDB
/// and catch up via RAFT replication.
#[test]
fn test_repeated_follower_restarts() -> turmoil::Result {
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(Duration::from_millis(10))
        .build();

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let total_enqueued = Arc::new(AtomicU64::new(0));
    let node2_final_pending = Arc::new(AtomicU64::new(0));
    let leader_final_pending = Arc::new(AtomicU64::new(0));

    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let total_enqueued = total_enqueued.clone();
        let node2_final_pending = node2_final_pending.clone();
        let leader_final_pending = leader_final_pending.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let total_enqueued = total_enqueued.clone();
            let node2_final_pending = node2_final_pending.clone();
            let leader_final_pending = leader_final_pending.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft = node.raft().clone();
                tokio::spawn(serve_raft_turmoil(raft, RAFT_PORT));

                let queue_state = node.queue_state();

                if node_id == 1 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    tokio::time::sleep(Duration::from_secs(3)).await;

                    // Write messages continuously, 1 per second for 40 seconds
                    for i in 0..40 {
                        let msg = make_test_message(format!("msg-{}", i).as_bytes(), "node1");
                        if let Ok(response) = node.enqueue(msg).await {
                            if response.is_ok() {
                                total_enqueued.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }

                    // Record leader state
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    leader_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                if node_id == 2 {
                    // Each time we bounce, this runs again.
                    // Wait long enough for replication to finish, then record state.
                    // Only the LAST bounce's recording matters (it overwrites previous).
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    node2_final_pending
                        .store(queue_state.read().pending_count() as u64, Ordering::SeqCst);
                }

                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    let tick_ms = 10;
    let steps_per_sec = 1000 / tick_ms;

    // Cluster formation (0s - 5s)
    for _ in 0..(5 * steps_per_sec) {
        sim.step()?;
    }

    // Restart #1: crash at t=5s, bounce at t=10s
    sim.crash("node2");
    for _ in 0..(5 * steps_per_sec) {
        sim.step()?;
    }
    sim.bounce("node2");

    // Run for 10s (t=10s - t=20s)
    for _ in 0..(10 * steps_per_sec) {
        sim.step()?;
    }

    // Restart #2: crash at t=20s, bounce at t=25s
    sim.crash("node2");
    for _ in 0..(5 * steps_per_sec) {
        sim.step()?;
    }
    sim.bounce("node2");

    // Run for 10s (t=25s - t=35s)
    for _ in 0..(10 * steps_per_sec) {
        sim.step()?;
    }

    // Restart #3: crash at t=35s, bounce at t=40s
    sim.crash("node2");
    for _ in 0..(5 * steps_per_sec) {
        sim.step()?;
    }
    sim.bounce("node2");

    // Final catch-up period (t=40s - t=80s)
    for _ in 0..(40 * steps_per_sec) {
        sim.step()?;
    }

    // Verify
    let enqueued = total_enqueued.load(Ordering::SeqCst);
    let node2_pending = node2_final_pending.load(Ordering::SeqCst);
    let leader_pending = leader_final_pending.load(Ordering::SeqCst);

    if enqueued < 20 {
        return Err(format!(
            "Expected at least 20 messages enqueued across all phases, got {}",
            enqueued
        )
        .into());
    }

    if leader_pending == 0 {
        return Err("Leader has 0 pending".into());
    }

    if node2_pending == 0 {
        return Err(
            "Node 2 has 0 pending after 3 restarts - failed to recover".into(),
        );
    }

    if node2_pending != leader_pending {
        return Err(format!(
            "Node 2 pending ({}) != leader pending ({}) after repeated restarts",
            node2_pending, leader_pending
        )
        .into());
    }

    Ok(())
}
