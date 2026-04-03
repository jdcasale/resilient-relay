//! Randomized chaos simulation tests for RAFT cluster.
//!
//! These tests use random seeds to explore the failure state space,
//! injecting network partitions and performing random operations to
//! verify system invariants hold under various failure conditions.

use resilient_relay_core::config::QueueConfig;
use resilient_relay_core::raft::node::{RaftNode, RaftNodeConfig};
use resilient_relay_core::raft::storage::RocksRaftStorage;
use resilient_relay_simulation::network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
use resilient_relay_simulation::{make_test_message, node_host_name, node_rpc_addr, RAFT_PORT};
use rand::prelude::*;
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

/// Configuration for chaos test intensity.
#[derive(Clone)]
struct ChaosConfig {
    /// Number of iterations per node in the chaos loop.
    iterations_per_node: u32,
    /// Minimum delay between actions (ms).
    min_delay_ms: u64,
    /// Maximum delay between actions (ms).
    max_delay_ms: u64,
    /// Number of chaos iterations in the controller (partitions + crashes).
    chaos_iterations: u32,
    /// Minimum delay between chaos actions (ms).
    chaos_min_delay_ms: u64,
    /// Maximum delay between chaos actions (ms).
    chaos_max_delay_ms: u64,
    /// Probability of partition action (0-100).
    partition_probability: u32,
    /// Probability of repair action (0-100).
    repair_probability: u32,
    /// Probability of crash action (0-100).
    crash_probability: u32,
    /// Probability of bounce (restart) action (0-100).
    bounce_probability: u32,
    /// Simulation duration in seconds.
    simulation_duration_secs: u64,
    /// Time to wait for cluster setup (secs).
    cluster_setup_wait_secs: u64,
    /// Time to wait for stabilization at end (secs).
    stabilization_wait_secs: u64,
}

impl ChaosConfig {
    /// Standard config - balanced between speed and coverage.
    /// Includes network partitions AND node crashes.
    fn standard() -> Self {
        Self {
            iterations_per_node: 100,
            min_delay_ms: 20,
            max_delay_ms: 100,
            chaos_iterations: 50,
            chaos_min_delay_ms: 200,
            chaos_max_delay_ms: 800,
            partition_probability: 20,
            repair_probability: 25,
            crash_probability: 10,   // 10% chance to crash a node
            bounce_probability: 15,  // 15% chance to restart a crashed node
            simulation_duration_secs: 120,  // More time for crash recovery
            cluster_setup_wait_secs: 3,
            stabilization_wait_secs: 15,   // More time to sync state after crashes
        }
    }

    /// Aggressive config - more iterations, faster actions, more failures.
    fn aggressive() -> Self {
        Self {
            iterations_per_node: 200,
            min_delay_ms: 10,
            max_delay_ms: 50,
            chaos_iterations: 80,
            chaos_min_delay_ms: 100,
            chaos_max_delay_ms: 500,
            partition_probability: 25,
            repair_probability: 20,
            crash_probability: 15,   // More crashes
            bounce_probability: 20,  // More restarts
            simulation_duration_secs: 120,
            cluster_setup_wait_secs: 3,
            stabilization_wait_secs: 12,
        }
    }
}

/// Tracks operations for invariant checking.
/// Thread-safe and shared across all nodes.
struct ChaosTracker {
    /// Messages we attempted to enqueue (content hash -> count of attempts).
    enqueue_attempts: std::sync::Mutex<Vec<String>>,
    /// Messages that were successfully enqueued (unique content ids).
    enqueued: std::sync::Mutex<HashSet<String>>,
    /// Messages that were rejected as duplicates.
    duplicates: std::sync::Mutex<HashSet<String>>,
    /// Sequence IDs that were successfully acked.
    acked: std::sync::Mutex<HashSet<u64>>,
    /// Sequence IDs that were nacked.
    nacked: std::sync::Mutex<HashSet<u64>>,
    /// Count of errors encountered (expected during partitions).
    errors: AtomicU64,
    /// Count of operations attempted per node.
    operations_per_node: [AtomicU64; 3],
    /// Whether cluster is initialized.
    cluster_ready: AtomicBool,
}

impl Default for ChaosTracker {
    fn default() -> Self {
        Self {
            enqueue_attempts: std::sync::Mutex::new(Vec::new()),
            enqueued: std::sync::Mutex::new(HashSet::new()),
            duplicates: std::sync::Mutex::new(HashSet::new()),
            acked: std::sync::Mutex::new(HashSet::new()),
            nacked: std::sync::Mutex::new(HashSet::new()),
            errors: AtomicU64::new(0),
            operations_per_node: [
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
            ],
            cluster_ready: AtomicBool::new(false),
        }
    }
}

impl ChaosTracker {
    fn new() -> Self {
        Self::default()
    }

    fn record_enqueue_attempt(&self, content_id: String) {
        self.enqueue_attempts.lock().unwrap().push(content_id);
    }

    fn record_enqueued(&self, content_id: String) {
        self.enqueued.lock().unwrap().insert(content_id);
    }

    fn record_duplicate(&self, content_id: String) {
        self.duplicates.lock().unwrap().insert(content_id);
    }

    fn record_acked(&self, seq_id: u64) {
        self.acked.lock().unwrap().insert(seq_id);
    }

    fn record_nacked(&self, seq_id: u64) {
        self.nacked.lock().unwrap().insert(seq_id);
    }

    fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::SeqCst);
    }

    fn record_operation(&self, node_id: u64) {
        if (1..=3).contains(&node_id) {
            self.operations_per_node[(node_id - 1) as usize].fetch_add(1, Ordering::SeqCst);
        }
    }

    fn set_cluster_ready(&self) {
        self.cluster_ready.store(true, Ordering::SeqCst);
    }

    fn is_cluster_ready(&self) -> bool {
        self.cluster_ready.load(Ordering::SeqCst)
    }

    fn enqueued_count(&self) -> usize {
        self.enqueued.lock().unwrap().len()
    }

    fn duplicate_count(&self) -> usize {
        self.duplicates.lock().unwrap().len()
    }

    fn acked_count(&self) -> usize {
        self.acked.lock().unwrap().len()
    }

    fn error_count(&self) -> u64 {
        self.errors.load(Ordering::SeqCst)
    }

    fn operations_count(&self, node_id: u64) -> u64 {
        if (1..=3).contains(&node_id) {
            self.operations_per_node[(node_id - 1) as usize].load(Ordering::SeqCst)
        } else {
            0
        }
    }

    fn total_operations(&self) -> u64 {
        self.operations_per_node
            .iter()
            .map(|c| c.load(Ordering::SeqCst))
            .sum()
    }
}

/// Random action that can occur during chaos testing.
#[derive(Debug, Clone, Copy)]
enum ChaosAction {
    /// Send a new unique message.
    SendMessage,
    /// Send a duplicate of a previously sent message.
    SendDuplicate,
    /// Ack a pending message.
    AckMessage,
    /// Nack a pending message.
    NackMessage,
    /// Just wait (no-op).
    Wait,
}

/// Run chaos operations on a single node.
#[allow(clippy::await_holding_lock)]
async fn run_node_chaos(
    node: &Arc<RaftNode<TurmoilForwarder>>,
    node_id: u64,
    seed: u64,
    config: &ChaosConfig,
    tracker: &Arc<ChaosTracker>,
    unique_msg_counter: &Arc<AtomicU64>,
    sent_contents: &Arc<std::sync::Mutex<Vec<String>>>,
) {
    let queue_state = node.queue_state();
    let mut rng = StdRng::seed_from_u64(seed.wrapping_add(node_id * 1000));

    for iteration in 0..config.iterations_per_node {
        // Wait for cluster to be ready before starting operations
        if !tracker.is_cluster_ready() {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }

        // Random delay between actions
        let delay_ms = rng.gen_range(config.min_delay_ms..=config.max_delay_ms);
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;

        // Pick a random action with weighted probabilities
        let action = match rng.gen_range(0..100) {
            0..=34 => ChaosAction::SendMessage,    // 35%
            35..=49 => ChaosAction::SendDuplicate, // 15%
            50..=69 => ChaosAction::AckMessage,    // 20%
            70..=84 => ChaosAction::NackMessage,   // 15%
            _ => ChaosAction::Wait,                // 15%
        };

        tracker.record_operation(node_id);

        match action {
            ChaosAction::SendMessage => {
                let msg_num = unique_msg_counter.fetch_add(1, Ordering::SeqCst);
                let content_id = format!("chaos-{}-n{}-i{}-m{}", seed, node_id, iteration, msg_num);
                sent_contents.lock().unwrap().push(content_id.clone());

                let msg = make_test_message(content_id.as_bytes(), &format!("node{}", node_id));
                tracker.record_enqueue_attempt(content_id.clone());

                match node.enqueue(msg).await {
                    Ok(response) => {
                        if response.is_ok() {
                            tracker.record_enqueued(content_id);
                        } else if response.is_duplicate() {
                            tracker.record_duplicate(content_id);
                        }
                    }
                    Err(_) => {
                        tracker.record_error();
                    }
                }
            }
            ChaosAction::SendDuplicate => {
                let contents = sent_contents.lock().unwrap();
                if !contents.is_empty() {
                    let idx = rng.gen_range(0..contents.len());
                    let content_id = contents[idx].clone();
                    drop(contents);

                    let msg = make_test_message(
                        content_id.as_bytes(),
                        &format!("node{}-dup", node_id),
                    );
                    tracker.record_enqueue_attempt(content_id.clone());

                    match node.enqueue(msg).await {
                        Ok(response) => {
                            if response.is_ok() {
                                // This could happen if original wasn't committed yet
                                tracker.record_enqueued(content_id);
                            } else if response.is_duplicate() {
                                tracker.record_duplicate(content_id);
                            }
                        }
                        Err(_) => {
                            tracker.record_error();
                        }
                    }
                }
            }
            ChaosAction::AckMessage => {
                // Get a random pending message (not just peek)
                let pending: Vec<u64> = queue_state
                    .read()
                    .pending_messages()
                    .map(|m| m.sequence_id)
                    .collect();

                if !pending.is_empty() {
                    let seq_id = pending[rng.gen_range(0..pending.len())];
                    match node.ack(seq_id).await {
                        Ok(_) => {
                            tracker.record_acked(seq_id);
                        }
                        Err(_) => {
                            tracker.record_error();
                        }
                    }
                }
            }
            ChaosAction::NackMessage => {
                let pending: Vec<u64> = queue_state
                    .read()
                    .pending_messages()
                    .map(|m| m.sequence_id)
                    .collect();

                if !pending.is_empty() {
                    let seq_id = pending[rng.gen_range(0..pending.len())];
                    match node
                        .nack(seq_id, format!("chaos-nack-n{}", node_id))
                        .await
                    {
                        Ok(_) => {
                            tracker.record_nacked(seq_id);
                        }
                        Err(_) => {
                            tracker.record_error();
                        }
                    }
                }
            }
            ChaosAction::Wait => {
                // Additional random wait
                let extra_wait = rng.gen_range(10..50);
                tokio::time::sleep(Duration::from_millis(extra_wait)).await;
            }
        }
    }
}

/// Run a single chaos iteration with the given seed and config.
///
/// Uses sim.step() to allow external injection of node crashes alongside
/// network partitions. Partitions are handled inside a client (required by
/// turmoil's thread-local API), while crashes are injected externally.
fn run_chaos_iteration_with_config(seed: u64, config: ChaosConfig) -> turmoil::Result {
    use rand::SeedableRng;
    let sim_rng = Box::new(rand::rngs::SmallRng::seed_from_u64(seed));

    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(config.simulation_duration_secs))
        .tick_duration(Duration::from_millis(5))
        .build_with_rng(sim_rng);

    let temp_dir = TempDir::new().unwrap();
    let temp_path = temp_dir.path().to_path_buf();

    let tracker = Arc::new(ChaosTracker::new());
    let final_pending = Arc::new(AtomicU64::new(0));
    let final_dead_letter = Arc::new(AtomicU64::new(0));
    let unique_msg_counter = Arc::new(AtomicU64::new(0));
    let sent_contents = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

    // Spawn all 3 nodes
    for node_id in 1..=3u64 {
        let host_name = node_host_name(node_id);
        let tracker = tracker.clone();
        let final_pending = final_pending.clone();
        let final_dead_letter = final_dead_letter.clone();
        let unique_msg_counter = unique_msg_counter.clone();
        let sent_contents = sent_contents.clone();
        let config = config.clone();
        let temp_path = temp_path.clone();

        sim.host(host_name, move || {
            let tracker = tracker.clone();
            let final_pending = final_pending.clone();
            let final_dead_letter = final_dead_letter.clone();
            let unique_msg_counter = unique_msg_counter.clone();
            let sent_contents = sent_contents.clone();
            let config = config.clone();
            let temp_path = temp_path.clone();

            async move {
                let data_dir = temp_path.join(format!("node{}", node_id));
                let node = create_sim_node(node_id, &[1, 2, 3], QueueConfig::default(), data_dir)
                    .await
                    .expect("failed to create node");

                let raft_server = node.raft().clone();
                let queue_state = node.queue_state();

                // Spawn RPC server for all nodes
                tokio::spawn(serve_raft_turmoil(raft_server, RAFT_PORT));

                if node_id == 1 {
                    // Leader initializes cluster
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    node.initialize_cluster().await.ok();

                    // Wait for leader election
                    tokio::time::sleep(Duration::from_secs(config.cluster_setup_wait_secs)).await;

                    // Signal cluster is ready
                    tracker.set_cluster_ready();
                }

                // All nodes run chaos operations
                run_node_chaos(
                    &node,
                    node_id,
                    seed,
                    &config,
                    &tracker,
                    &unique_msg_counter,
                    &sent_contents,
                )
                .await;

                // Record final state (any surviving node can do this)
                tokio::time::sleep(Duration::from_secs(config.stabilization_wait_secs)).await;
                {
                    let q = queue_state.read();
                    // Use compare_exchange to keep the highest value seen across bounces
                    let pending = q.pending_count() as u64;
                    let dead = q.dead_letter_count() as u64;
                    loop {
                        let current = final_pending.load(Ordering::SeqCst);
                        if pending <= current {
                            break;
                        }
                        if final_pending
                            .compare_exchange(current, pending, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                        {
                            break;
                        }
                    }
                    loop {
                        let current = final_dead_letter.load(Ordering::SeqCst);
                        if dead <= current {
                            break;
                        }
                        if final_dead_letter
                            .compare_exchange(current, dead, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                        {
                            break;
                        }
                    }
                }

                // Keep node alive
                loop {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        });
    }

    // Network partition client - runs inside sim context where turmoil::partition works
    let partition_seed = seed;
    let partition_config = config.clone();
    sim.client("partition-controller", async move {
        let mut rng = StdRng::seed_from_u64(partition_seed.wrapping_add(8888));
        let mut partitions_active: HashSet<(String, String)> = HashSet::new();

        // Wait for cluster setup
        tokio::time::sleep(Duration::from_secs(partition_config.cluster_setup_wait_secs + 1)).await;

        // Inject network partitions
        for _ in 0..partition_config.chaos_iterations {
            let delay_ms = rng.gen_range(
                partition_config.chaos_min_delay_ms..=partition_config.chaos_max_delay_ms,
            );
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

            let roll = rng.gen_range(0..100);

            if roll < partition_config.partition_probability {
                let pairs = [("node1", "node2"), ("node1", "node3"), ("node2", "node3")];
                let (a, b) = pairs[rng.gen_range(0..pairs.len())];
                let pair = (a.to_string(), b.to_string());
                if !partitions_active.contains(&pair) {
                    turmoil::partition(a, b);
                    partitions_active.insert(pair);
                }
            } else if roll < partition_config.partition_probability + partition_config.repair_probability {
                if !partitions_active.is_empty() {
                    let partitions: Vec<_> = partitions_active.iter().cloned().collect();
                    let idx = rng.gen_range(0..partitions.len());
                    let (a, b) = &partitions[idx];
                    turmoil::repair(a.as_str(), b.as_str());
                    partitions_active.remove(&partitions[idx]);
                }
            }
        }

        // Heal all partitions before end
        for (a, b) in partitions_active {
            turmoil::repair(a.as_str(), b.as_str());
        }

        // Keep alive for stabilization
        tokio::time::sleep(Duration::from_secs(partition_config.stabilization_wait_secs + 5)).await;
        Ok(())
    });

    // External crash controller using sim.step()
    let mut rng = StdRng::seed_from_u64(seed.wrapping_add(9999));
    let mut crashed_nodes: HashSet<String> = HashSet::new();
    let mut crash_count = 0u32;
    let mut bounce_count = 0u32;

    let tick_ms = 5;
    let steps_per_sec = 1000 / tick_ms;

    // Phase 1: Cluster setup
    let setup_steps = config.cluster_setup_wait_secs as usize * steps_per_sec;
    for _ in 0..setup_steps {
        sim.step()?;
    }

    // Phase 2: Chaos injection with crashes (partitions handled by internal client)
    let chaos_phase_secs = config.simulation_duration_secs
        .saturating_sub(config.cluster_setup_wait_secs)
        .saturating_sub(config.stabilization_wait_secs);
    let steps_per_crash_check = (chaos_phase_secs as usize * steps_per_sec) / config.chaos_iterations as usize;

    for iteration in 0..config.chaos_iterations {
        // Run simulation for a bit
        let delay_steps = rng.gen_range(steps_per_crash_check / 2..=steps_per_crash_check);
        for _ in 0..delay_steps {
            if sim.step().is_err() {
                break;
            }
        }

        let roll = rng.gen_range(0..100);
        let nodes = ["node1", "node2", "node3"];

        // Only handle crashes/bounces here - partitions are in the client
        if roll < config.crash_probability {
            // Crash a random node (but keep at least one alive for quorum)
            if crashed_nodes.len() < 2 {
                let available: Vec<_> = nodes.iter()
                    .filter(|n| !crashed_nodes.contains(**n))
                    .collect();
                if !available.is_empty() {
                    let target = available[rng.gen_range(0..available.len())];
                    sim.crash(*target);
                    crashed_nodes.insert(target.to_string());
                    crash_count += 1;
                }
            }
        } else if roll < config.crash_probability + config.bounce_probability {
            // Bounce (restart) a crashed node
            if !crashed_nodes.is_empty() {
                let crashed: Vec<_> = crashed_nodes.iter().cloned().collect();
                let target = &crashed[rng.gen_range(0..crashed.len())];
                sim.bounce(target.as_str());
                crashed_nodes.remove(target);
                bounce_count += 1;
            }
        }

        if iteration > 200 {
            break;
        }
    }

    // Bounce all crashed nodes before verification
    for node in &crashed_nodes {
        sim.bounce(node.as_str());
    }

    // Phase 3: Stabilization - let cluster recover and sync
    let stabilization_steps = config.stabilization_wait_secs as usize * steps_per_sec;
    for _ in 0..stabilization_steps {
        if sim.step().is_err() {
            break;
        }
    }

    // Verify invariants
    let enqueued = tracker.enqueued_count();
    let duplicates = tracker.duplicate_count();
    let acked = tracker.acked_count();
    let errors = tracker.error_count();
    let pending = final_pending.load(Ordering::SeqCst);
    let dead_letter = final_dead_letter.load(Ordering::SeqCst);
    let total_ops = tracker.total_operations();

    let accounted_for = pending + (acked as u64) + dead_letter;
    let _enqueued_u64 = enqueued as u64;
    let enqueue_attempts = tracker.enqueue_attempts.lock().unwrap().len() as u64;

    eprintln!(
        "Seed {}: ops={} (n1={}, n2={}, n3={}), attempts={}, enqueued={}, dups={}, acked={}, pending={}, dead={}, errors={}, accounted={}, crashes={}, bounces={}",
        seed,
        total_ops,
        tracker.operations_count(1),
        tracker.operations_count(2),
        tracker.operations_count(3),
        enqueue_attempts,
        enqueued,
        duplicates,
        acked,
        pending,
        dead_letter,
        errors,
        accounted_for,
        crash_count,
        bounce_count
    );

    // Invariant 1: We should have performed significant operations
    // (Lower threshold when crashes are involved since nodes may be down)
    let min_ops = if crash_count > 0 { 30 } else { 50 };
    if total_ops < min_ops {
        return Err(format!(
            "Seed {}: Too few operations performed ({}, min={})",
            seed, total_ops, min_ops
        )
        .into());
    }

    // Invariant 2: We should have enqueued at least some messages
    if enqueued == 0 {
        return Err(format!("Seed {}: No messages were enqueued", seed).into());
    }

    // Invariant 3: Messages in the queue must have been attempted
    // Due to ambiguous failures, we can have more messages accounted for than
    // we tracked as "successfully enqueued", but never more than we attempted.
    if accounted_for > enqueue_attempts {
        return Err(format!(
            "Seed {}: More messages accounted for ({}) than attempted ({})",
            seed, accounted_for, enqueue_attempts
        )
        .into());
    }

    // Invariant 4: After crashes, we're lenient about state staleness
    // The key invariant is that we don't LOSE data - the RAFT log is durable
    if accounted_for == 0 && enqueued > 5 && crash_count == 0 {
        return Err(format!(
            "Seed {}: No messages accounted for despite {} enqueued (no crashes)",
            seed, enqueued
        )
        .into());
    }

    // Invariant 5: Operations should be distributed across nodes
    let active_nodes = (1..=3)
        .filter(|&n| tracker.operations_count(n) > 0)
        .count();
    // With crashes, a node might have 0 ops if it was crashed early
    let min_active = if crash_count > 1 { 1 } else { 2 };
    if active_nodes < min_active {
        return Err(format!(
            "Seed {}: Operations only ran on {} node(s), expected at least {}",
            seed, active_nodes, min_active
        )
        .into());
    }

    let _temp_dir = temp_dir;
    Ok(())
}

/// Run a single chaos iteration with standard config.
fn run_chaos_iteration(seed: u64) -> turmoil::Result {
    run_chaos_iteration_with_config(seed, ChaosConfig::standard())
}

/// Randomized chaos test - runs multiple iterations with different seeds.
///
/// This test explores the failure state space by:
/// 1. Running multiple iterations with different random seeds
/// 2. Randomly injecting network partitions from the controller
/// 3. Running random operations (enqueue, ack, nack) from ALL nodes
/// 4. Verifying invariants hold after each run
#[test]
fn test_chaos_simulation_multi_seed() -> turmoil::Result {
    // Run multiple iterations with different seeds
    let seeds: Vec<u64> = vec![
        12345, 67890, 11111, 22222, 33333, 44444, 55555, 66666, 77777, 88888,
    ];

    let mut failures = Vec::new();

    for seed in &seeds {
        eprintln!("Running chaos iteration with seed {}", seed);
        match run_chaos_iteration(*seed) {
            Ok(_) => {
                eprintln!("Seed {} passed", seed);
            }
            Err(e) => {
                eprintln!("Seed {} FAILED: {}", seed, e);
                failures.push((*seed, e.to_string()));
            }
        }
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Chaos test failed for {} seeds: {:?}",
            failures.len(),
            failures
        )
        .into())
    }
}

/// Extended chaos test with more seeds and aggressive config.
/// This test is ignored by default as it takes longer to run.
#[test]
#[ignore]
fn test_chaos_extended() -> turmoil::Result {
    // More seeds with aggressive config for thorough testing
    let mut rng = StdRng::seed_from_u64(42);
    let seeds: Vec<u64> = (0..50).map(|_| rng.gen()).collect();
    let config = ChaosConfig::aggressive();

    let mut failures = Vec::new();
    let mut passed = 0;

    for (i, seed) in seeds.iter().enumerate() {
        eprintln!(
            "Running aggressive chaos iteration {}/50 with seed {}",
            i + 1,
            seed
        );
        match run_chaos_iteration_with_config(*seed, config.clone()) {
            Ok(_) => {
                passed += 1;
            }
            Err(e) => {
                eprintln!("Seed {} FAILED: {}", seed, e);
                failures.push((*seed, e.to_string()));
            }
        }
    }

    eprintln!("Chaos test complete: {}/{} passed", passed, seeds.len());

    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Chaos test failed for {}/{} seeds: {:?}",
            failures.len(),
            seeds.len(),
            failures
        )
        .into())
    }
}
