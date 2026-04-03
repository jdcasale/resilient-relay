//! Batch tracking and verification with full pipelining.
//!
//! Orchestrates the verification process:
//! - Multiple batches in flight simultaneously (no waiting)
//! - Shared messages sent to all nodes (tests dedup)
//! - Node-unique messages sent to individual nodes (tests no false dedup)
//!
//! The verification sink never pauses sending - batches are tracked
//! asynchronously and results are collected at the end.

use crate::generator::{GeneratedMessage, Generator, MessageBatch};
use crate::sender::Sender;
use bytes::Bytes;
use resilient_relay_core::ContentHash;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

/// Configuration for the tracker.
#[derive(Debug, Clone)]
pub struct TrackerConfig {
    /// Timeout waiting for a batch to be fully verified.
    pub batch_timeout: Duration,
    /// How often to check batch completion.
    pub check_interval: Duration,
    /// Number of node-unique messages to send per node per batch.
    pub node_unique_per_batch: usize,
    /// Maximum batches in flight before back-pressure.
    pub max_batches_in_flight: usize,
}

impl Default for TrackerConfig {
    fn default() -> Self {
        Self {
            batch_timeout: Duration::from_secs(300), // 5 minutes per batch
            check_interval: Duration::from_millis(100),
            node_unique_per_batch: 100, // 100 unique messages per node per batch
            max_batches_in_flight: 20,  // Up to 20 batches in flight
        }
    }
}

/// State of a batch being verified.
#[derive(Debug)]
struct BatchState {
    #[allow(dead_code)]
    batch_id: u64,
    /// Content hashes we expect to receive exactly once (shared messages).
    /// These are sent to all nodes, so dedup should produce exactly one copy.
    shared_expected: HashMap<ContentHash, u64>,
    /// Content hashes that are unique per node (node_id -> set of hashes).
    /// Each of these should arrive exactly once (not deduped).
    node_unique_expected: HashMap<String, HashSet<ContentHash>>,
    /// All content hashes we have received (for dedup tracking).
    received: HashSet<ContentHash>,
    /// Duplicate receives (hash -> count).
    duplicates: HashMap<ContentHash, u64>,
    /// When the batch was sent.
    sent_at: Instant,
    /// When all expected messages were received (if complete).
    completed_at: Option<Instant>,
    /// Number of sources the batch was sent to.
    #[allow(dead_code)]
    sources_count: usize,
}

impl BatchState {
    fn new(batch: &MessageBatch, node_unique: HashMap<String, Vec<GeneratedMessage>>) -> Self {
        let mut shared_expected = HashMap::new();
        for msg in &batch.messages {
            shared_expected.insert(msg.content_hash.clone(), msg.global_sequence);
        }

        let mut node_unique_expected = HashMap::new();
        for (node_id, messages) in node_unique {
            let hashes: HashSet<ContentHash> = messages.iter().map(|m| m.content_hash.clone()).collect();
            node_unique_expected.insert(node_id, hashes);
        }

        Self {
            batch_id: batch.batch_id,
            shared_expected,
            node_unique_expected,
            received: HashSet::new(),
            duplicates: HashMap::new(),
            sent_at: Instant::now(),
            completed_at: None,
            sources_count: 0,
        }
    }

    fn record_received(&mut self, hash: &ContentHash) -> ReceiveResult {
        // Check if this is a known hash (shared or node-unique)
        let is_shared = self.shared_expected.contains_key(hash);
        let is_node_unique = self.node_unique_expected.values().any(|set| set.contains(hash));

        if !is_shared && !is_node_unique {
            return ReceiveResult::Unexpected;
        }

        if self.received.contains(hash) {
            *self.duplicates.entry(hash.clone()).or_insert(0) += 1;
            return ReceiveResult::Duplicate;
        }

        self.received.insert(hash.clone());

        // Check if batch is complete
        if self.is_complete() && self.completed_at.is_none() {
            self.completed_at = Some(Instant::now());
        }

        ReceiveResult::Ok
    }

    fn is_complete(&self) -> bool {
        // All shared messages received
        let shared_complete = self.shared_expected.keys().all(|h| self.received.contains(h));
        // All node-unique messages received
        let unique_complete = self.node_unique_expected.values()
            .flat_map(|set| set.iter())
            .all(|h| self.received.contains(h));
        shared_complete && unique_complete
    }

    fn total_expected(&self) -> usize {
        self.shared_expected.len() +
            self.node_unique_expected.values().map(|s| s.len()).sum::<usize>()
    }

    fn received_count(&self) -> usize {
        self.received.len()
    }

    fn duplicate_count(&self) -> u64 {
        self.duplicates.values().sum()
    }

    fn missing_shared(&self) -> Vec<u64> {
        self.shared_expected
            .iter()
            .filter(|(hash, _)| !self.received.contains(*hash))
            .map(|(_, seq)| *seq)
            .collect()
    }

    fn missing_unique_count(&self) -> usize {
        self.node_unique_expected.values()
            .flat_map(|set| set.iter())
            .filter(|h| !self.received.contains(*h))
            .count()
    }
}

#[derive(Debug, PartialEq)]
enum ReceiveResult {
    Ok,
    Duplicate,
    Unexpected,
}

/// Statistics for verification.
#[derive(Debug, Clone, Default)]
pub struct TrackerStats {
    pub batches_sent: u64,
    pub batches_verified: u64,
    pub batches_failed: u64,
    pub batches_in_flight: u64,
    pub messages_sent: u64,
    pub messages_received: u64,
    pub messages_missing: u64,
    pub duplicates: u64,
    pub unexpected: u64,
    pub node_unique_sent: u64,
    pub node_unique_received: u64,
    pub node_unique_missing: u64,
}

/// Tracker that manages multiple batches in flight with pipelining.
pub struct Tracker {
    config: TrackerConfig,
    generator: Arc<Generator>,
    /// All active batches being verified (batch_id -> state).
    active_batches: RwLock<HashMap<u64, BatchState>>,
    /// Next batch prepared and ready to send.
    prepared_batch: RwLock<Option<MessageBatch>>,
    /// Statistics.
    stats: RwLock<TrackerStats>,
    /// Counters
    total_received: AtomicU64,
    total_duplicates: AtomicU64,
    total_unexpected: AtomicU64,
}

impl Tracker {
    /// Create a new tracker.
    pub fn new(config: TrackerConfig, generator: Arc<Generator>) -> Self {
        Self {
            config,
            generator,
            active_batches: RwLock::new(HashMap::new()),
            prepared_batch: RwLock::new(None),
            stats: RwLock::new(TrackerStats::default()),
            total_received: AtomicU64::new(0),
            total_duplicates: AtomicU64::new(0),
            total_unexpected: AtomicU64::new(0),
        }
    }

    /// Record a received message (called from gRPC handler).
    pub fn record_received(&self, content_hash: ContentHash) {
        self.total_received.fetch_add(1, Ordering::Relaxed);

        let mut batches = self.active_batches.write();

        // Try to find which batch this message belongs to
        let mut found = false;
        for state in batches.values_mut() {
            match state.record_received(&content_hash) {
                ReceiveResult::Ok => {
                    found = true;
                    break;
                }
                ReceiveResult::Duplicate => {
                    self.total_duplicates.fetch_add(1, Ordering::Relaxed);
                    found = true;
                    break;
                }
                ReceiveResult::Unexpected => {
                    // Not in this batch, try next
                }
            }
        }

        if !found {
            self.total_unexpected.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Prepare the next batch (load from RocksDB into memory).
    pub fn prepare_batch(&self, batch_id: u64) -> Result<(), String> {
        let batch = self.generator.load_batch(batch_id).map_err(|e| e.to_string())?;

        let mut prepared = self.prepared_batch.write();
        *prepared = Some(batch);

        debug!("Batch {} prepared ({} messages)", batch_id, self.generator.batch_size());
        Ok(())
    }

    /// Take the prepared batch and register it as active with node-unique messages.
    pub fn activate_batch(&self, node_unique: HashMap<String, Vec<GeneratedMessage>>) -> Option<MessageBatch> {
        let mut prepared = self.prepared_batch.write();
        let batch = prepared.take()?;

        let batch_id = batch.batch_id;
        let state = BatchState::new(&batch, node_unique);

        let mut batches = self.active_batches.write();
        batches.insert(batch_id, state);

        Some(batch)
    }

    /// Check and collect completed batches.
    pub fn collect_completed(&self) -> Vec<BatchResult> {
        let mut results = Vec::new();
        let mut batches = self.active_batches.write();
        let now = Instant::now();

        let batch_ids: Vec<u64> = batches.keys().cloned().collect();
        for batch_id in batch_ids {
            let state = batches.get(&batch_id).unwrap();

            if state.is_complete() {
                // Batch complete
                let state = batches.remove(&batch_id).unwrap();
                results.push(BatchResult::Success {
                    batch_id,
                    duration: state.sent_at.elapsed(),
                    duplicates: state.duplicate_count(),
                    shared_received: state.shared_expected.len(),
                    unique_received: state.node_unique_expected.values().map(|s| s.len()).sum(),
                });
            } else if now.duration_since(state.sent_at) >= self.config.batch_timeout {
                // Batch timed out
                let state = batches.remove(&batch_id).unwrap();
                results.push(BatchResult::Timeout {
                    batch_id,
                    missing_shared: state.missing_shared(),
                    missing_unique: state.missing_unique_count(),
                    duplicates: state.duplicate_count(),
                    received: state.received_count(),
                    expected: state.total_expected(),
                });
            }
        }

        results
    }

    /// Get number of batches currently in flight.
    pub fn batches_in_flight(&self) -> usize {
        self.active_batches.read().len()
    }

    /// Check if we can send more batches (back-pressure).
    pub fn can_send_more(&self) -> bool {
        self.batches_in_flight() < self.config.max_batches_in_flight
    }

    /// Wait until we can send more batches.
    pub async fn wait_for_capacity(&self) {
        while !self.can_send_more() {
            tokio::time::sleep(self.config.check_interval).await;
        }
    }

    /// Get current statistics.
    pub fn stats(&self) -> TrackerStats {
        let mut stats = self.stats.read().clone();
        stats.messages_received = self.total_received.load(Ordering::Relaxed);
        stats.duplicates = self.total_duplicates.load(Ordering::Relaxed);
        stats.unexpected = self.total_unexpected.load(Ordering::Relaxed);
        stats.batches_in_flight = self.batches_in_flight() as u64;
        stats
    }

    /// Update stats after batch results.
    pub fn update_stats(&self, results: &[BatchResult]) {
        let mut stats = self.stats.write();
        for result in results {
            match result {
                BatchResult::Success { duplicates, shared_received: _, unique_received, .. } => {
                    stats.batches_verified += 1;
                    stats.duplicates += duplicates;
                    stats.node_unique_received += *unique_received as u64;
                }
                BatchResult::Timeout { missing_shared, missing_unique, duplicates, .. } => {
                    stats.batches_failed += 1;
                    stats.messages_missing += missing_shared.len() as u64;
                    stats.node_unique_missing += *missing_unique as u64;
                    stats.duplicates += duplicates;
                }
            }
            stats.batches_sent += 1;
        }
    }

    /// Total batches to process.
    pub fn total_batches(&self) -> u64 {
        self.generator.total_batches()
    }

    /// Get config.
    pub fn config(&self) -> &TrackerConfig {
        &self.config
    }

    /// Get generator.
    pub fn generator(&self) -> &Arc<Generator> {
        &self.generator
    }
}

/// Result of a batch verification.
#[derive(Debug)]
pub enum BatchResult {
    Success {
        batch_id: u64,
        duration: Duration,
        duplicates: u64,
        shared_received: usize,
        unique_received: usize,
    },
    Timeout {
        batch_id: u64,
        missing_shared: Vec<u64>,
        missing_unique: usize,
        duplicates: u64,
        received: usize,
        expected: usize,
    },
}

/// Generate node-unique messages for a batch.
/// Includes run_id in content to ensure uniqueness across test runs.
pub fn generate_node_unique_messages(
    batch_id: u64,
    node_ids: &[String],
    count_per_node: usize,
    base_sequence: u64,
    run_id: &str,
) -> HashMap<String, Vec<GeneratedMessage>> {
    let mut result = HashMap::new();
    let mut seq = base_sequence;

    for node_id in node_ids {
        let mut messages = Vec::with_capacity(count_per_node);
        for i in 0..count_per_node {
            // Generate a unique message for this node, including run_id for uniqueness
            let content = format!(
                "Node-unique msg run={} batch={} node={} idx={}",
                run_id, batch_id, node_id, i
            );
            let test_msg = resilient_relay_proto::TestMessage {
                id: format!("unique-{}-{}-{}-{:08}", run_id, batch_id, node_id, i),
                content,
                sequence: seq as i64,
                created_at: Some(prost_types::Timestamp {
                    seconds: 1704067200 + (seq as i64),
                    nanos: 0,
                }),
            };

            let mut payload = Vec::new();
            prost::Message::encode(&test_msg, &mut payload).expect("encoding should not fail");

            let type_url = "type.googleapis.com/resilient_relay.TestMessage".to_string();
            let content_hash = ContentHash::compute(&type_url, &payload);

            messages.push(GeneratedMessage {
                batch_id,
                batch_sequence: i as u64,
                global_sequence: seq,
                payload: Bytes::from(payload),
                content_hash,
                type_url,
            });
            seq += 1;
        }
        result.insert(node_id.clone(), messages);
    }

    result
}

/// Orchestrator that runs fully pipelined verification.
pub struct Orchestrator {
    tracker: Arc<Tracker>,
    sender: Sender,
}

impl Orchestrator {
    pub fn new(tracker: Arc<Tracker>, sender: Sender) -> Self {
        Self { tracker, sender }
    }

    /// Clear the dedup caches on all resilient-relay nodes.
    /// This ensures a fresh start for verification.
    /// Derives health endpoints from the sender's source endpoints (port 8082 → 8081).
    async fn clear_dedup_caches(&self) -> Result<(), String> {
        let health_endpoints: Vec<String> = self.sender.config()
            .source_endpoints
            .iter()
            .filter_map(|ep| {
                // Replace the injection port with the health port
                // Source: http://host:8082 → Health: http://host:8081
                if let Some(pos) = ep.rfind(':') {
                    let (base, _port) = ep.split_at(pos);
                    Some(format!("{}:8081", base))
                } else {
                    warn!("Cannot derive health endpoint from {}", ep);
                    None
                }
            })
            .collect();

        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(|e| format!("Failed to create HTTP client: {}", e))?;

        info!("Clearing dedup caches on {} nodes...", health_endpoints.len());

        for endpoint in &health_endpoints {
            let url = format!("{}/admin/clear-dedup-cache", endpoint);
            match client.post(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    info!("Cleared dedup cache on {}", endpoint);
                }
                Ok(resp) => {
                    warn!("Dedup clear on {} returned status {}", endpoint, resp.status());
                }
                Err(e) => {
                    warn!("Failed to clear dedup cache on {}: {}", endpoint, e);
                }
            }
        }

        // Give the cluster time to process
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;

        info!("Dedup cache clearing complete");
        Ok(())
    }

    /// Run the full verification process with pipelined generation and sending.
    /// Generates batches ahead while sending/verifying previous ones.
    pub async fn run(&mut self) -> Result<VerificationReport, String> {
        let total_batches = self.tracker.total_batches();
        let node_unique_per_batch = self.tracker.config().node_unique_per_batch;
        let pipeline_ahead = self.tracker.generator().pipeline_ahead();
        let run_id = self.tracker.generator().run_id().to_string();

        info!("Starting pipelined verification of {} batches (run_id={})", total_batches, run_id);
        info!("Node-unique messages per batch per node: {}", node_unique_per_batch);
        info!("Pipeline ahead: {} batches", pipeline_ahead);

        // Connect to sources
        self.sender.connect().await.map_err(|e| e.to_string())?;
        let node_ids = self.sender.node_ids();

        // Clear dedup caches before starting to ensure clean slate
        self.clear_dedup_caches().await?;
        info!("Connected to {} sources: {:?}", node_ids.len(), node_ids);

        let mut report = VerificationReport::default();
        let start = Instant::now();
        let mut next_unique_seq = 1_000_000_000u64; // Start node-unique sequences high

        // Spawn background task to generate batches ahead
        let generator = self.tracker.generator().clone();
        let (gen_progress_tx, mut gen_progress_rx) = tokio::sync::mpsc::channel::<u64>(100);

        let gen_handle = tokio::spawn(async move {
            for batch_id in 0..total_batches {
                if let Err(e) = generator.generate_batch(batch_id) {
                    warn!("Failed to generate batch {}: {}", batch_id, e);
                }
                let _ = gen_progress_tx.send(batch_id).await;
            }
        });

        // Spawn background task to collect completed batches
        let tracker_clone = self.tracker.clone();
        let (result_tx, mut result_rx) = tokio::sync::mpsc::channel::<Vec<BatchResult>>(100);

        let collector_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                let results = tracker_clone.collect_completed();
                if !results.is_empty() {
                    tracker_clone.update_stats(&results);
                    if result_tx.send(results).await.is_err() {
                        break;
                    }
                }
            }
        });

        // Wait for initial batches to be generated (pipeline_ahead count)
        let initial_wait = pipeline_ahead.min(total_batches);
        let mut generated_count = 0u64;
        while generated_count < initial_wait {
            if let Some(batch_id) = gen_progress_rx.recv().await {
                generated_count = batch_id + 1;
            }
        }
        info!("Initial {} batches generated, starting sends", initial_wait);

        // Send all batches as fast as possible
        for batch_id in 0..total_batches {
            // Wait for capacity if too many batches in flight
            self.tracker.wait_for_capacity().await;

            // Wait for this batch to be generated if not already
            while !self.tracker.generator().is_batch_generated(batch_id) {
                // Drain generation progress
                while gen_progress_rx.try_recv().is_ok() {}
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            // Prepare batch (loads from RocksDB)
            self.tracker.prepare_batch(batch_id)?;

            // Generate node-unique messages
            let node_unique = generate_node_unique_messages(
                batch_id,
                &node_ids,
                node_unique_per_batch,
                next_unique_seq,
                &run_id,
            );
            next_unique_seq += (node_ids.len() * node_unique_per_batch) as u64;

            // Activate and send
            let batch = self.tracker.activate_batch(node_unique.clone())
                .ok_or_else(|| format!("Batch {} not prepared", batch_id))?;

            // Send shared batch to all nodes
            let send_result = self.sender.send_batch(&batch).await;
            if send_result.successful_sources.is_empty() {
                error!("Failed to send batch {} to any source", batch_id);
                report.send_failures += 1;
            }

            // Send node-unique messages to their respective nodes
            for (node_id, messages) in &node_unique {
                if let Err(e) = self.sender.send_unique_to_node(node_id, messages).await {
                    warn!("Failed to send unique messages to {}: {}", node_id, e);
                } else {
                    report.node_unique_sent += messages.len() as u64;
                }
            }

            // Collect any completed results (non-blocking)
            while let Ok(results) = result_rx.try_recv() {
                for result in results {
                    self.process_result(&result, &mut report);
                }
            }

            // Drain generation progress (non-blocking)
            while gen_progress_rx.try_recv().is_ok() {}

            // Progress update
            if batch_id % 10 == 0 || batch_id == total_batches - 1 {
                let in_flight = self.tracker.batches_in_flight();
                let elapsed = start.elapsed();
                let rate = (batch_id + 1) as f64 / elapsed.as_secs_f64();
                let gen_count = self.tracker.generator().batches_generated();
                info!(
                    "Sent {}/{} batches ({:.1}/sec), {} in flight, {} verified, {} generated",
                    batch_id + 1, total_batches, rate, in_flight, report.batches_verified, gen_count
                );
            }
        }

        info!("All batches sent. Waiting for remaining verifications...");

        // Stop the generator task and wait for it to drop its Arc<Generator>
        gen_handle.abort();
        let _ = gen_handle.await;

        // Wait for all remaining batches to complete or timeout
        while self.tracker.batches_in_flight() > 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;

            while let Ok(results) = result_rx.try_recv() {
                for result in results {
                    self.process_result(&result, &mut report);
                }
            }
        }

        // Final collection
        let final_results = self.tracker.collect_completed();
        self.tracker.update_stats(&final_results);
        for result in final_results {
            self.process_result(&result, &mut report);
        }

        // Stop the collector task and wait for it to drop its Arc<Tracker>
        collector_handle.abort();
        let _ = collector_handle.await;

        report.duration = start.elapsed();
        report.batches_total = total_batches;

        Ok(report)
    }

    fn process_result(&self, result: &BatchResult, report: &mut VerificationReport) {
        match result {
            BatchResult::Success { batch_id, duration, duplicates, shared_received, unique_received } => {
                debug!(
                    "Batch {} verified in {:?} ({} shared, {} unique, {} dups)",
                    batch_id, duration, shared_received, unique_received, duplicates
                );
                report.batches_verified += 1;
                report.total_duplicates += duplicates;
                report.node_unique_received += *unique_received as u64;
            }
            BatchResult::Timeout { batch_id, missing_shared, missing_unique, duplicates, received, expected } => {
                error!(
                    "Batch {} timed out: {}/{} received, {} missing shared, {} missing unique, {} dups",
                    batch_id, received, expected, missing_shared.len(), missing_unique, duplicates
                );
                report.batches_failed += 1;
                report.missing_sequences.extend(missing_shared.iter().cloned());
                report.node_unique_missing += *missing_unique as u64;
                report.total_duplicates += duplicates;
            }
        }
    }
}

/// Final verification report.
#[derive(Debug, Default)]
pub struct VerificationReport {
    pub batches_total: u64,
    pub batches_verified: u64,
    pub batches_failed: u64,
    pub send_failures: u64,
    pub missing_sequences: Vec<u64>,
    pub total_duplicates: u64,
    pub node_unique_sent: u64,
    pub node_unique_received: u64,
    pub node_unique_missing: u64,
    pub duration: Duration,
}

impl VerificationReport {
    pub fn success(&self) -> bool {
        self.batches_failed == 0
            && self.send_failures == 0
            && self.missing_sequences.is_empty()
            && self.node_unique_missing == 0
    }
}
