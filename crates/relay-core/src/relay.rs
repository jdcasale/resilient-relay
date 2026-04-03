//! Relay service orchestration.
//!
//! This module provides the main service that:
//! - Ingests messages from a `MessageSource` into a local buffer
//! - (Leader only) Drains buffer to RAFT for replication
//! - (Leader only) Consumes messages from RAFT queue and relays to the sink
//!
//! ## Local Buffering for Fault Tolerance
//!
//! Each node maintains a local buffer of received messages. Since all nodes
//! receive the same messages (fan-out from source), this provides durability
//! during leader failover:
//!
//! 1. Messages are immediately buffered locally (fast, no RAFT round-trip)
//! 2. Only the leader drains its buffer to RAFT
//! 3. On leader failover, the new leader's buffer has the same messages
//! 4. Deduplication at RAFT level handles any overlap
//!
//! This ensures no messages are lost during leader transitions.

use crate::batch_sizing::{BatchSizeTracker, BatchSizingConfig};
use crate::buffer::{LocalBuffer, LocalBufferConfig};
use crate::metrics::{names, record_message_size, update_buffer_metrics, update_leader_gauge};
use crate::raft::network::{Forwarder, GrpcForwarder};
use crate::raft::node::RaftNode;
use crate::raft::types::{BatchItemResult, Response};
use crate::sink::RelaySink;
use crate::source::{MessageSource, SourceMessage};
use resilient_relay_proto::RelayMessage;
use metrics::{counter, gauge};
use metrics_helper_macros::instrument_metrics;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Notify;
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};

// Re-export types for convenience
pub use crate::config::RelayServiceConfig;
pub use crate::stats::{RelayServiceStats, RelayServiceStatsSnapshot};

/// The main relay service that orchestrates message ingestion and relay.
///
/// Generic over `F`, the forwarder type used by the underlying RaftNode.
/// Defaults to `GrpcForwarder` for production use.
pub struct RelayService<S: MessageSource, K: RelaySink, F: Forwarder = GrpcForwarder> {
    config: RelayServiceConfig,
    node: Arc<RaftNode<F>>,
    source: S,
    sink: K,
    stats: Arc<RelayServiceStats>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    /// Local buffer for fault-tolerant message ingestion.
    /// Messages are buffered here first, then drained to RAFT by the leader.
    local_buffer: Arc<LocalBuffer>,
    /// Tracker for adaptive batch sizing based on observed throughput and latency.
    batch_tracker: Arc<BatchSizeTracker>,
}

impl<S: MessageSource, K: RelaySink, F: Forwarder> RelayService<S, K, F> {
    /// Create a new relay service.
    pub fn new(config: RelayServiceConfig, node: Arc<RaftNode<F>>, source: S, sink: K) -> Self {
        let buffer_config = LocalBufferConfig {
            max_messages: config.local_buffer_max_messages,
            data_path: config.buffer_path.clone(),
        };

        // Create the buffer (type determined by config)
        let local_buffer = LocalBuffer::new(buffer_config, &config.buffer_type);

        // Create batch size tracker with bounds from config
        let batch_config = BatchSizingConfig {
            min_batch_bytes: config.min_batch_bytes,
            max_batch_bytes: config.max_batch_bytes,
            ..Default::default()
        };

        Self {
            config,
            node,
            source,
            sink,
            stats: Arc::new(RelayServiceStats::new()),
            shutdown: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
            local_buffer: Arc::new(local_buffer),
            batch_tracker: Arc::new(BatchSizeTracker::new(batch_config)),
        }
    }

    /// Get the batch size tracker for monitoring throughput and latency.
    pub fn batch_tracker(&self) -> Arc<BatchSizeTracker> {
        self.batch_tracker.clone()
    }

    /// Get the service statistics.
    pub fn stats(&self) -> Arc<RelayServiceStats> {
        self.stats.clone()
    }

    /// Get the local buffer for eligibility monitoring.
    ///
    /// This allows external components (like the eligibility monitor) to check
    /// the oldest message timestamp in the buffer for leadership eligibility.
    pub fn local_buffer(&self) -> Arc<LocalBuffer> {
        self.local_buffer.clone()
    }

    /// Signal the service to shutdown.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
    }

    /// Check if shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    /// Run the relay service.
    ///
    /// This spawns multiple tasks:
    /// 1. Ingest task: reads from source and buffers messages locally
    /// 2. Drain task: (leader only) drains local buffer to RAFT
    /// 3. Consume task: (leader only) reads from RAFT queue and relays to sink
    /// 4. Time update task: periodically updates RAFT timestamp
    /// 5. Buffer trim task: (all nodes) removes committed messages from local buffer
    pub async fn run(self: Arc<Self>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = self;
        let ingest_handle = tokio::spawn(Arc::clone(&this).run_ingest());
        let drain_handle = tokio::spawn(Arc::clone(&this).run_drain());
        let consume_handle = tokio::spawn(Arc::clone(&this).run_consume());
        let time_handle = tokio::spawn(Arc::clone(&this).run_time_updates());
        let trim_handle = tokio::spawn(Arc::clone(&this).run_buffer_trim());
        let status_handle = tokio::spawn(Arc::clone(&this).run_status_log());

        // Wait for any task to complete (usually due to shutdown)
        tokio::select! {
            r = ingest_handle => {
                if let Err(e) = r {
                    error!("Ingest task failed: {}", e);
                }
            }
            r = drain_handle => {
                if let Err(e) = r {
                    error!("Drain task failed: {}", e);
                }
            }
            r = consume_handle => {
                if let Err(e) = r {
                    error!("Consume task failed: {}", e);
                }
            }
            r = time_handle => {
                if let Err(e) = r {
                    error!("Time update task failed: {}", e);
                }
            }
            r = trim_handle => {
                if let Err(e) = r {
                    error!("Buffer trim task failed: {}", e);
                }
            }
            r = status_handle => {
                if let Err(e) = r {
                    error!("Status log task failed: {}", e);
                }
            }
        }

        Ok(())
    }

    /// Run periodic status logging to show the relay is alive.
    async fn run_status_log(self: Arc<Self>) {
        info!("Starting status log task");

        // Log status every 30 seconds
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));

        while !self.is_shutdown() {
            tokio::select! {
                _ = interval.tick() => {
                    let is_leader = self.node.is_leader();
                    let leader_id = self.node.current_leader();
                    let queue_state = self.node.queue_state();
                    let (pending_count, pending_bytes, dead_letters) = {
                        let queue = queue_state.read();
                        (queue.pending_count(), queue.pending_bytes(), queue.dead_letter_count())
                    };
                    let local_buffer_len = self.local_buffer.len();
                    let messages_received = self.stats.messages_received.load(Ordering::Relaxed);
                    let messages_relayed = self.stats.messages_relayed.load(Ordering::Relaxed);

                    info!(
                        node_id = self.node.node_id(),
                        is_leader = is_leader,
                        leader_id = ?leader_id,
                        local_buffer = local_buffer_len,
                        raft_pending = pending_count,
                        raft_pending_bytes = pending_bytes,
                        dead_letters = dead_letters,
                        messages_received = messages_received,
                        messages_relayed = messages_relayed,
                        "Relay status"
                    );
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }

        info!("Status log task ended");
    }

    /// Run the message ingest loop.
    ///
    /// This simply reads messages from the source and buffers them locally.
    /// No RAFT interaction here - that's done by the drain task.
    async fn run_ingest(self: Arc<Self>) {
        info!("Starting ingest from source: {}", self.source.name());

        let mut stream = self.source.subscribe();

        loop {
            if self.is_shutdown() {
                break;
            }

            tokio::select! {
                msg_result = stream.next() => {
                    match msg_result {
                        Some(Ok(msg)) => {
                            self.stats.messages_received.fetch_add(1, Ordering::Relaxed);
                            counter!(names::RELAY_MESSAGES_RECEIVED_TOTAL).increment(1);

                            // Load shedding: drop messages when buffer is near capacity
                            // This prevents the expensive one-at-a-time eviction in the disk buffer
                            const SHED_THRESHOLD: f64 = 0.9; // 90% full
                            if self.local_buffer.is_near_capacity(SHED_THRESHOLD) {
                                counter!(names::RELAY_MESSAGES_DROPPED_TOTAL).increment(1);
                                gauge!(names::RELAY_BUFFER_DEPTH).set(self.local_buffer.len() as f64);
                                continue;
                            }

                            // Buffer the message locally
                            let source_msg = msg.clone();
                            self.local_buffer.push(source_msg);

                            // Update buffer depth gauge
                            gauge!(names::RELAY_BUFFER_DEPTH).set(self.local_buffer.len() as f64);
                        }
                        Some(Err(e)) => {
                            warn!("Source error: {}", e);
                        }
                        None => {
                            info!("Source stream ended");
                            break;
                        }
                    }
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }

        info!("Ingest loop ended");
    }

    /// Convert a source message to a relay message.
    fn source_to_relay_message(&self, msg: SourceMessage) -> RelayMessage {
        RelayMessage {
            type_url: msg.type_url,
            payload: Some(prost_types::Any {
                type_url: "".to_string(),
                value: msg.payload.to_vec(),
            }),
            received_at: Some(prost_types::Timestamp {
                seconds: msg.received_at.timestamp(),
                nanos: msg.received_at.timestamp_subsec_nanos() as i32,
            }),
            source_environment: self.config.source_environment.clone(),
            content_hash: msg.content_hash.to_vec(),
            source_host: msg.source_host,
        }
    }

    /// Run the buffer drain loop (all nodes).
    ///
    /// Periodically drains messages from the local buffer and commits them to RAFT.
    /// On followers, messages are forwarded to the leader via RAFT's forwarding mechanism.
    async fn run_drain(self: Arc<Self>) {
        info!("Starting drain loop");

        let mut interval = tokio::time::interval(self.config.local_buffer_drain_interval);

        while !self.is_shutdown() {
            tokio::select! {
                _ = interval.tick() => {
                    self.drain_buffer_to_raft().await;
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }

        info!("Drain loop ended");
    }

    /// Run the buffer trim loop (all nodes).
    ///
    /// Periodically removes messages from the local buffer that have already
    /// been committed to RAFT (present in the dedup cache). This prevents
    /// follower buffers from overflowing and causing CPU spikes.
    async fn run_buffer_trim(self: Arc<Self>) {
        info!("Starting buffer trim loop");

        // Trim every second - fast enough to keep buffers bounded
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));

        while !self.is_shutdown() {
            tokio::select! {
                _ = interval.tick() => {
                    self.trim_committed_messages().await;
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }

        info!("Buffer trim loop ended");
    }

    /// Remove committed messages from the local buffer.
    async fn trim_committed_messages(&self) {
        let queue_state = self.node.queue_state();

        let (removed, _) = {
            let guard = queue_state.read();
            self.local_buffer.remove_committed(|hash| {
                guard.would_be_duplicate(&hash.to_vec())
            })
        };

        if removed > 0 {
            counter!("relay_buffer_trimmed_total").increment(removed as u64);
            gauge!(names::RELAY_BUFFER_DEPTH).set(self.local_buffer.len() as f64);
        }
    }

    /// Drain messages from local buffer to RAFT.
    #[instrument_metrics(
        counter = "relay_drain_total",
        histogram = "relay_drain_duration_seconds"
    )]
    async fn drain_buffer_to_raft(&self) {
        // Check RAFT queue capacity for backpressure - don't drain if queue is near capacity
        let queue_state = self.node.queue_state();
        {
            let queue = queue_state.read();
            if queue.is_near_capacity() {
                counter!(names::RELAY_DRAIN_BACKPRESSURE_TOTAL).increment(1);
                gauge!(names::RELAY_QUEUE_DEPTH).set(queue.pending_count() as f64);
                gauge!(names::RELAY_QUEUE_BYTES).set(queue.pending_bytes() as f64);
                debug!(
                    "Backpressure: RAFT queue near capacity ({} pending, {}/{} bytes), skipping drain",
                    queue.pending_count(),
                    queue.pending_bytes(),
                    queue.max_pending_bytes()
                );
                return;
            }
        }

        // Check if we're in retention mode (buffer almost full)
        // In retention mode, we expire oldest messages instead of forwarding
        const RETENTION_THRESHOLD: f64 = 0.9; // 90% full
        if self.local_buffer.is_near_capacity(RETENTION_THRESHOLD) && !self.node.is_leader() {
            self.run_retention_mode().await;
            return;
        }

        if self.node.is_leader() {
            self.drain_as_leader().await;
        } else {
            self.drain_as_follower().await;
        }

        // Update buffer depth gauge
        gauge!(names::RELAY_BUFFER_DEPTH).set(self.local_buffer.len() as f64);
    }

    /// Drain buffer as the leader.
    ///
    /// The leader drains messages from the local buffer and commits them to RAFT.
    /// After committing, it updates the `last_seen_timestamp_ms` so followers know
    /// how far the leader has progressed.
    async fn drain_as_leader(&self) {
        // Check if RAFT queue is full
        {
            let queue_state = self.node.queue_state();
            let queue = queue_state.read();
            if queue.is_full() {
                counter!(names::RELAY_DRAIN_BACKPRESSURE_TOTAL).increment(1);
                debug!("RAFT queue full, skipping drain");
                return;
            }
        }

        let messages = self.local_buffer.drain(self.config.local_buffer_drain_batch_size);

        if messages.is_empty() {
            return;
        }

        let batch_size = messages.len();
        gauge!("relay_drain_batch_size").set(batch_size as f64);
        debug!("Leader draining {} messages from local buffer to RAFT", batch_size);

        // Track the newest timestamp in this batch for updating last_seen
        let mut newest_timestamp_ms: u64 = 0;
        for msg in &messages {
            let ts = msg.received_at.timestamp_millis() as u64;
            newest_timestamp_ms = newest_timestamp_ms.max(ts);
        }

        // Convert to relay messages
        let relay_messages: Vec<RelayMessage> = messages
            .into_iter()
            .map(|m| self.source_to_relay_message(m))
            .collect();

        // Try to enqueue batch to RAFT
        // Since we only drain what we have capacity for, QueueFull should not happen.
        // On RAFT errors (e.g., leadership loss), we don't re-buffer - other nodes
        // have the same messages in their buffers and the new leader will commit them.
        let mut enqueued_count = 0usize;
        match self.node.enqueue_batch(relay_messages.clone()).await {
            Ok(Response::BatchResult { results }) => {
                for (i, result) in results.iter().enumerate() {
                    match result {
                        BatchItemResult::Enqueued { .. } => {
                            enqueued_count += 1;
                            self.stats.messages_enqueued.fetch_add(1, Ordering::Relaxed);
                            counter!(names::RELAY_MESSAGES_ENQUEUED_TOTAL).increment(1);
                            // Record message size histogram
                            if let Some(payload) = &relay_messages[i].payload {
                                record_message_size(payload.value.len());
                            }
                        }
                        BatchItemResult::Duplicate => {
                            self.stats.duplicates_rejected.fetch_add(1, Ordering::Relaxed);
                            counter!(names::RELAY_MESSAGES_DEDUPLICATED_TOTAL).increment(1);
                        }
                        BatchItemResult::QueueFull => {
                            // Should not happen since we check capacity before draining
                            error!("Unexpected QueueFull - capacity check failed?");
                            counter!(names::RELAY_DRAIN_BACKPRESSURE_TOTAL).increment(1);
                        }
                        BatchItemResult::Error(e) => {
                            // Enqueue error - message is lost from this node but other nodes
                            // have it in their buffers
                            warn!("RAFT enqueue error (message may be committed by other node): {}", e);
                        }
                    }
                }
                debug!("Leader drained batch of {} messages to RAFT ({} enqueued)", batch_size, enqueued_count);
            }
            Ok(other) => {
                warn!("Unexpected batch response: {:?}", other);
                return;
            }
            Err(e) => {
                // RAFT error (e.g., lost leadership) - don't re-buffer, other nodes have the messages
                debug!("RAFT enqueue failed ({}), {} messages will be committed by new leader", e, batch_size);
                return;
            }
        }

        // Update last_seen_timestamp_ms so followers know how far we've progressed
        if enqueued_count > 0 && newest_timestamp_ms > 0 {
            if let Err(e) = self.node.update_last_seen(newest_timestamp_ms).await {
                debug!("Failed to update last_seen_timestamp: {}", e);
            }
        }
    }

    /// Drain buffer as a follower.
    ///
    /// Followers use age-based forwarding to avoid storming the leader with duplicates:
    /// 1. Peek a batch of messages from the local buffer
    /// 2. If the oldest message is too young, wait (give leader time to commit)
    /// 3. Once messages have aged, drain and filter out already-committed messages
    /// 4. Forward remaining messages (including node-unique ones) to RAFT
    ///
    /// This ensures node-unique messages get forwarded while avoiding redundant
    /// forwards for messages the leader will commit from its own buffer.
    async fn drain_as_follower(&self) {
        // Peek a batch of messages without removing them
        const FOLLOWER_BATCH_SIZE: usize = 10_000;
        let peeked = self.local_buffer.peek_batch(FOLLOWER_BATCH_SIZE);

        if peeked.messages.is_empty() {
            return;
        }

        // Age-based forwarding: only process messages older than this threshold.
        // This gives the leader time to commit common messages from its own buffer,
        // while ensuring node-unique messages eventually get forwarded.
        // The threshold is configurable (set to 0 for tests with simulated time).
        let forward_lag_secs = self.config.follower_forward_lag_secs;
        let now = chrono::Utc::now();
        let oldest_msg = &peeked.messages[0]; // FIFO - first message is oldest
        let oldest_age_secs = (now - oldest_msg.received_at).num_seconds();

        if oldest_age_secs < forward_lag_secs {
            // Messages are too fresh - wait for them to age
            debug!(
                "Follower waiting for messages to age ({} secs < {} threshold)",
                oldest_age_secs, forward_lag_secs
            );
            return;
        }

        debug!(
            "Follower processing batch of {} messages (oldest age: {}s)",
            peeked.messages.len(),
            oldest_age_secs
        );

        // Now actually drain the messages (we've already peeked, so we know the count)
        let messages = self.local_buffer.drain(peeked.messages.len());
        let batch_size = messages.len();
        gauge!("relay_drain_batch_size").set(batch_size as f64);

        // Filter out messages that are already in the dedup cache
        let queue_state = self.node.queue_state();
        let mut needs_forward = Vec::new();
        let mut already_committed = 0usize;
        {
            let guard = queue_state.read();
            for msg in messages {
                if guard.would_be_duplicate(&msg.content_hash.to_vec()) {
                    // Already committed by leader - just drop it
                    already_committed += 1;
                    self.stats.duplicates_rejected.fetch_add(1, Ordering::Relaxed);
                    counter!(names::RELAY_MESSAGES_DEDUPLICATED_TOTAL).increment(1);
                } else {
                    // Not in dedup cache - needs to be forwarded
                    needs_forward.push(msg);
                }
            }
        }

        if already_committed > 0 {
            debug!(
                "Dropped {} already-committed messages, {} need forwarding",
                already_committed, needs_forward.len()
            );
        }

        if needs_forward.is_empty() {
            // All messages were already committed - nothing to forward
            return;
        }

        // Convert to relay messages and forward to RAFT
        let relay_messages: Vec<RelayMessage> = needs_forward
            .into_iter()
            .map(|m| self.source_to_relay_message(m))
            .collect();

        // Try to enqueue batch to RAFT
        match self.node.enqueue_batch(relay_messages.clone()).await {
            Ok(Response::BatchResult { results }) => {
                for (i, result) in results.iter().enumerate() {
                    match result {
                        BatchItemResult::Enqueued { .. } => {
                            self.stats.messages_enqueued.fetch_add(1, Ordering::Relaxed);
                            counter!(names::RELAY_MESSAGES_ENQUEUED_TOTAL).increment(1);
                            if let Some(payload) = &relay_messages[i].payload {
                                record_message_size(payload.value.len());
                            }
                        }
                        BatchItemResult::Duplicate => {
                            self.stats.duplicates_rejected.fetch_add(1, Ordering::Relaxed);
                            counter!(names::RELAY_MESSAGES_DEDUPLICATED_TOTAL).increment(1);
                        }
                        BatchItemResult::QueueFull => {
                            if let Some(orig) = self.relay_to_source_message(&relay_messages[i]) {
                                self.local_buffer.push(orig);
                            }
                            warn!("RAFT queue full, re-buffered message");
                        }
                        BatchItemResult::Error(e) => {
                            if let Some(orig) = self.relay_to_source_message(&relay_messages[i]) {
                                self.local_buffer.push(orig);
                            }
                            warn!("RAFT enqueue error, re-buffered message: {}", e);
                        }
                    }
                }
                debug!("Follower forwarded batch of {} messages to RAFT", batch_size);
            }
            Ok(other) => {
                warn!("Unexpected batch response: {:?}", other);
                for msg in relay_messages {
                    if let Some(orig) = self.relay_to_source_message(&msg) {
                        self.local_buffer.push(orig);
                    }
                }
            }
            Err(e) => {
                debug!("RAFT enqueue failed ({}), re-buffering {} messages", e, relay_messages.len());
                for msg in relay_messages {
                    if let Some(orig) = self.relay_to_source_message(&msg) {
                        self.local_buffer.push(orig);
                    }
                }
            }
        }
    }

    /// Run retention mode - expire oldest messages when buffer is almost full.
    ///
    /// This is separate from normal drain. When the buffer is near capacity and we're
    /// a follower that can't keep up with the leader, we need to drop messages to
    /// prevent overflow. We drop the oldest batch (already likely committed by leader).
    async fn run_retention_mode(&self) {
        const RETENTION_BATCH_SIZE: usize = 10_000;

        // Drain and drop the oldest batch
        let dropped = self.local_buffer.drain(RETENTION_BATCH_SIZE);
        let count = dropped.len();

        if count > 0 {
            info!(
                "Retention mode: dropped {} oldest messages (buffer at {}% capacity)",
                count,
                (self.local_buffer.len() as f64 / self.local_buffer.capacity() as f64 * 100.0) as u32
            );
            counter!("relay_retention_dropped_total").increment(count as u64);
        }
    }

    /// Convert a relay message back to a source message (for re-buffering).
    fn relay_to_source_message(&self, msg: &RelayMessage) -> Option<SourceMessage> {
        let payload = msg.payload.as_ref()?.value.clone();
        let received_at = msg.received_at.as_ref().map(|ts| {
            chrono::DateTime::from_timestamp(ts.seconds, ts.nanos as u32)
                .unwrap_or_else(chrono::Utc::now)
        }).unwrap_or_else(chrono::Utc::now);

        Some(SourceMessage {
            content_hash: crate::ContentHash::from_slice(&msg.content_hash)?,
            type_url: msg.type_url.clone(),
            payload: bytes::Bytes::from(payload),
            received_at,
            source_host: msg.source_host.clone(),
        })
    }

    /// Run the message consume and relay loop (leader only).
    async fn run_consume(self: Arc<Self>) {
        info!("Starting consume loop");

        let mut interval = tokio::time::interval(self.config.consume_interval);

        while !self.is_shutdown() {
            tokio::select! {
                _ = interval.tick() => {
                    if self.node.is_leader() {
                        self.consume_and_relay().await;
                    }
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }

        info!("Consume loop ended");
    }

    /// Consume pending messages and relay them in batches.
    ///
    /// This method processes messages concurrently for improved throughput.
    /// Batch size is determined by:
    /// - `adaptive_batching` enabled: use adaptive tracker's optimal size
    /// - `target_batch_bytes` > 0: use byte-based batching
    /// - Otherwise: use count-based batching (batch_size)
    ///
    /// Messages are relayed in parallel, then acked in a single batch RAFT operation.
    #[instrument_metrics(
        counter = "relay_consume_total",
        histogram = "relay_consume_duration_seconds"
    )]
    async fn consume_and_relay(&self) {
        let queue_state = self.node.queue_state();

        // Update queue depth gauges
        {
            let queue = queue_state.read();
            gauge!(names::RELAY_QUEUE_DEPTH).set(queue.pending_count() as f64);
            gauge!(names::RELAY_QUEUE_BYTES).set(queue.pending_bytes() as f64);
            gauge!(names::RELAY_DEAD_LETTER_DEPTH).set(queue.dead_letter_count() as f64);
        }

        // Determine batch size based on configuration
        // Always apply max_batch_count as a safety cap to prevent excessively large gRPC messages
        let (max_bytes, max_count) = if self.config.adaptive_batching {
            // Use adaptive tracker's optimal batch size, with count cap
            let optimal = self.batch_tracker.optimal_batch_bytes();
            // Record batch sizing metrics for observability
            gauge!("relay_batch_optimal_bytes").set(optimal as f64);
            gauge!("relay_batch_estimated_rtt_seconds")
                .set(self.batch_tracker.estimated_rtt().as_secs_f64());
            gauge!("relay_batch_estimated_throughput_bytes_per_sec")
                .set(self.batch_tracker.estimated_throughput_bps() as f64);
            (optimal, self.config.max_batch_count)
        } else if self.config.target_batch_bytes > 0 {
            // Use configured byte-based batching, with count cap
            (self.config.target_batch_bytes, self.config.max_batch_count)
        } else {
            // Fall back to count-based batching
            (usize::MAX, self.config.batch_size.min(self.config.max_batch_count))
        };

        // Get a batch of messages from the queue while holding the lock briefly
        // IMPORTANT: Only clone the SerializableRelayMessage here - do NOT convert to RelayMessage
        // inside the lock, as that involves zstd decompression which would block writers.
        let raw_pending: Vec<(u64, crate::raft::types::SerializableRelayMessage)> = {
            let queue = queue_state.read();
            queue
                .peek_batch_bytes(max_bytes, max_count)
                .into_iter()
                .map(|queued| (queued.sequence_id, queued.message.clone()))
                .collect()
        };

        // Convert to RelayMessage OUTSIDE the lock (involves zstd decompression)
        let pending: Vec<(u64, resilient_relay_proto::RelayMessage, usize)> = raw_pending
            .into_iter()
            .map(|(seq, msg)| {
                let msg_size = msg.payload.len();
                let relay_msg: resilient_relay_proto::RelayMessage = msg.into();
                (seq, relay_msg, msg_size)
            })
            .collect();

        if pending.is_empty() {
            return;
        }

        let batch_size = pending.len();
        let batch_bytes: usize = pending.iter().map(|(_, _, size)| size).sum();
        debug!(
            "Processing batch of {} messages ({} bytes)",
            batch_size, batch_bytes
        );

        // Build sequenced messages for batch relay (go-back-n with sequence tracking)
        let sequenced_messages: Vec<crate::sink::SequencedMessage> = pending
            .into_iter()
            .map(|(seq, msg, _size)| crate::sink::SequencedMessage {
                sequence_id: seq,
                message: msg,
            })
            .collect();

        // Track sequence IDs for acking
        let seq_ids: Vec<u64> = sequenced_messages.iter().map(|m| m.sequence_id).collect();

        // Start timing for batch sizing tracker
        let relay_start = Instant::now();

        // Send batch using transactional relay for exactly-once semantics
        let commit_result = self.sink.transactional_relay(sequenced_messages).await;

        // Record latency/throughput for adaptive batch sizing
        let relay_duration = relay_start.elapsed();
        self.batch_tracker.record_transfer(batch_bytes, relay_duration);

        match commit_result {
            Ok(crate::sink_txn::CommitResult::Committed { message_count }) => {
                // Transaction committed - ack all messages in the batch
                let ack_count = seq_ids.len();
                match self.node.ack_batch(seq_ids).await {
                    Ok(_) => {
                        self.stats
                            .messages_relayed
                            .fetch_add(ack_count as u64, Ordering::Relaxed);
                        counter!(names::RELAY_MESSAGES_RELAYED_TOTAL).increment(ack_count as u64);
                        debug!(
                            "Transaction committed: {} messages ({} bytes in {:?})",
                            message_count, batch_bytes, relay_duration
                        );
                    }
                    Err(e) => {
                        error!("Failed to ack {} committed messages: {}", ack_count, e);
                    }
                }
            }
            Ok(crate::sink_txn::CommitResult::AlreadyCommitted) => {
                // Idempotent retry - transaction was already committed
                // Ack all messages (they were delivered in a previous attempt)
                let ack_count = seq_ids.len();
                counter!(names::RELAY_MESSAGES_DEDUPLICATED_TOTAL).increment(ack_count as u64);
                match self.node.ack_batch(seq_ids).await {
                    Ok(_) => {
                        self.stats
                            .messages_relayed
                            .fetch_add(ack_count as u64, Ordering::Relaxed);
                        debug!(
                            "Transaction already committed (idempotent): {} messages",
                            ack_count
                        );
                    }
                    Err(e) => {
                        error!("Failed to ack {} already-committed messages: {}", ack_count, e);
                    }
                }
            }
            Ok(crate::sink_txn::CommitResult::ConflictDetected { reason, conflicting_ranges }) => {
                // Conflict - this is a serious error indicating batching mismatch
                // DO NOT RETRY - the messages may have been partially delivered
                // This requires manual intervention
                error!(
                    "TRANSACTION CONFLICT: {} - conflicting ranges: {:?}. \
                     This indicates a batching logic mismatch. Manual intervention required.",
                    reason, conflicting_ranges
                );
                self.stats.relay_failures.fetch_add(batch_size as u64, Ordering::Relaxed);
                counter!(names::RELAY_FAILURES_TOTAL).increment(batch_size as u64);
                counter!("relay_transaction_conflicts_total").increment(1);
                // Note: messages remain in queue but retrying will hit the same conflict
                // TODO: dead-letter these messages or alert operator
            }
            Ok(crate::sink_txn::CommitResult::Rejected { reason }) => {
                // Rejected - validation or other failure, safe to retry
                warn!(
                    "Transaction rejected ({} messages): {} - will retry",
                    batch_size, reason
                );
                self.stats.relay_failures.fetch_add(batch_size as u64, Ordering::Relaxed);
                counter!(names::RELAY_FAILURES_TOTAL).increment(batch_size as u64);
            }
            Err(e) => {
                // Transport error - will retry on next consume cycle
                self.stats.relay_failures.fetch_add(batch_size as u64, Ordering::Relaxed);
                counter!(names::RELAY_FAILURES_TOTAL).increment(batch_size as u64);

                if e.is_ambiguous() {
                    // Ambiguous failure - don't know if sink received the batch
                    // The transactional semantics will handle this on retry:
                    // - If committed: returns AlreadyCommitted
                    // - If not committed: commits normally
                    counter!(names::RELAY_AMBIGUOUS_FAILURES_TOTAL).increment(1);
                    warn!(
                        "Ambiguous batch failure ({} messages): {} - will retry (txn semantics handle dedup)",
                        batch_size, e
                    );
                } else {
                    debug!(
                        "Batch relay failed ({} messages): {} - will retry",
                        batch_size, e
                    );
                }
            }
        }
    }

    /// Run the periodic time update loop.
    async fn run_time_updates(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.config.time_update_interval);

        while !self.is_shutdown() {
            tokio::select! {
                _ = interval.tick() => {
                    let is_leader = self.node.is_leader();

                    // Update leader status gauge for dashboard filtering
                    update_leader_gauge(self.node.node_id(), is_leader);

                    // Update buffer metrics (critical for data loss detection)
                    update_buffer_metrics(
                        self.local_buffer.dropped_overflow_count(),
                        self.local_buffer.dropped_expired_count(),
                        self.local_buffer.drained_total_count(),
                        self.local_buffer.len(),
                    );

                    if is_leader {
                        let now = chrono::Utc::now().timestamp() as u64;
                        if let Err(e) = self.node.update_time(now).await {
                            debug!("Failed to update time: {}", e);
                        }
                    }
                }
                _ = self.shutdown_notify.notified() => {
                    break;
                }
            }
        }
    }
}

/// Builder for creating a RelayService.
pub struct RelayServiceBuilder<S, K, F: Forwarder = GrpcForwarder> {
    config: RelayServiceConfig,
    node: Option<Arc<RaftNode<F>>>,
    source: Option<S>,
    sink: Option<K>,
}

impl<S: MessageSource, K: RelaySink, F: Forwarder> RelayServiceBuilder<S, K, F> {
    pub fn new() -> Self {
        Self {
            config: RelayServiceConfig::default(),
            node: None,
            source: None,
            sink: None,
        }
    }

    pub fn config(mut self, config: RelayServiceConfig) -> Self {
        self.config = config;
        self
    }

    pub fn node(mut self, node: Arc<RaftNode<F>>) -> Self {
        self.node = Some(node);
        self
    }

    pub fn source(mut self, source: S) -> Self {
        self.source = Some(source);
        self
    }

    pub fn sink(mut self, sink: K) -> Self {
        self.sink = Some(sink);
        self
    }

    pub fn build(self) -> Result<Arc<RelayService<S, K, F>>, &'static str> {
        let node = self.node.ok_or("node is required")?;
        let source = self.source.ok_or("source is required")?;
        let sink = self.sink.ok_or("sink is required")?;

        Ok(Arc::new(RelayService::new(self.config, node, source, sink)))
    }
}

impl<S: MessageSource, K: RelaySink, F: Forwarder> Default for RelayServiceBuilder<S, K, F> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::MockSink;
    use crate::source::{ManualSource, SourceMessage};
    use std::time::Duration;
    use tempfile::TempDir;

    async fn create_test_node() -> (TempDir, Arc<RaftNode>) {
        let temp_dir = TempDir::new().unwrap();
        let config = crate::RaftNodeConfig::single_node(
            1,
            "http://localhost:19000".to_string(),
            temp_dir.path(),
        );
        let node = RaftNode::new(config).await.unwrap();
        node.initialize_cluster().await.unwrap();
        node.wait_for_leader(Duration::from_secs(5)).await;
        (temp_dir, Arc::new(node))
    }

    #[tokio::test]
    async fn test_relay_service_end_to_end() {
        let (_temp_dir, node) = create_test_node().await;
        let source = ManualSource::new("test-source");
        let sink = MockSink::new("test-sink");

        let config = RelayServiceConfig {
            consume_interval: Duration::from_millis(10),
            local_buffer_drain_interval: Duration::from_millis(10),
            ..Default::default()
        };

        // Clone source and sink before moving into service
        let source_handle = source.clone();
        let sink_handle = sink.clone();

        let service = RelayService::new(config, node.clone(), source, sink);
        let stats = service.stats();

        // Run the service in the background
        let handle = tokio::spawn(async move {
            let _ = Arc::new(service).run().await;
        });

        // Give service time to start
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Send a message through the source
        let msg = SourceMessage::new("test/type", vec![1, 2, 3, 4], "host-1");
        source_handle.push(msg).await.unwrap();

        // Wait for message to flow through (ingest -> buffer -> drain -> queue -> relay)
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Verify stats
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.messages_received, 1, "should receive 1 message");
        assert_eq!(snapshot.messages_enqueued, 1, "should enqueue 1 message");
        assert_eq!(snapshot.messages_relayed, 1, "should relay 1 message");

        // Verify sink received the message
        let relayed = sink_handle.messages().await;
        assert_eq!(relayed.len(), 1, "sink should have 1 message");
        assert_eq!(relayed[0].type_url, "test/type");

        // Clean up
        source_handle.close();
        handle.abort();
    }

    #[tokio::test]
    async fn test_relay_service_deduplication() {
        let (_temp_dir, node) = create_test_node().await;
        let source = ManualSource::new("test-source");
        let sink = MockSink::new("test-sink");

        let config = RelayServiceConfig {
            consume_interval: Duration::from_millis(10),
            local_buffer_drain_interval: Duration::from_millis(10),
            ..Default::default()
        };

        let source_handle = source.clone();
        let service = RelayService::new(config, node.clone(), source, sink);
        let stats = service.stats();

        let handle = tokio::spawn(async move {
            let _ = Arc::new(service).run().await;
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        // Send the same content twice (same payload = same content hash)
        let payload = vec![1, 2, 3, 4, 5];
        let msg1 = SourceMessage::new("test/type", payload.clone(), "host-1");
        let msg2 = SourceMessage::new("test/type", payload, "host-2"); // Same content, different host

        source_handle.push(msg1).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        source_handle.push(msg2).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.messages_received, 2, "should receive 2 messages");
        assert_eq!(
            snapshot.messages_enqueued, 1,
            "should enqueue only 1 (first)"
        );
        assert_eq!(snapshot.duplicates_rejected, 1, "should reject 1 duplicate");

        source_handle.close();
        handle.abort();
    }

    #[tokio::test]
    async fn test_relay_service_builder() {
        let (_temp_dir, node) = create_test_node().await;
        let source = ManualSource::new("test");
        let sink = MockSink::new("test");

        // Missing node
        let result = RelayServiceBuilder::<ManualSource, MockSink>::new()
            .source(source.clone())
            .sink(sink.clone())
            .build();
        assert!(result.is_err());

        // Missing source
        let result = RelayServiceBuilder::<ManualSource, MockSink>::new()
            .node(node.clone())
            .sink(sink.clone())
            .build();
        assert!(result.is_err());

        // Missing sink
        let result = RelayServiceBuilder::<ManualSource, MockSink>::new()
            .node(node.clone())
            .source(source.clone())
            .build();
        assert!(result.is_err());

        // Complete builder
        let result = RelayServiceBuilder::new()
            .node(node)
            .source(source)
            .sink(sink)
            .build();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_relay_service_shutdown() {
        let (_temp_dir, node) = create_test_node().await;
        let source = ManualSource::new("test-source");
        let sink = MockSink::new("test-sink");

        let service = Arc::new(RelayService::new(
            RelayServiceConfig::default(),
            node,
            source,
            sink,
        ));

        assert!(!service.is_shutdown());
        service.shutdown();
        assert!(service.is_shutdown());
    }
}
