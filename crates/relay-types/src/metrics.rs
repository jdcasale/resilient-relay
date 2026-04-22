//! Centralized metrics definitions for the resilient-relay service.
//!
//! This module provides:
//! - Metric name constants for consistent naming across the codebase
//! - Label key and value constants for consistent labeling
//! - Histogram bucket definitions for proper distribution tracking
//! - Helper functions for recording complex metrics
//!
//! # Naming Convention
//!
//! All metrics follow the pattern: `{component}_{entity}_{metric_type}`
//! - Components: `relay`, `raft`, `sink`, `source`
//! - Entities: `messages`, `command`, `rpc`, etc.
//! - Types: `total` (counter), `duration_seconds` (histogram), gauge names
//!
//! # Usage
//!
//! ```ignore
//! use resilient_relay_core::metrics::{names, labels, values};
//! use metrics::counter;
//!
//! counter!(
//!     names::RELAY_MESSAGES_RECEIVED_TOTAL,
//!     labels::TYPE_URL => type_url.clone()
//! ).increment(1);
//! ```

/// Metric name constants.
pub mod names {
    // ==================== RAFT Metrics ====================

    /// Counter for RAFT command operations (enqueue, ack, nack, etc.)
    pub const RAFT_COMMAND_TOTAL: &str = "raft_command_total";

    /// Histogram for RAFT command duration.
    pub const RAFT_COMMAND_DURATION_SECONDS: &str = "raft_command_duration_seconds";

    /// Counter for RAFT command errors.
    pub const RAFT_COMMAND_ERRORS_TOTAL: &str = "raft_command_errors_total";

    /// Counter for RAFT RPC operations (vote, append_entries, install_snapshot).
    pub const RAFT_RPC_TOTAL: &str = "raft_rpc_total";

    /// Histogram for RAFT RPC duration.
    pub const RAFT_RPC_DURATION_SECONDS: &str = "raft_rpc_duration_seconds";

    /// Counter for leader elections.
    pub const RAFT_LEADER_ELECTIONS_TOTAL: &str = "raft_leader_elections_total";

    /// Gauge for whether this node is the RAFT leader (1=leader, 0=follower).
    pub const RAFT_IS_LEADER: &str = "raft_is_leader";

    // ==================== Relay Metrics ====================

    /// Counter for messages received from source.
    pub const RELAY_MESSAGES_RECEIVED_TOTAL: &str = "relay_messages_received_total";

    /// Counter for messages successfully enqueued (after deduplication).
    pub const RELAY_MESSAGES_ENQUEUED_TOTAL: &str = "relay_messages_enqueued_total";

    /// Counter for messages rejected as duplicates.
    pub const RELAY_MESSAGES_DEDUPLICATED_TOTAL: &str = "relay_messages_deduplicated_total";

    /// Counter for messages successfully relayed to sink.
    pub const RELAY_MESSAGES_RELAYED_TOTAL: &str = "relay_messages_relayed_total";

    /// Counter for relay failures.
    pub const RELAY_FAILURES_TOTAL: &str = "relay_failures_total";

    /// Counter for ambiguous failures (timeout, connection reset).
    pub const RELAY_AMBIGUOUS_FAILURES_TOTAL: &str = "relay_ambiguous_failures_total";

    /// Counter for messages sent to dead letter queue.
    pub const RELAY_MESSAGES_DEAD_LETTERED_TOTAL: &str = "relay_messages_dead_lettered_total";

    /// Counter for messages dropped due to buffer overflow.
    pub const RELAY_MESSAGES_DROPPED_TOTAL: &str = "relay_messages_dropped_total";

    /// Counter for messages dropped from local buffer due to overflow (buffer full).
    pub const RELAY_BUFFER_OVERFLOW_TOTAL: &str = "relay_buffer_overflow_total";

    /// Counter for messages expired from local buffer (too old before drain).
    pub const RELAY_BUFFER_EXPIRED_TOTAL: &str = "relay_buffer_expired_total";

    /// Counter for messages successfully drained from local buffer to RAFT.
    pub const RELAY_BUFFER_DRAINED_TOTAL: &str = "relay_buffer_drained_total";

    /// Histogram for message payload sizes (bytes). Leader only.
    pub const RELAY_MESSAGE_SIZE_BYTES: &str = "relay_message_size_bytes";

    /// Histogram for ingest operation duration.
    pub const RELAY_INGEST_DURATION_SECONDS: &str = "relay_ingest_duration_seconds";

    /// Histogram for consume operation duration.
    pub const RELAY_CONSUME_DURATION_SECONDS: &str = "relay_consume_duration_seconds";

    /// Gauge for current queue depth (message count).
    pub const RELAY_QUEUE_DEPTH: &str = "relay_queue_depth";

    /// Gauge for current queue bytes (for deterministic memory tracking).
    pub const RELAY_QUEUE_BYTES: &str = "relay_queue_bytes";

    /// Gauge for current dead letter queue depth.
    pub const RELAY_DEAD_LETTER_DEPTH: &str = "relay_dead_letter_depth";

    /// Gauge for current buffer depth (messages waiting for leader).
    pub const RELAY_BUFFER_DEPTH: &str = "relay_buffer_depth";

    /// Counter for drain operations skipped due to RAFT queue backpressure.
    pub const RELAY_DRAIN_BACKPRESSURE_TOTAL: &str = "relay_drain_backpressure_total";

    // ==================== Sink Metrics ====================

    /// Counter for sink relay operations.
    pub const SINK_RELAY_TOTAL: &str = "sink_relay_total";

    /// Histogram for sink relay duration.
    pub const SINK_RELAY_DURATION_SECONDS: &str = "sink_relay_duration_seconds";

    /// Counter for sink relay errors.
    pub const SINK_RELAY_ERRORS_TOTAL: &str = "sink_relay_errors_total";

    // ==================== Source Metrics ====================

    /// Counter for messages generated by source.
    pub const SOURCE_MESSAGES_GENERATED_TOTAL: &str = "source_messages_generated_total";

    /// Counter for messages dropped by source due to backpressure (channel full).
    pub const SOURCE_MESSAGES_DROPPED_TOTAL: &str = "source_messages_dropped_total";

    /// Counter for messages filtered by partitioning.
    pub const SOURCE_MESSAGES_FILTERED_TOTAL: &str = "source_messages_filtered_total";

    // ==================== Storage Metrics ====================

    /// Histogram for state machine apply duration.
    pub const STORAGE_APPLY_DURATION_SECONDS: &str = "storage_apply_duration_seconds";

    /// Counter for snapshot operations.
    pub const STORAGE_SNAPSHOT_TOTAL: &str = "storage_snapshot_total";

    /// Histogram for snapshot build duration.
    pub const STORAGE_SNAPSHOT_DURATION_SECONDS: &str = "storage_snapshot_duration_seconds";

    // ==================== Build Info ====================

    /// Gauge for build information (always 1, carries version/commit labels).
    pub const RELAY_BUILD_INFO: &str = "relay_build_info";
}

/// Label key constants.
pub mod labels {
    /// Operation type (enqueue, ack, nack, vote, append_entries, etc.)
    pub const OPERATION: &str = "operation";

    /// Message type URL.
    pub const TYPE_URL: &str = "type_url";

    /// Outcome of an operation (success, failure).
    pub const OUTCOME: &str = "outcome";

    /// This node's ID.
    pub const NODE_ID: &str = "node_id";

    /// Peer node's ID.
    pub const PEER_ID: &str = "peer_id";

    /// Error type for failures.
    pub const ERROR_TYPE: &str = "error_type";

    /// Source host identifier.
    pub const SOURCE_HOST: &str = "source_host";

    /// Reason for an action (e.g., dead letter reason).
    pub const REASON: &str = "reason";

    /// Snapshot operation type (build, install).
    pub const SNAPSHOT_OP: &str = "snapshot_op";

    /// Version label for build info.
    pub const VERSION: &str = "version";

    /// Git commit label for build info.
    pub const COMMIT: &str = "commit";

    /// Filter outcome for partitioned source.
    pub const FILTER_OUTCOME: &str = "filter_outcome";
}

/// Label value constants.
pub mod values {
    // Outcomes
    pub const SUCCESS: &str = "success";
    pub const FAILURE: &str = "failure";

    // RAFT operations
    pub const ENQUEUE: &str = "enqueue";
    pub const ACK: &str = "ack";
    pub const NACK: &str = "nack";
    pub const FORCE_DEAD_LETTER: &str = "force_dead_letter";
    pub const REPORT_CAPABILITIES: &str = "report_capabilities";
    pub const UPDATE_TIME: &str = "update_time";

    // RAFT RPC operations
    pub const VOTE: &str = "vote";
    pub const APPEND_ENTRIES: &str = "append_entries";
    pub const INSTALL_SNAPSHOT: &str = "install_snapshot";
    pub const FORWARD_ENQUEUE: &str = "forward_enqueue";

    // Error types
    pub const TIMEOUT: &str = "timeout";
    pub const CONNECTION: &str = "connection";
    pub const REJECTED: &str = "rejected";
    pub const INTERNAL: &str = "internal";

    // Dead letter reasons
    pub const MAX_RETRIES: &str = "max_retries";
    pub const AMBIGUOUS_FAILURE: &str = "ambiguous_failure";

    // Snapshot operations
    pub const BUILD: &str = "build";
    pub const INSTALL: &str = "install";

    // Filter outcomes
    pub const CONSUMED: &str = "consumed";
    pub const FILTERED: &str = "filtered";
}

/// Default histogram buckets for duration metrics (in seconds).
///
/// Covers sub-millisecond to minute-scale operations.
pub const DURATION_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Histogram buckets for count metrics (queue depth, batch size, etc.).
pub const COUNT_BUCKETS: &[f64] = &[
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0,
];

/// Histogram buckets for message latency metrics (can have higher values).
pub const LATENCY_BUCKETS: &[f64] = &[
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// Histogram buckets for message size metrics (in bytes).
/// Covers 1KB to 10MB with log-scale distribution.
pub const MESSAGE_SIZE_BUCKETS: &[f64] = &[
    1024.0,       // 1 KB
    4096.0,       // 4 KB
    16384.0,      // 16 KB
    65536.0,      // 64 KB
    262144.0,     // 256 KB
    524288.0,     // 512 KB
    1048576.0,    // 1 MB
    2097152.0,    // 2 MB
    4194304.0,    // 4 MB
    10485760.0,   // 10 MB
];

// ==================== Helper Functions ====================

/// Record a RAFT RPC operation.
#[cfg(feature = "metrics")]
pub fn record_raft_rpc(operation: &str, peer_id: u64, duration_secs: f64, success: bool) {
    use metrics::{counter, histogram};

    let peer_label = peer_id.to_string();
    let outcome = if success {
        values::SUCCESS
    } else {
        values::FAILURE
    };

    counter!(
        names::RAFT_RPC_TOTAL,
        labels::OPERATION => operation.to_string(),
        labels::PEER_ID => peer_label.clone(),
        labels::OUTCOME => outcome.to_string()
    )
    .increment(1);

    histogram!(
        names::RAFT_RPC_DURATION_SECONDS,
        labels::OPERATION => operation.to_string(),
        labels::PEER_ID => peer_label
    )
    .record(duration_secs);
}

#[cfg(not(feature = "metrics"))]
pub fn record_raft_rpc(_operation: &str, _peer_id: u64, _duration_secs: f64, _success: bool) {}

/// Record a leader election event.
#[cfg(feature = "metrics")]
pub fn record_leader_election(node_id: u64, became_leader: bool) {
    use metrics::counter;

    let node_label = node_id.to_string();
    let outcome = if became_leader {
        values::SUCCESS
    } else {
        values::FAILURE
    };

    counter!(
        names::RAFT_LEADER_ELECTIONS_TOTAL,
        labels::NODE_ID => node_label,
        labels::OUTCOME => outcome.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_leader_election(_node_id: u64, _became_leader: bool) {}

/// Update the leader status gauge.
///
/// This should be called periodically to report whether this node is the leader.
/// Sets `raft_is_leader` to 1.0 if leader, 0.0 otherwise.
#[cfg(feature = "metrics")]
pub fn update_leader_gauge(node_id: u64, is_leader: bool) {
    use metrics::gauge;

    let node_label = node_id.to_string();
    gauge!(
        names::RAFT_IS_LEADER,
        labels::NODE_ID => node_label
    )
    .set(if is_leader { 1.0 } else { 0.0 });
}

#[cfg(not(feature = "metrics"))]
pub fn update_leader_gauge(_node_id: u64, _is_leader: bool) {}

/// Record a storage snapshot operation.
#[cfg(feature = "metrics")]
pub fn record_snapshot_operation(operation: &str, duration_secs: f64, success: bool) {
    use metrics::{counter, histogram};

    let outcome = if success {
        values::SUCCESS
    } else {
        values::FAILURE
    };

    counter!(
        names::STORAGE_SNAPSHOT_TOTAL,
        labels::SNAPSHOT_OP => operation.to_string(),
        labels::OUTCOME => outcome.to_string()
    )
    .increment(1);

    if success {
        histogram!(
            names::STORAGE_SNAPSHOT_DURATION_SECONDS,
            labels::SNAPSHOT_OP => operation.to_string()
        )
        .record(duration_secs);
    }
}

#[cfg(not(feature = "metrics"))]
pub fn record_snapshot_operation(_operation: &str, _duration_secs: f64, _success: bool) {}

/// Register build information as a gauge metric.
///
/// This creates a `relay_build_info` gauge with value 1.0 and labels
/// containing the version and commit hash. This is useful for tracking
/// deployments and correlating metrics with specific versions.
#[cfg(feature = "metrics")]
pub fn register_build_info(version: &str, commit: &str) {
    use metrics::gauge;

    gauge!(
        names::RELAY_BUILD_INFO,
        labels::VERSION => version.to_string(),
        labels::COMMIT => commit.to_string()
    )
    .set(1.0);
}

#[cfg(not(feature = "metrics"))]
pub fn register_build_info(_version: &str, _commit: &str) {}

/// Update queue depth gauges.
#[cfg(feature = "metrics")]
pub fn update_queue_gauges(pending: usize, dead_letter: usize, buffer: usize) {
    use metrics::gauge;

    gauge!(names::RELAY_QUEUE_DEPTH).set(pending as f64);
    gauge!(names::RELAY_DEAD_LETTER_DEPTH).set(dead_letter as f64);
    gauge!(names::RELAY_BUFFER_DEPTH).set(buffer as f64);
}

#[cfg(not(feature = "metrics"))]
pub fn update_queue_gauges(_pending: usize, _dead_letter: usize, _buffer: usize) {}

/// Record a relay failure with error type.
#[cfg(feature = "metrics")]
pub fn record_relay_failure(error_type: &str) {
    use metrics::counter;

    counter!(
        names::RELAY_FAILURES_TOTAL,
        labels::ERROR_TYPE => error_type.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_relay_failure(_error_type: &str) {}

/// Record a message being dead-lettered.
#[cfg(feature = "metrics")]
pub fn record_dead_letter(reason: &str) {
    use metrics::counter;

    counter!(
        names::RELAY_MESSAGES_DEAD_LETTERED_TOTAL,
        labels::REASON => reason.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_dead_letter(_reason: &str) {}

/// Record source message generation.
#[cfg(feature = "metrics")]
pub fn record_source_message(host_id: &str) {
    use metrics::counter;

    counter!(
        names::SOURCE_MESSAGES_GENERATED_TOTAL,
        labels::SOURCE_HOST => host_id.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_source_message(_host_id: &str) {}

/// Record source message dropped due to backpressure.
#[cfg(feature = "metrics")]
pub fn record_source_message_dropped(host_id: &str) {
    use metrics::counter;

    counter!(
        names::SOURCE_MESSAGES_DROPPED_TOTAL,
        labels::SOURCE_HOST => host_id.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_source_message_dropped(_host_id: &str) {}

/// Record partition filter decision.
#[cfg(feature = "metrics")]
pub fn record_partition_filter(consumed: bool) {
    use metrics::counter;

    let outcome = if consumed {
        values::CONSUMED
    } else {
        values::FILTERED
    };

    counter!(
        names::SOURCE_MESSAGES_FILTERED_TOTAL,
        labels::FILTER_OUTCOME => outcome.to_string()
    )
    .increment(1);
}

#[cfg(not(feature = "metrics"))]
pub fn record_partition_filter(_consumed: bool) {}

/// Update local buffer metrics (overflow, expired, drained counts).
///
/// This should be called periodically to export buffer health metrics.
/// These are critical for detecting data loss.
#[cfg(feature = "metrics")]
pub fn update_buffer_metrics(overflow: u64, expired: u64, drained: u64, depth: usize) {
    use metrics::{counter, gauge};

    // These are cumulative counters, so we set them as absolute values
    // The counter! macro with absolute() sets the counter to this value
    counter!(names::RELAY_BUFFER_OVERFLOW_TOTAL).absolute(overflow);
    counter!(names::RELAY_BUFFER_EXPIRED_TOTAL).absolute(expired);
    counter!(names::RELAY_BUFFER_DRAINED_TOTAL).absolute(drained);
    gauge!(names::RELAY_BUFFER_DEPTH).set(depth as f64);
}

#[cfg(not(feature = "metrics"))]
pub fn update_buffer_metrics(_overflow: u64, _expired: u64, _drained: u64, _depth: usize) {}

/// Record a message size for histogram tracking (leader only).
#[cfg(feature = "metrics")]
pub fn record_message_size(size_bytes: usize) {
    use metrics::histogram;

    histogram!(names::RELAY_MESSAGE_SIZE_BYTES).record(size_bytes as f64);
}

#[cfg(not(feature = "metrics"))]
pub fn record_message_size(_size_bytes: usize) {}
