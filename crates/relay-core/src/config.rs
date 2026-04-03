//! Configuration types for the relay service.

use serde::{Deserialize, Serialize};
use std::time::Duration;

// =============================================================================
// Local Buffer Configuration
// =============================================================================

/// Configuration for the local message buffer (before RAFT).
///
/// Each node buffers messages locally before committing to RAFT.
/// This provides fault tolerance during leader failover.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalBufferConfig {
    /// Maximum messages to buffer locally per node.
    /// When exceeded, oldest messages are dropped (ring buffer semantics).
    pub max_messages: usize,

    /// Buffer type: "memory" (default) or "disk".
    /// Use "disk" for low-memory deployments with high message volumes.
    pub buffer_type: String,

    /// Path for disk buffer storage (only used when buffer_type is "disk").
    pub buffer_path: Option<std::path::PathBuf>,

    /// Interval for the leader to drain local buffer to RAFT (milliseconds).
    pub drain_interval_ms: u64,

    /// Maximum messages to drain from local buffer per batch.
    /// These are batched into a single RAFT command for efficiency.
    pub drain_batch_size: usize,

    /// Target batch size in bytes for RAFT drain batches.
    /// Set to 0 to use count-based batching (drain_batch_size) instead.
    pub drain_batch_bytes: usize,
}

impl Default for LocalBufferConfig {
    fn default() -> Self {
        Self {
            max_messages: 10_000_000,
            buffer_type: "disk".to_string(),
            buffer_path: None,
            drain_interval_ms: 5,
            drain_batch_size: 500,
            drain_batch_bytes: 1024 * 1024, // 1 MB
        }
    }
}

impl LocalBufferConfig {
    pub fn drain_interval(&self) -> Duration {
        Duration::from_millis(self.drain_interval_ms)
    }
}

// =============================================================================
// RAFT Queue Configuration
// =============================================================================

/// Configuration for the RAFT-replicated queue.
///
/// This controls the in-memory queue state that's replicated across nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftQueueConfig {
    /// Maximum bytes of pending messages (deterministic memory bound).
    pub max_pending_bytes: usize,

    /// Maximum number of retry attempts before dead-lettering.
    pub max_retries: u32,

    /// How long to keep dedup hashes (in seconds).
    pub dedup_window_secs: u64,

    /// Maximum size of the dedup set.
    pub max_dedup_entries: usize,

    /// How long to wait for a partitioned leader to rejoin and report
    /// the outcome of an in-flight message (in seconds).
    ///
    /// After this timeout, in-doubt messages are dead-lettered as ambiguous.
    /// Should be longer than typical partition healing time.
    pub in_doubt_timeout_secs: u64,
}

impl Default for RaftQueueConfig {
    fn default() -> Self {
        Self {
            max_pending_bytes: 512 * 1024 * 1024, // 512 MB
            max_retries: 3,
            dedup_window_secs: 3600, // 1 hour
            max_dedup_entries: 1_000_000,
            in_doubt_timeout_secs: 30, // 30 seconds
        }
    }
}

// =============================================================================
// Sink Configuration
// =============================================================================

/// Configuration for relaying messages to the sink.
///
/// Controls batching, adaptive sizing, and connection settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    /// Target service endpoint URL.
    pub target: String,

    /// Path to file containing bearer token for authentication.
    pub token_file: Option<std::path::PathBuf>,

    /// Interval for consuming messages from RAFT queue (milliseconds).
    pub consume_interval_ms: u64,

    /// Maximum messages to relay per batch (count-based fallback).
    pub batch_size: usize,

    /// Target batch size in bytes for relay-to-sink batches.
    /// Set to 0 to use count-based batching (batch_size) instead.
    pub target_batch_bytes: usize,

    /// Minimum batch size in bytes (floor for adaptive sizing).
    pub min_batch_bytes: usize,

    /// Maximum batch size in bytes (ceiling for adaptive sizing).
    pub max_batch_bytes: usize,

    /// Maximum number of messages per batch (safety cap).
    /// Prevents excessively large gRPC messages.
    pub max_batch_count: usize,

    /// Enable adaptive batch sizing.
    /// When enabled, batch size is dynamically adjusted based on observed latency and throughput.
    pub adaptive_batching: bool,
}

impl Default for SinkConfig {
    fn default() -> Self {
        Self {
            target: "http://localhost:8080".to_string(),
            token_file: None,
            consume_interval_ms: 10,
            batch_size: 100,
            target_batch_bytes: 1024 * 1024,      // 1 MB
            min_batch_bytes: 64 * 1024,           // 64 KB
            max_batch_bytes: 16 * 1024 * 1024,    // 16 MB
            max_batch_count: 1000,
            adaptive_batching: false,
        }
    }
}

impl SinkConfig {
    pub fn consume_interval(&self) -> Duration {
        Duration::from_millis(self.consume_interval_ms)
    }
}

// =============================================================================
// Legacy Compatibility (for internal use)
// =============================================================================

/// Configuration for the queue (used internally by QueueState).
/// This is derived from RaftQueueConfig.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfig {
    /// Maximum bytes of pending messages (deterministic memory bound).
    #[serde(default = "default_max_pending_bytes")]
    pub max_pending_bytes: usize,
    pub max_retries: u32,
    pub dedup_window_secs: u64,
    pub max_dedup_entries: usize,
    /// How long to wait for a partitioned leader to report outcome (seconds).
    #[serde(default = "default_in_doubt_timeout_secs")]
    pub in_doubt_timeout_secs: u64,
}

fn default_max_pending_bytes() -> usize {
    512 * 1024 * 1024 // 512 MB
}

fn default_in_doubt_timeout_secs() -> u64 {
    30 // 30 seconds
}

impl Default for QueueConfig {
    fn default() -> Self {
        let raft = RaftQueueConfig::default();
        Self::from(raft)
    }
}

impl From<RaftQueueConfig> for QueueConfig {
    fn from(cfg: RaftQueueConfig) -> Self {
        Self {
            max_pending_bytes: cfg.max_pending_bytes,
            max_retries: cfg.max_retries,
            dedup_window_secs: cfg.dedup_window_secs,
            max_dedup_entries: cfg.max_dedup_entries,
            in_doubt_timeout_secs: cfg.in_doubt_timeout_secs,
        }
    }
}

/// Combined relay service configuration (used internally).
/// Built from the structured configs.
#[derive(Debug, Clone)]
pub struct RelayServiceConfig {
    pub source_environment: String,
    pub time_update_interval: Duration,

    // From LocalBufferConfig
    pub local_buffer_max_messages: usize,
    pub local_buffer_drain_interval: Duration,
    pub local_buffer_drain_batch_size: usize,
    pub local_buffer_drain_batch_bytes: usize,
    pub buffer_type: String,
    pub buffer_path: Option<std::path::PathBuf>,

    // From SinkConfig
    pub consume_interval: Duration,
    pub batch_size: usize,
    pub target_batch_bytes: usize,
    pub min_batch_bytes: usize,
    pub max_batch_bytes: usize,
    pub max_batch_count: usize,
    pub adaptive_batching: bool,

    /// How long followers wait before forwarding messages to the leader (seconds).
    /// This gives the leader time to commit common messages from its own buffer.
    /// Set to 0 for testing with simulated time.
    pub follower_forward_lag_secs: i64,
}

impl RelayServiceConfig {
    pub fn new(
        source_environment: String,
        local_buffer: &LocalBufferConfig,
        sink: &SinkConfig,
    ) -> Self {
        Self {
            source_environment,
            time_update_interval: Duration::from_secs(60),
            // Local buffer
            local_buffer_max_messages: local_buffer.max_messages,
            local_buffer_drain_interval: local_buffer.drain_interval(),
            local_buffer_drain_batch_size: local_buffer.drain_batch_size,
            local_buffer_drain_batch_bytes: local_buffer.drain_batch_bytes,
            buffer_type: local_buffer.buffer_type.clone(),
            buffer_path: local_buffer.buffer_path.clone(),
            // Sink
            consume_interval: sink.consume_interval(),
            batch_size: sink.batch_size,
            target_batch_bytes: sink.target_batch_bytes,
            min_batch_bytes: sink.min_batch_bytes,
            max_batch_bytes: sink.max_batch_bytes,
            max_batch_count: sink.max_batch_count,
            adaptive_batching: sink.adaptive_batching,
            // Default 3 seconds for production
            follower_forward_lag_secs: 3,
        }
    }
}

impl Default for RelayServiceConfig {
    fn default() -> Self {
        Self::new(
            "default".to_string(),
            &LocalBufferConfig::default(),
            &SinkConfig::default(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_buffer_config_defaults() {
        let config = LocalBufferConfig::default();
        assert_eq!(config.max_messages, 10_000_000);
        assert_eq!(config.buffer_type, "disk");
        assert_eq!(config.drain_interval_ms, 5);
        assert_eq!(config.drain_batch_size, 500);
        assert_eq!(config.drain_batch_bytes, 1024 * 1024);
    }

    #[test]
    fn test_raft_queue_config_defaults() {
        let config = RaftQueueConfig::default();
        assert_eq!(config.max_pending_bytes, 512 * 1024 * 1024);
        assert_eq!(config.max_retries, 3);
        assert_eq!(config.dedup_window_secs, 3600);
        assert_eq!(config.max_dedup_entries, 1_000_000);
    }

    #[test]
    fn test_sink_config_defaults() {
        let config = SinkConfig::default();
        assert_eq!(config.target, "http://localhost:8080");
        assert_eq!(config.consume_interval_ms, 10);
        assert_eq!(config.batch_size, 100);
        assert_eq!(config.target_batch_bytes, 1024 * 1024);
        assert_eq!(config.max_batch_count, 1000);
        assert!(!config.adaptive_batching);
    }

    #[test]
    fn test_queue_config_from_raft_queue() {
        let raft = RaftQueueConfig {
            max_pending_bytes: 256 * 1024 * 1024,
            max_retries: 5,
            dedup_window_secs: 7200,
            max_dedup_entries: 500_000,
            in_doubt_timeout_secs: 30,
        };
        let queue: QueueConfig = raft.into();
        assert_eq!(queue.max_pending_bytes, 256 * 1024 * 1024);
        assert_eq!(queue.max_retries, 5);
        assert_eq!(queue.in_doubt_timeout_secs, 30);
    }

    #[test]
    fn test_relay_service_config_from_structured() {
        let local_buffer = LocalBufferConfig {
            max_messages: 20_000,
            drain_interval_ms: 10,
            ..Default::default()
        };
        let sink = SinkConfig {
            adaptive_batching: true,
            max_batch_count: 500,
            ..Default::default()
        };
        let config = RelayServiceConfig::new("test".to_string(), &local_buffer, &sink);

        assert_eq!(config.source_environment, "test");
        assert_eq!(config.local_buffer_max_messages, 20_000);
        assert_eq!(config.local_buffer_drain_interval, Duration::from_millis(10));
        assert!(config.adaptive_batching);
        assert_eq!(config.max_batch_count, 500);
    }
}
