//! Statistics types for the relay service.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

/// Statistics about the queue.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueueStats {
    /// Number of pending messages.
    pub pending_count: u64,

    /// Total bytes of pending messages.
    #[serde(default)]
    pub pending_bytes: u64,

    /// Number of dead-lettered messages.
    pub dead_letter_count: u64,

    /// Total messages successfully relayed.
    pub total_relayed: u64,

    /// Total duplicate messages rejected.
    pub total_deduplicated: u64,

    /// Total messages enqueued.
    pub total_enqueued: u64,
}

/// Statistics for the relay service.
#[derive(Debug, Default)]
pub struct RelayServiceStats {
    /// Messages received from source.
    pub messages_received: AtomicU64,

    /// Messages successfully enqueued (after dedup).
    pub messages_enqueued: AtomicU64,

    /// Messages rejected as duplicates.
    pub duplicates_rejected: AtomicU64,

    /// Messages successfully relayed.
    pub messages_relayed: AtomicU64,

    /// Messages that failed to relay.
    pub relay_failures: AtomicU64,

    /// Messages currently buffered (waiting for leader).
    pub messages_buffered: AtomicU64,

    /// Messages dropped because buffer was full.
    pub messages_dropped: AtomicU64,
}

impl RelayServiceStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> RelayServiceStatsSnapshot {
        RelayServiceStatsSnapshot {
            messages_received: self.messages_received.load(Ordering::Relaxed),
            messages_enqueued: self.messages_enqueued.load(Ordering::Relaxed),
            duplicates_rejected: self.duplicates_rejected.load(Ordering::Relaxed),
            messages_relayed: self.messages_relayed.load(Ordering::Relaxed),
            relay_failures: self.relay_failures.load(Ordering::Relaxed),
            messages_buffered: self.messages_buffered.load(Ordering::Relaxed),
            messages_dropped: self.messages_dropped.load(Ordering::Relaxed),
        }
    }
}

/// Snapshot of relay service statistics.
#[derive(Debug, Clone, Default)]
pub struct RelayServiceStatsSnapshot {
    pub messages_received: u64,
    pub messages_enqueued: u64,
    pub duplicates_rejected: u64,
    pub messages_relayed: u64,
    pub relay_failures: u64,
    pub messages_buffered: u64,
    pub messages_dropped: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stats_new() {
        let stats = RelayServiceStats::new();
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.messages_received, 0);
        assert_eq!(snapshot.messages_enqueued, 0);
    }

    #[test]
    fn test_stats_snapshot() {
        let stats = RelayServiceStats::new();
        stats.messages_received.fetch_add(10, Ordering::Relaxed);
        stats.messages_enqueued.fetch_add(8, Ordering::Relaxed);
        stats.duplicates_rejected.fetch_add(2, Ordering::Relaxed);
        stats.messages_relayed.fetch_add(5, Ordering::Relaxed);
        stats.relay_failures.fetch_add(3, Ordering::Relaxed);
        stats.messages_buffered.store(1, Ordering::Relaxed);
        stats.messages_dropped.fetch_add(1, Ordering::Relaxed);

        let snapshot = stats.snapshot();
        assert_eq!(snapshot.messages_received, 10);
        assert_eq!(snapshot.messages_enqueued, 8);
        assert_eq!(snapshot.duplicates_rejected, 2);
        assert_eq!(snapshot.messages_relayed, 5);
        assert_eq!(snapshot.relay_failures, 3);
        assert_eq!(snapshot.messages_buffered, 1);
        assert_eq!(snapshot.messages_dropped, 1);
    }

    #[test]
    fn test_snapshot_default() {
        let snapshot = RelayServiceStatsSnapshot::default();
        assert_eq!(snapshot.messages_received, 0);
        assert_eq!(snapshot.messages_enqueued, 0);
        assert_eq!(snapshot.duplicates_rejected, 0);
    }
}
