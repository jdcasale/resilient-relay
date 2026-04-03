//! Exactly-once tracking sink for end-to-end delivery verification.
//!
//! This sink tracks every message received by content hash, detecting:
//! - Duplicates: same content hash received more than once
//! - Gaps: messages that were never delivered
//!
//! Used by simulation tests to verify exactly-once delivery guarantees
//! across leader failover, rolling restarts, and other failure scenarios.

use async_trait::async_trait;
use resilient_relay_core::sink::{BatchRelayResult, RelaySink, RelayResult, SequencedMessage, SinkError};
use resilient_relay_proto::RelayMessage;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A message delivery record.
#[derive(Debug, Clone)]
pub struct DeliveryRecord {
    /// The content hash (hex string for easy comparison).
    pub content_hash: String,
    /// How many times this message was delivered.
    pub delivery_count: u32,
    /// The sequence IDs that delivered this message.
    pub sequence_ids: Vec<u64>,
}

/// Statistics about message delivery.
#[derive(Debug, Clone, Default)]
pub struct DeliveryStats {
    /// Total messages received (including duplicates).
    pub total_received: u64,
    /// Unique messages (by content hash).
    pub unique_messages: u64,
    /// Duplicate deliveries (same content hash received again).
    pub duplicate_count: u64,
    /// Messages delivered exactly once.
    pub delivered_exactly_once: u64,
    /// Messages delivered more than once.
    pub delivered_multiple_times: u64,
}

/// Internal state for tracking deliveries.
struct TrackingState {
    /// Map from content hash to delivery count.
    deliveries: HashMap<String, DeliveryRecord>,
    /// Set of all content hashes ever injected (for gap detection).
    expected_hashes: HashSet<String>,
}

impl TrackingState {
    fn new() -> Self {
        Self {
            deliveries: HashMap::new(),
            expected_hashes: HashSet::new(),
        }
    }
}

/// A sink that tracks every message delivery for exactly-once verification.
///
/// Thread-safe and can be cloned - all clones share the same tracking state.
#[derive(Clone)]
pub struct ExactlyOnceTrackingSink {
    name: String,
    state: Arc<RwLock<TrackingState>>,
    total_received: Arc<AtomicU64>,
    total_duplicates: Arc<AtomicU64>,
}

impl ExactlyOnceTrackingSink {
    /// Create a new tracking sink.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            state: Arc::new(RwLock::new(TrackingState::new())),
            total_received: Arc::new(AtomicU64::new(0)),
            total_duplicates: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Register a content hash as expected (for gap detection).
    ///
    /// Call this for every message injected into the system.
    pub fn expect_message(&self, content_hash: &[u8]) {
        let hash_hex = hex::encode(content_hash);
        let mut state = self.state.write();
        state.expected_hashes.insert(hash_hex);
    }

    /// Record a message delivery.
    fn record_delivery(&self, message: &RelayMessage, sequence_id: Option<u64>) {
        let hash_hex = hex::encode(&message.content_hash);
        self.total_received.fetch_add(1, Ordering::Relaxed);

        let mut state = self.state.write();

        let record = state.deliveries.entry(hash_hex.clone()).or_insert_with(|| {
            DeliveryRecord {
                content_hash: hash_hex,
                delivery_count: 0,
                sequence_ids: Vec::new(),
            }
        });

        if record.delivery_count > 0 {
            // This is a duplicate delivery
            self.total_duplicates.fetch_add(1, Ordering::Relaxed);
        }

        record.delivery_count += 1;
        if let Some(seq) = sequence_id {
            record.sequence_ids.push(seq);
        }
    }

    /// Get delivery statistics.
    pub fn stats(&self) -> DeliveryStats {
        let state = self.state.read();
        let total_received = self.total_received.load(Ordering::Relaxed);
        let duplicate_count = self.total_duplicates.load(Ordering::Relaxed);
        let unique_messages = state.deliveries.len() as u64;

        let mut delivered_exactly_once = 0u64;
        let mut delivered_multiple_times = 0u64;

        for record in state.deliveries.values() {
            if record.delivery_count == 1 {
                delivered_exactly_once += 1;
            } else if record.delivery_count > 1 {
                delivered_multiple_times += 1;
            }
        }

        DeliveryStats {
            total_received,
            unique_messages,
            duplicate_count,
            delivered_exactly_once,
            delivered_multiple_times,
        }
    }

    /// Get all delivered content hashes.
    pub fn delivered_hashes(&self) -> HashSet<String> {
        self.state.read().deliveries.keys().cloned().collect()
    }

    /// Get all expected content hashes (messages that were injected).
    pub fn expected_hashes(&self) -> HashSet<String> {
        self.state.read().expected_hashes.clone()
    }

    /// Get messages that were expected but never delivered (gaps).
    pub fn missing_messages(&self) -> Vec<String> {
        let state = self.state.read();
        state
            .expected_hashes
            .iter()
            .filter(|hash| !state.deliveries.contains_key(*hash))
            .cloned()
            .collect()
    }

    /// Get messages that were delivered more than once (duplicates).
    pub fn duplicate_messages(&self) -> Vec<DeliveryRecord> {
        self.state
            .read()
            .deliveries
            .values()
            .filter(|r| r.delivery_count > 1)
            .cloned()
            .collect()
    }

    /// Verify exactly-once delivery.
    ///
    /// Returns Ok(()) if all expected messages were delivered exactly once.
    /// Returns Err with details if there are gaps or duplicates.
    pub fn verify_exactly_once(&self) -> Result<DeliveryStats, String> {
        let stats = self.stats();
        let missing = self.missing_messages();
        let duplicates = self.duplicate_messages();

        if missing.is_empty() && duplicates.is_empty() {
            return Ok(stats);
        }

        let mut errors = Vec::new();

        if !missing.is_empty() {
            errors.push(format!(
                "MESSAGE LOSS: {} messages were expected but never delivered. First 10: {:?}",
                missing.len(),
                missing.iter().take(10).collect::<Vec<_>>()
            ));
        }

        if !duplicates.is_empty() {
            let dup_details: Vec<_> = duplicates
                .iter()
                .take(10)
                .map(|r| format!("{}(x{})", &r.content_hash[..16], r.delivery_count))
                .collect();
            errors.push(format!(
                "DUPLICATE DELIVERY: {} messages were delivered more than once. First 10: {:?}",
                duplicates.len(),
                dup_details
            ));
        }

        Err(format!(
            "Exactly-once verification FAILED:\n  Stats: {:?}\n  {}",
            stats,
            errors.join("\n  ")
        ))
    }

    /// Clear all tracking state (for reuse between tests).
    pub fn clear(&self) {
        let mut state = self.state.write();
        state.deliveries.clear();
        state.expected_hashes.clear();
        self.total_received.store(0, Ordering::Relaxed);
        self.total_duplicates.store(0, Ordering::Relaxed);
    }
}

#[async_trait]
impl RelaySink for ExactlyOnceTrackingSink {
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError> {
        self.record_delivery(&message, None);
        Ok(RelayResult::success())
    }

    async fn relay_batch(&self, messages: Vec<RelayMessage>) -> Result<BatchRelayResult, SinkError> {
        let count = messages.len() as u32;
        for msg in messages {
            self.record_delivery(&msg, None);
        }
        Ok(BatchRelayResult::all_success(count))
    }

    async fn transactional_relay(
        &self,
        messages: Vec<SequencedMessage>,
    ) -> Result<resilient_relay_core::sink_txn::CommitResult, SinkError> {
        use resilient_relay_core::sink_txn::CommitResult;

        let count = messages.len() as u64;

        for msg in messages {
            self.record_delivery(&msg.message, Some(msg.sequence_id));
        }

        Ok(CommitResult::Committed { message_count: count })
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn is_healthy(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_message(content: &[u8]) -> RelayMessage {
        let hash = resilient_relay_core::ContentHash::compute("test/type", content);
        RelayMessage {
            type_url: "test/type".to_string(),
            payload: Some(prost_types::Any {
                type_url: "test/type".to_string(),
                value: content.to_vec(),
            }),
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash.to_vec(),
            source_host: "host-1".to_string(),
        }
    }

    #[tokio::test]
    async fn test_tracking_sink_records_deliveries() {
        let sink = ExactlyOnceTrackingSink::new("test");

        let msg1 = make_message(b"message-1");
        let msg2 = make_message(b"message-2");

        sink.relay(msg1).await.unwrap();
        sink.relay(msg2).await.unwrap();

        let stats = sink.stats();
        assert_eq!(stats.total_received, 2);
        assert_eq!(stats.unique_messages, 2);
        assert_eq!(stats.duplicate_count, 0);
        assert_eq!(stats.delivered_exactly_once, 2);
    }

    #[tokio::test]
    async fn test_tracking_sink_detects_duplicates() {
        let sink = ExactlyOnceTrackingSink::new("test");

        let msg = make_message(b"same-content");

        // Deliver same message twice
        sink.relay(msg.clone()).await.unwrap();
        sink.relay(msg).await.unwrap();

        let stats = sink.stats();
        assert_eq!(stats.total_received, 2);
        assert_eq!(stats.unique_messages, 1);
        assert_eq!(stats.duplicate_count, 1);
        assert_eq!(stats.delivered_exactly_once, 0);
        assert_eq!(stats.delivered_multiple_times, 1);
    }

    #[tokio::test]
    async fn test_tracking_sink_detects_missing() {
        let sink = ExactlyOnceTrackingSink::new("test");

        // Expect 3 messages
        let msg1 = make_message(b"message-1");
        let msg2 = make_message(b"message-2");
        let msg3 = make_message(b"message-3");

        sink.expect_message(&msg1.content_hash);
        sink.expect_message(&msg2.content_hash);
        sink.expect_message(&msg3.content_hash);

        // Only deliver 2
        sink.relay(msg1).await.unwrap();
        sink.relay(msg3).await.unwrap();

        let missing = sink.missing_messages();
        assert_eq!(missing.len(), 1);

        let result = sink.verify_exactly_once();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("MESSAGE LOSS"));
    }

    #[tokio::test]
    async fn test_tracking_sink_verify_exactly_once_success() {
        let sink = ExactlyOnceTrackingSink::new("test");

        let msg1 = make_message(b"message-1");
        let msg2 = make_message(b"message-2");

        sink.expect_message(&msg1.content_hash);
        sink.expect_message(&msg2.content_hash);

        sink.relay(msg1).await.unwrap();
        sink.relay(msg2).await.unwrap();

        let result = sink.verify_exactly_once();
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_tracking_sink_batch_relay() {
        let sink = ExactlyOnceTrackingSink::new("test");

        let messages: Vec<_> = (0..5)
            .map(|i| make_message(format!("batch-msg-{}", i).as_bytes()))
            .collect();

        let result = sink.relay_batch(messages).await.unwrap();
        assert!(result.all_success);
        assert_eq!(result.success_count, 5);

        let stats = sink.stats();
        assert_eq!(stats.total_received, 5);
        assert_eq!(stats.unique_messages, 5);
    }

    #[tokio::test]
    async fn test_tracking_sink_transactional_relay() {
        use resilient_relay_core::sink_txn::CommitResult;

        let sink = ExactlyOnceTrackingSink::new("test");

        let messages: Vec<_> = (0..3)
            .map(|i| SequencedMessage {
                sequence_id: i + 1,
                message: make_message(format!("seq-msg-{}", i).as_bytes()),
            })
            .collect();

        let result = sink.transactional_relay(messages).await.unwrap();
        match result {
            CommitResult::Committed { message_count } => {
                assert_eq!(message_count, 3);
            }
            _ => panic!("expected Committed"),
        }

        let stats = sink.stats();
        assert_eq!(stats.total_received, 3);
    }

    #[tokio::test]
    async fn test_tracking_sink_clone_shares_state() {
        let sink = ExactlyOnceTrackingSink::new("test");
        let sink_clone = sink.clone();

        let msg = make_message(b"shared-message");
        sink.relay(msg.clone()).await.unwrap();

        // Clone should see the delivery
        let stats = sink_clone.stats();
        assert_eq!(stats.total_received, 1);

        // Deliver via clone should be seen by original
        sink_clone.relay(msg).await.unwrap();
        let stats = sink.stats();
        assert_eq!(stats.total_received, 2);
        assert_eq!(stats.duplicate_count, 1);
    }

    #[tokio::test]
    async fn test_tracking_sink_clear() {
        let sink = ExactlyOnceTrackingSink::new("test");

        sink.relay(make_message(b"msg")).await.unwrap();
        assert_eq!(sink.stats().total_received, 1);

        sink.clear();

        let stats = sink.stats();
        assert_eq!(stats.total_received, 0);
        assert_eq!(stats.unique_messages, 0);
    }
}
