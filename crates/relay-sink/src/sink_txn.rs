//! Transactional sink abstraction for exactly-once delivery.
//!
//! This module provides a single-phase transactional sink with idempotent commits.
//! Exactly-once semantics are achieved via sequence-range-based transaction IDs.
//!
//! # The Problem
//!
//! Standard at-least-once delivery can cause duplicates when:
//! - Network failures cause retries
//! - Leader failover replays uncommitted messages
//! - Batching logic changes cause different message groupings
//!
//! The last case is particularly insidious: if you batch sequences 1-100, commit,
//! then someone changes the batching to be smaller and you retry with 1-50,
//! you might double-commit those 50 messages if the sink doesn't know they
//! were part of the original 1-100 transaction.
//!
//! # The Solution
//!
//! Transaction IDs are `(start_seq, end_seq)` tuples that identify the exact
//! message range. The sink tracks committed ranges and can:
//! - Accept new ranges (not yet committed)
//! - Idempotently accept exact re-commits (same start/end)
//! - Reject partial overlaps (different boundaries intersecting committed ranges)
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                     TransactionalSink                           │
//! │  ┌─────────────────────┐    ┌─────────────────────────────┐   │
//! │  │   SinkDelegate      │    │     TransactionLog          │   │
//! │  │ (writes to Kafka,   │    │ (tracks committed ranges    │   │
//! │  │  S3, HTTP, etc.)    │    │  in Postgres, Redis, etc.)  │   │
//! │  └─────────────────────┘    └─────────────────────────────┘   │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! The `SinkDelegate` is stateless - it just writes messages.
//! The `TransactionLog` tracks what's been committed.
//! The `TransactionalSink` coordinates the two for exactly-once semantics.

use async_trait::async_trait;
use std::fmt;
use std::sync::Arc;

use crate::sink::{SequencedMessage, SinkError};

/// A transaction identifier based on sequence number range.
///
/// This design prevents partial double-commits when batching logic changes.
/// If you commit sequences 1-100, then try to commit 1-50, the sink detects
/// the overlap and rejects it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TransactionId {
    /// First sequence number in this transaction (inclusive).
    pub start_seq: u64,
    /// Last sequence number in this transaction (inclusive).
    pub end_seq: u64,
}

impl TransactionId {
    /// Create a new transaction ID for the given sequence range.
    pub fn new(start_seq: u64, end_seq: u64) -> Self {
        debug_assert!(
            start_seq <= end_seq,
            "start_seq must be <= end_seq"
        );
        Self { start_seq, end_seq }
    }

    /// Create from a batch of sequenced messages.
    pub fn from_messages(messages: &[SequencedMessage]) -> Option<Self> {
        if messages.is_empty() {
            return None;
        }
        let start = messages.iter().map(|m| m.sequence_id).min().unwrap();
        let end = messages.iter().map(|m| m.sequence_id).max().unwrap();
        Some(Self::new(start, end))
    }

    /// Check if this transaction overlaps with another.
    pub fn overlaps(&self, other: &TransactionId) -> bool {
        self.start_seq <= other.end_seq && other.start_seq <= self.end_seq
    }

    /// Check if this is an exact match with another transaction.
    pub fn is_exact_match(&self, other: &TransactionId) -> bool {
        self.start_seq == other.start_seq && self.end_seq == other.end_seq
    }

    /// Number of messages in this transaction.
    pub fn message_count(&self) -> u64 {
        self.end_seq - self.start_seq + 1
    }
}

impl fmt::Display for TransactionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "txn[{}-{}]", self.start_seq, self.end_seq)
    }
}

/// Status of a commit check against the transaction log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitStatus {
    /// This range has not been committed - proceed with commit.
    NotCommitted,

    /// This exact range was already committed - idempotent success.
    ExactMatch,

    /// This range partially overlaps with committed ranges.
    /// This indicates a batching mismatch - reject the transaction.
    PartialOverlap {
        /// The committed ranges that overlap with the requested range.
        overlapping_ranges: Vec<TransactionId>,
    },
}

/// Result of a commit operation.
#[derive(Debug, Clone)]
pub enum CommitResult {
    /// Transaction committed successfully.
    Committed {
        /// Number of messages committed.
        message_count: u64,
    },

    /// Transaction was already committed (idempotent success).
    /// This is a success case - the messages were delivered exactly once.
    AlreadyCommitted,

    /// Transaction conflicts with committed ranges.
    /// This indicates a batching logic mismatch - the relay should NOT retry
    /// with the same messages, as some may have already been delivered.
    ConflictDetected {
        /// Human-readable reason for the conflict.
        reason: String,
        /// The committed ranges that conflict.
        conflicting_ranges: Vec<TransactionId>,
    },

    /// Transaction rejected for other reasons (e.g., validation failure).
    Rejected {
        /// Reason for rejection.
        reason: String,
    },
}

impl CommitResult {
    /// Returns true if this represents a successful commit (including idempotent).
    pub fn is_success(&self) -> bool {
        matches!(self, CommitResult::Committed { .. } | CommitResult::AlreadyCommitted)
    }

    /// Returns true if this is a conflict that should NOT be retried.
    pub fn is_conflict(&self) -> bool {
        matches!(self, CommitResult::ConflictDetected { .. })
    }
}

/// Error type for transaction log operations.
#[derive(Debug, Clone)]
pub enum TransactionLogError {
    /// Storage backend is unavailable.
    Unavailable(String),
    /// Storage operation failed.
    StorageError(String),
    /// Consistency check failed.
    ConsistencyError(String),
}

impl std::fmt::Display for TransactionLogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(msg) => write!(f, "transaction log unavailable: {}", msg),
            Self::StorageError(msg) => write!(f, "transaction log storage error: {}", msg),
            Self::ConsistencyError(msg) => write!(f, "transaction log consistency error: {}", msg),
        }
    }
}

impl std::error::Error for TransactionLogError {}

/// Storage backend for tracking committed transactions.
///
/// Implementations store committed sequence ranges durably. This enables
/// stateless sink delegates - the delegate just writes to the destination,
/// while the TransactionLog handles idempotency tracking.
///
/// # Implementation Notes
///
/// For production use, the transaction log should:
/// 1. Store ranges durably (survive restarts)
/// 2. Support efficient overlap queries
/// 3. Optionally compact old ranges (e.g., merge [1-100], [101-200] into [1-200])
///
/// # Example Backends
///
/// - **PostgreSQL**: Store (start_seq, end_seq) rows, query with range overlap
/// - **Redis**: Use sorted sets or range queries
/// - **DynamoDB**: Partition by sequence ranges, scan for overlaps
/// - **Local file**: For testing - JSON file with committed ranges
#[async_trait]
pub trait TransactionLog: Send + Sync + 'static {
    /// Record a committed transaction.
    ///
    /// This should be called AFTER the delegate successfully writes messages.
    /// The implementation must persist this durably before returning.
    async fn record_commit(&self, txn_id: TransactionId) -> Result<(), TransactionLogError>;

    /// Check if a sequence range has been committed.
    ///
    /// Returns:
    /// - `NotCommitted` if no overlap exists
    /// - `ExactMatch` if this exact range was committed
    /// - `PartialOverlap` if different boundaries intersect committed ranges
    async fn check_committed(&self, txn_id: TransactionId) -> Result<CommitStatus, TransactionLogError>;

    /// Get the highest committed end_seq (high-water mark).
    ///
    /// Returns 0 if nothing has been committed yet.
    async fn high_water_mark(&self) -> Result<u64, TransactionLogError>;

    /// Get all committed ranges (for debugging/monitoring).
    async fn committed_ranges(&self) -> Result<Vec<TransactionId>, TransactionLogError>;
}

/// A sink delegate that handles writing to the actual destination.
///
/// The delegate is stateless - it doesn't need to track transactions.
/// All idempotency is handled by the TransactionLog.
///
/// # Implementation Notes
///
/// The delegate should:
/// 1. Write messages atomically if possible
/// 2. Be idempotent at the message level (in case of partial failures)
/// 3. NOT track transaction state - that's the TransactionLog's job
#[async_trait]
pub trait SinkDelegate: Send + Sync + 'static {
    /// Write messages to the destination.
    ///
    /// This is called within a transaction flow:
    /// 1. TransactionalSink checks the transaction log
    /// 2. If not committed, calls this method
    /// 3. On success, records in the transaction log
    ///
    /// The delegate should write all messages or none (atomic).
    async fn write(&self, messages: Vec<SequencedMessage>) -> Result<(), SinkError>;

    /// Name of this sink for logging/metrics.
    fn name(&self) -> &str;

    /// Health check.
    async fn is_healthy(&self) -> bool;
}

/// A transactional sink that combines a delegate with a transaction log.
///
/// This provides exactly-once delivery semantics by:
/// 1. Checking if the transaction was already committed
/// 2. Writing via the delegate
/// 3. Recording the commit in the transaction log
///
/// # Error Handling
///
/// If the delegate succeeds but the transaction log fails, this is a
/// critical error - we may have duplicates on retry. The implementation
/// will retry the log write with exponential backoff before returning an error.
pub struct TransactionalSink<D: SinkDelegate, L: TransactionLog> {
    delegate: Arc<D>,
    log: Arc<L>,
    name: String,
}

impl<D: SinkDelegate, L: TransactionLog> TransactionalSink<D, L> {
    /// Create a new transactional sink.
    pub fn new(delegate: D, log: L) -> Self {
        let name = format!("txn-{}", delegate.name());
        Self {
            delegate: Arc::new(delegate),
            log: Arc::new(log),
            name,
        }
    }

    /// Commit a batch of messages atomically.
    ///
    /// # Returns
    ///
    /// - `Committed` - Messages were written and committed
    /// - `AlreadyCommitted` - This exact range was already committed (idempotent)
    /// - `ConflictDetected` - Range overlaps with different committed boundaries
    /// - `Rejected` - Validation or other failure
    ///
    /// # Idempotency
    ///
    /// Safe to retry on transient failures. If the exact same range is
    /// retried, returns `AlreadyCommitted` without re-writing.
    pub async fn commit_batch(&self, messages: Vec<SequencedMessage>) -> Result<CommitResult, SinkError> {
        if messages.is_empty() {
            return Ok(CommitResult::Committed { message_count: 0 });
        }

        // Extract transaction ID from messages
        let txn_id = TransactionId::from_messages(&messages)
            .ok_or_else(|| SinkError::SendFailed("empty message batch".to_string()))?;

        // Validate sequence continuity
        if !Self::validate_sequence_continuity(&messages) {
            return Ok(CommitResult::Rejected {
                reason: format!(
                    "messages must have contiguous sequences in range [{}, {}]",
                    txn_id.start_seq, txn_id.end_seq
                ),
            });
        }

        // Check if already committed
        let status = self.log.check_committed(txn_id).await.map_err(|e| {
            SinkError::SendFailed(format!("transaction log check failed: {}", e))
        })?;

        match status {
            CommitStatus::ExactMatch => {
                tracing::debug!(%txn_id, "transaction already committed (idempotent)");
                return Ok(CommitResult::AlreadyCommitted);
            }
            CommitStatus::PartialOverlap { overlapping_ranges } => {
                tracing::warn!(
                    %txn_id,
                    ?overlapping_ranges,
                    "transaction conflicts with committed ranges"
                );
                return Ok(CommitResult::ConflictDetected {
                    reason: format!(
                        "range [{}, {}] overlaps with committed ranges: {:?}",
                        txn_id.start_seq,
                        txn_id.end_seq,
                        overlapping_ranges
                    ),
                    conflicting_ranges: overlapping_ranges,
                });
            }
            CommitStatus::NotCommitted => {
                // Proceed with commit
            }
        }

        // Write to delegate
        let message_count = messages.len() as u64;
        self.delegate.write(messages).await?;

        // Record commit - this is critical, retry on failure
        if let Err(e) = self.record_commit_with_retry(txn_id).await {
            // Critical: delegate succeeded but log failed
            // This could cause duplicates on retry
            tracing::error!(
                %txn_id,
                error = %e,
                "CRITICAL: delegate wrote but transaction log failed - may cause duplicates"
            );
            return Err(SinkError::SendFailed(format!(
                "transaction log commit failed after delegate success: {}",
                e
            )));
        }

        tracing::debug!(%txn_id, message_count, "transaction committed");
        Ok(CommitResult::Committed { message_count })
    }

    /// Check if a sequence range has been committed.
    pub async fn is_committed(&self, start_seq: u64, end_seq: u64) -> Result<CommitStatus, SinkError> {
        let txn_id = TransactionId::new(start_seq, end_seq);
        self.log.check_committed(txn_id).await.map_err(|e| {
            SinkError::SendFailed(format!("transaction log check failed: {}", e))
        })
    }

    /// Get the high-water mark (highest committed end_seq).
    pub async fn high_water_mark(&self) -> Result<u64, SinkError> {
        self.log.high_water_mark().await.map_err(|e| {
            SinkError::SendFailed(format!("transaction log query failed: {}", e))
        })
    }

    /// Name for logging.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Health check.
    pub async fn is_healthy(&self) -> bool {
        self.delegate.is_healthy().await
    }

    /// Validate that messages have contiguous sequence numbers.
    fn validate_sequence_continuity(messages: &[SequencedMessage]) -> bool {
        if messages.is_empty() {
            return true;
        }

        let mut seqs: Vec<u64> = messages.iter().map(|m| m.sequence_id).collect();
        seqs.sort_unstable();

        // Check for duplicates and gaps
        for window in seqs.windows(2) {
            if window[1] != window[0] + 1 {
                return false;
            }
        }
        true
    }

    /// Record commit with retry logic.
    async fn record_commit_with_retry(&self, txn_id: TransactionId) -> Result<(), TransactionLogError> {
        const MAX_RETRIES: u32 = 3;
        const BASE_DELAY_MS: u64 = 100;

        let mut last_error = None;
        for attempt in 0..MAX_RETRIES {
            match self.log.record_commit(txn_id).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    tracing::warn!(
                        %txn_id,
                        attempt,
                        error = %e,
                        "transaction log commit failed, retrying"
                    );
                    last_error = Some(e);
                    let delay = std::time::Duration::from_millis(BASE_DELAY_MS * 2u64.pow(attempt));
                    tokio::time::sleep(delay).await;
                }
            }
        }

        Err(last_error.unwrap_or(TransactionLogError::Unavailable(
            "max retries exceeded".to_string(),
        )))
    }
}

// ============================================================================
// In-Memory Transaction Log (for testing)
// ============================================================================

use parking_lot::RwLock;
use std::collections::BTreeSet;

/// In-memory transaction log for testing.
///
/// Stores committed ranges in a BTreeSet for efficient overlap queries.
/// NOT suitable for production - does not persist across restarts.
pub struct InMemoryTransactionLog {
    /// Committed ranges, sorted by start_seq.
    committed: RwLock<BTreeSet<(u64, u64)>>,
}

impl InMemoryTransactionLog {
    pub fn new() -> Self {
        Self {
            committed: RwLock::new(BTreeSet::new()),
        }
    }
}

impl Default for InMemoryTransactionLog {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TransactionLog for InMemoryTransactionLog {
    async fn record_commit(&self, txn_id: TransactionId) -> Result<(), TransactionLogError> {
        self.committed.write().insert((txn_id.start_seq, txn_id.end_seq));
        Ok(())
    }

    async fn check_committed(&self, txn_id: TransactionId) -> Result<CommitStatus, TransactionLogError> {
        let committed = self.committed.read();

        let mut overlapping = Vec::new();
        let mut exact_match = false;

        for &(start, end) in committed.iter() {
            let other = TransactionId::new(start, end);
            if txn_id.is_exact_match(&other) {
                exact_match = true;
                break;
            } else if txn_id.overlaps(&other) {
                overlapping.push(other);
            }
        }

        if exact_match {
            Ok(CommitStatus::ExactMatch)
        } else if !overlapping.is_empty() {
            Ok(CommitStatus::PartialOverlap {
                overlapping_ranges: overlapping,
            })
        } else {
            Ok(CommitStatus::NotCommitted)
        }
    }

    async fn high_water_mark(&self) -> Result<u64, TransactionLogError> {
        let committed = self.committed.read();
        Ok(committed.iter().map(|(_, end)| *end).max().unwrap_or(0))
    }

    async fn committed_ranges(&self) -> Result<Vec<TransactionId>, TransactionLogError> {
        let committed = self.committed.read();
        Ok(committed
            .iter()
            .map(|&(start, end)| TransactionId::new(start, end))
            .collect())
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use resilient_relay_proto::RelayMessage;

    fn make_sequenced_messages(range: std::ops::Range<u64>) -> Vec<SequencedMessage> {
        range
            .map(|seq| SequencedMessage {
                sequence_id: seq,
                message: RelayMessage {
                    type_url: format!("test/msg-{}", seq),
                    payload: None,
                    received_at: None,
                    source_environment: "test".to_string(),
                    content_hash: vec![],
                    source_host: "test-host".to_string(),
                },
            })
            .collect()
    }

    /// Mock delegate that records writes.
    struct MockDelegate {
        writes: RwLock<Vec<Vec<SequencedMessage>>>,
        should_fail: RwLock<bool>,
    }

    impl MockDelegate {
        fn new() -> Self {
            Self {
                writes: RwLock::new(Vec::new()),
                should_fail: RwLock::new(false),
            }
        }

        fn write_count(&self) -> usize {
            self.writes.read().len()
        }

        fn set_should_fail(&self, fail: bool) {
            *self.should_fail.write() = fail;
        }
    }

    #[async_trait]
    impl SinkDelegate for MockDelegate {
        async fn write(&self, messages: Vec<SequencedMessage>) -> Result<(), SinkError> {
            if *self.should_fail.read() {
                return Err(SinkError::SendFailed("mock failure".to_string()));
            }
            self.writes.write().push(messages);
            Ok(())
        }

        fn name(&self) -> &str {
            "mock-delegate"
        }

        async fn is_healthy(&self) -> bool {
            !*self.should_fail.read()
        }
    }

    #[test]
    fn test_transaction_id_from_messages() {
        let messages = make_sequenced_messages(5..10);
        let txn_id = TransactionId::from_messages(&messages).unwrap();
        assert_eq!(txn_id.start_seq, 5);
        assert_eq!(txn_id.end_seq, 9);
        assert_eq!(txn_id.message_count(), 5);
    }

    #[test]
    fn test_transaction_id_overlap() {
        let txn1 = TransactionId::new(1, 10);
        let txn2 = TransactionId::new(5, 15);
        let txn3 = TransactionId::new(11, 20);

        assert!(txn1.overlaps(&txn2));
        assert!(txn2.overlaps(&txn1));
        assert!(!txn1.overlaps(&txn3));
        assert!(txn2.overlaps(&txn3));
    }

    #[test]
    fn test_transaction_id_exact_match() {
        let txn1 = TransactionId::new(1, 10);
        let txn2 = TransactionId::new(1, 10);
        let txn3 = TransactionId::new(1, 11);

        assert!(txn1.is_exact_match(&txn2));
        assert!(!txn1.is_exact_match(&txn3));
    }

    #[tokio::test]
    async fn test_in_memory_log_not_committed() {
        let log = InMemoryTransactionLog::new();
        let txn = TransactionId::new(1, 10);

        let status = log.check_committed(txn).await.unwrap();
        assert_eq!(status, CommitStatus::NotCommitted);
    }

    #[tokio::test]
    async fn test_in_memory_log_exact_match() {
        let log = InMemoryTransactionLog::new();
        let txn = TransactionId::new(1, 10);

        log.record_commit(txn).await.unwrap();

        let status = log.check_committed(txn).await.unwrap();
        assert_eq!(status, CommitStatus::ExactMatch);
    }

    #[tokio::test]
    async fn test_in_memory_log_partial_overlap() {
        let log = InMemoryTransactionLog::new();

        // Commit range 1-10
        log.record_commit(TransactionId::new(1, 10)).await.unwrap();

        // Try to commit 5-15 (overlaps but different boundaries)
        let status = log.check_committed(TransactionId::new(5, 15)).await.unwrap();

        match status {
            CommitStatus::PartialOverlap { overlapping_ranges } => {
                assert_eq!(overlapping_ranges.len(), 1);
                assert_eq!(overlapping_ranges[0], TransactionId::new(1, 10));
            }
            _ => panic!("expected PartialOverlap"),
        }
    }

    #[tokio::test]
    async fn test_in_memory_log_high_water_mark() {
        let log = InMemoryTransactionLog::new();

        assert_eq!(log.high_water_mark().await.unwrap(), 0);

        log.record_commit(TransactionId::new(1, 10)).await.unwrap();
        assert_eq!(log.high_water_mark().await.unwrap(), 10);

        log.record_commit(TransactionId::new(11, 20)).await.unwrap();
        assert_eq!(log.high_water_mark().await.unwrap(), 20);
    }

    #[tokio::test]
    async fn test_transactional_sink_commit() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        let messages = make_sequenced_messages(1..11);
        let result = sink.commit_batch(messages).await.unwrap();

        match result {
            CommitResult::Committed { message_count } => {
                assert_eq!(message_count, 10);
            }
            _ => panic!("expected Committed"),
        }

        // Verify delegate was called
        assert_eq!(sink.delegate.write_count(), 1);

        // Verify high water mark
        assert_eq!(sink.high_water_mark().await.unwrap(), 10);
    }

    #[tokio::test]
    async fn test_transactional_sink_idempotent() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        let messages = make_sequenced_messages(1..11);

        // First commit
        let result = sink.commit_batch(messages.clone()).await.unwrap();
        assert!(matches!(result, CommitResult::Committed { .. }));

        // Second commit with same range - should be idempotent
        let result = sink.commit_batch(messages).await.unwrap();
        assert!(matches!(result, CommitResult::AlreadyCommitted));

        // Delegate should only be called once
        assert_eq!(sink.delegate.write_count(), 1);
    }

    #[tokio::test]
    async fn test_transactional_sink_conflict_detection() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        // Commit range 1-100
        let messages = make_sequenced_messages(1..101);
        sink.commit_batch(messages).await.unwrap();

        // Try to commit 1-50 (overlaps but different boundaries)
        // This is the "batching logic changed" scenario
        let messages = make_sequenced_messages(1..51);
        let result = sink.commit_batch(messages).await.unwrap();

        match result {
            CommitResult::ConflictDetected { conflicting_ranges, .. } => {
                assert_eq!(conflicting_ranges.len(), 1);
                assert_eq!(conflicting_ranges[0], TransactionId::new(1, 100));
            }
            _ => panic!("expected ConflictDetected, got {:?}", result),
        }

        // Delegate should only be called once (for the first commit)
        assert_eq!(sink.delegate.write_count(), 1);
    }

    #[tokio::test]
    async fn test_transactional_sink_delegate_failure() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        sink.delegate.set_should_fail(true);

        let messages = make_sequenced_messages(1..11);
        let result = sink.commit_batch(messages).await;

        assert!(result.is_err());

        // Nothing should be committed
        assert_eq!(sink.high_water_mark().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_transactional_sink_non_contiguous_rejected() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        // Create messages with a gap
        let mut messages = make_sequenced_messages(1..5);
        messages.extend(make_sequenced_messages(7..10)); // Gap at 5, 6

        let result = sink.commit_batch(messages).await.unwrap();

        match result {
            CommitResult::Rejected { reason } => {
                assert!(reason.contains("contiguous"));
            }
            _ => panic!("expected Rejected"),
        }
    }

    #[tokio::test]
    async fn test_transactional_sink_empty_batch() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        let result = sink.commit_batch(vec![]).await.unwrap();

        match result {
            CommitResult::Committed { message_count } => {
                assert_eq!(message_count, 0);
            }
            _ => panic!("expected Committed"),
        }
    }

    #[tokio::test]
    async fn test_transactional_sink_adjacent_ranges() {
        let delegate = MockDelegate::new();
        let log = InMemoryTransactionLog::new();
        let sink = TransactionalSink::new(delegate, log);

        // Commit range 1-10
        sink.commit_batch(make_sequenced_messages(1..11)).await.unwrap();

        // Commit range 11-20 (adjacent, no overlap)
        let result = sink.commit_batch(make_sequenced_messages(11..21)).await.unwrap();

        match result {
            CommitResult::Committed { message_count } => {
                assert_eq!(message_count, 10);
            }
            _ => panic!("expected Committed"),
        }

        assert_eq!(sink.high_water_mark().await.unwrap(), 20);
    }

    #[test]
    fn test_commit_result_is_success() {
        assert!(CommitResult::Committed { message_count: 10 }.is_success());
        assert!(CommitResult::AlreadyCommitted.is_success());
        assert!(!CommitResult::ConflictDetected {
            reason: "test".to_string(),
            conflicting_ranges: vec![],
        }
        .is_success());
        assert!(!CommitResult::Rejected {
            reason: "test".to_string(),
        }
        .is_success());
    }

    #[test]
    fn test_commit_result_is_conflict() {
        assert!(!CommitResult::Committed { message_count: 10 }.is_conflict());
        assert!(!CommitResult::AlreadyCommitted.is_conflict());
        assert!(CommitResult::ConflictDetected {
            reason: "test".to_string(),
            conflicting_ranges: vec![],
        }
        .is_conflict());
        assert!(!CommitResult::Rejected {
            reason: "test".to_string(),
        }
        .is_conflict());
    }
}
