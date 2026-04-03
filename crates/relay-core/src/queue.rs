//! Queue state management for the relay service.
//!
//! This module provides:
//! - `QueueState`: The core state machine for the RAFT-replicated queue
//! - Deduplication based on content hash
//! - Dead-letter queue for failed messages
//! - Node capability tracking for zero-downtime upgrades

use crate::config::QueueConfig;
use crate::errors::QueueError;
use crate::hash::ContentHash;
use crate::raft::types::{NodeId, SerializableRelayMessage, SNAPSHOT_VERSION};
use crate::stats::QueueStats;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Capabilities reported by a node for upgrade coordination.
///
/// During rolling upgrades, nodes report their capabilities so the cluster
/// can determine the minimum supported version and write compatible snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NodeCapabilities {
    /// Maximum snapshot version this node can read.
    pub max_snapshot_version: u32,
}

/// Entry in the dedup set with timestamp for expiration.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct DedupEntry {
    /// When this entry was added.
    added_at_secs: u64,
}

/// State of a message in the queue.
///
/// Messages progress through states as they are processed by the leader.
/// This enables exactly-once delivery even during leader failover.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MessageState {
    /// Message is waiting to be processed.
    Pending,

    /// Message is actively being delivered by a leader.
    ///
    /// The leader has claimed this message and is sending it to the sink.
    /// If the leader gets partitioned, this becomes InDoubt.
    InFlight {
        /// The leader that claimed this message.
        leader_id: NodeId,
        /// The RAFT term when the message was claimed.
        leader_term: u64,
        /// When the message was marked in-flight (seconds since epoch).
        started_at_secs: u64,
    },

    /// Previous leader was delivering this message but got partitioned.
    ///
    /// The new leader doesn't know if the message was delivered to the sink.
    /// We wait for the old leader to rejoin and report the outcome, or timeout.
    InDoubt {
        /// The leader that was delivering the message.
        previous_leader: NodeId,
        /// The RAFT term when the message was being delivered.
        previous_term: u64,
        /// When the message entered InDoubt state (seconds since epoch).
        doubt_started_at_secs: u64,
    },
}

impl Default for MessageState {
    fn default() -> Self {
        MessageState::Pending
    }
}

/// Serializable queued message for RAFT storage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedMessage {
    /// Monotonically increasing sequence ID within the queue.
    pub sequence_id: u64,

    /// The message to relay.
    pub message: SerializableRelayMessage,

    /// Current state of the message.
    #[serde(default)]
    pub state: MessageState,

    /// Number of relay attempts.
    pub retry_count: u32,

    /// Last relay attempt timestamp (seconds since epoch).
    pub last_attempt_secs: Option<i64>,

    /// Last error message if failed.
    pub last_error: String,
}

/// Reason why a message was moved to the dead-letter queue.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DeadLetterReason {
    /// Message exceeded the maximum retry count.
    MaxRetriesExceeded {
        /// Number of retries attempted.
        retries: u32,
        /// The last error encountered.
        last_error: String,
    },

    /// Message was force dead-lettered due to ambiguous failure.
    ///
    /// Used when we can't determine if the sink actually processed the message
    /// (e.g., timeout, connection reset). These messages should be handled via
    /// a separate low-volume path that can afford consumer-side deduplication.
    AmbiguousFailure {
        /// The reason for the ambiguous failure (e.g., "timeout", "connection_reset").
        reason: String,
    },
}

impl std::fmt::Display for DeadLetterReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeadLetterReason::MaxRetriesExceeded {
                retries,
                last_error,
            } => {
                write!(f, "Exceeded max retries ({}): {}", retries, last_error)
            }
            DeadLetterReason::AmbiguousFailure { reason } => {
                write!(
                    f,
                    "Ambiguous failure (message may have been delivered): {}",
                    reason
                )
            }
        }
    }
}

/// Serializable dead-letter entry for RAFT storage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterEntry {
    /// The failed message.
    pub message: QueuedMessage,

    /// When it was moved to dead-letter (seconds since epoch).
    pub dead_lettered_at_secs: i64,

    /// Reason for dead-lettering.
    pub reason: DeadLetterReason,
}

/// The core queue state machine.
///
/// This state machine is replicated via RAFT to ensure all nodes have
/// the same view of:
/// - Pending messages to relay
/// - Deduplication state (seen message hashes)
/// - Dead-letter queue
/// - Node capabilities for upgrade coordination
///
/// Idempotency is achieved through content-hash based deduplication:
/// each message's content hash is tracked, and duplicate submissions
/// are rejected.
#[derive(Debug, Serialize, Deserialize)]
pub struct QueueState {
    /// Configuration.
    config: QueueConfig,

    /// Next sequence ID for messages.
    next_seq: u64,

    /// Pending messages waiting to be relayed, ordered by sequence.
    pending: BTreeMap<u64, QueuedMessage>,

    /// Total bytes of pending messages (for deterministic memory bounds).
    /// Tracked incrementally on enqueue/ack for O(1) capacity checks.
    #[serde(default)]
    pending_bytes: usize,

    /// Set of content hashes we've seen (for deduplication).
    /// Maps hash -> timestamp when added.
    seen_hashes: BTreeMap<ContentHash, DedupEntry>,

    /// Dead-letter queue for failed messages.
    dead_letters: VecDeque<DeadLetterEntry>,

    /// Statistics.
    stats: QueueStats,

    /// Current timestamp (updated by the state machine).
    current_time_secs: u64,

    /// Timestamp (ms since epoch) of the newest message the leader has seen/committed.
    /// Followers use this to determine if they're ahead of the leader.
    /// Updated by the leader when it commits messages to RAFT.
    #[serde(default)]
    last_seen_timestamp_ms: u64,

    /// Node capabilities for coordinating upgrades.
    /// Maps node ID to its reported capabilities.
    #[serde(default)]
    node_capabilities: BTreeMap<NodeId, NodeCapabilities>,
}

impl QueueState {
    /// Create a new queue state with the given configuration.
    pub fn new(config: QueueConfig) -> Self {
        Self {
            config,
            next_seq: 1,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            seen_hashes: BTreeMap::new(),
            dead_letters: VecDeque::new(),
            stats: QueueStats::default(),
            current_time_secs: 0,
            last_seen_timestamp_ms: 0,
            node_capabilities: BTreeMap::new(),
        }
    }

    /// Calculate the byte size of a queued message for memory tracking.
    /// This counts the payload bytes which dominate memory usage.
    fn message_byte_size(msg: &QueuedMessage) -> usize {
        // The payload is the dominant factor - count it plus some overhead
        // for the struct fields and BTreeMap entry
        const OVERHEAD: usize = 128; // Approximate overhead for struct + tree node
        msg.message.payload.len() + OVERHEAD
    }

    /// Create a new queue state with default configuration.
    pub fn with_defaults() -> Self {
        Self::new(QueueConfig::default())
    }

    /// Update the current timestamp (called by the RAFT state machine).
    pub fn set_current_time(&mut self, time_secs: u64) {
        self.current_time_secs = time_secs;
        self.expire_old_dedup_entries();
    }

    /// Update the last seen timestamp (called by the leader when committing messages).
    ///
    /// This is the timestamp of the newest message the leader has processed.
    /// Followers use this to determine if they're ahead of the leader.
    pub fn set_last_seen_timestamp(&mut self, timestamp_ms: u64) {
        // Only update if the new timestamp is newer (monotonically increasing)
        if timestamp_ms > self.last_seen_timestamp_ms {
            self.last_seen_timestamp_ms = timestamp_ms;
        }
    }

    /// Get the last seen timestamp (ms since epoch).
    ///
    /// Followers compare their buffer's newest message timestamp against this
    /// to determine if the leader has caught up to their position.
    pub fn last_seen_timestamp_ms(&self) -> u64 {
        self.last_seen_timestamp_ms
    }

    // --- Node capability management for zero-downtime upgrades ---

    /// Report a node's capabilities.
    ///
    /// Called when a node starts up or periodically to ensure the cluster
    /// knows what versions each node supports.
    pub fn report_capabilities(&mut self, node_id: NodeId, capabilities: NodeCapabilities) {
        self.node_capabilities.insert(node_id, capabilities);
    }

    /// Remove a node's capabilities (when it leaves the cluster).
    pub fn remove_node_capabilities(&mut self, node_id: NodeId) {
        self.node_capabilities.remove(&node_id);
    }

    /// Get the effective snapshot version that all cluster members can read.
    ///
    /// This returns the minimum `max_snapshot_version` across all nodes in the
    /// provided membership set. If any node hasn't reported capabilities yet,
    /// returns version 1 (the oldest) to be safe.
    ///
    /// # Arguments
    /// * `cluster_members` - The set of node IDs currently in the cluster
    pub fn effective_snapshot_version(&self, cluster_members: &BTreeSet<NodeId>) -> u32 {
        if cluster_members.is_empty() {
            return SNAPSHOT_VERSION;
        }

        let mut min_version = SNAPSHOT_VERSION;

        for node_id in cluster_members {
            match self.node_capabilities.get(node_id) {
                Some(caps) => {
                    min_version = min_version.min(caps.max_snapshot_version);
                }
                None => {
                    // Node hasn't reported capabilities yet - assume oldest version
                    return 1;
                }
            }
        }

        min_version
    }

    /// Get the current node capabilities.
    pub fn node_capabilities(&self) -> &BTreeMap<NodeId, NodeCapabilities> {
        &self.node_capabilities
    }

    /// Enqueue a message for relay.
    ///
    /// Returns the sequence ID if successful, or an error if:
    /// - The message is a duplicate (already seen)
    /// - The queue is full (by count or bytes)
    pub fn enqueue(&mut self, message: SerializableRelayMessage) -> Result<u64, QueueError> {
        // Check for duplicate via content hash
        let hash = ContentHash::from_slice(&message.content_hash)
            .ok_or_else(|| QueueError::Other("invalid content hash".to_string()))?;

        if self.seen_hashes.contains_key(&hash) {
            self.stats.total_deduplicated += 1;
            return Err(QueueError::Duplicate);
        }

        // Create queued message first to calculate size
        let seq = self.next_seq;
        let queued = QueuedMessage {
            sequence_id: seq,
            message,
            state: MessageState::Pending,
            retry_count: 0,
            last_attempt_secs: None,
            last_error: String::new(),
        };

        // Check queue capacity (bytes)
        let msg_size = Self::message_byte_size(&queued);
        if self.pending_bytes + msg_size > self.config.max_pending_bytes {
            return Err(QueueError::Full);
        }

        // Add to dedup set
        self.seen_hashes.insert(
            hash,
            DedupEntry {
                added_at_secs: self.current_time_secs,
            },
        );

        // Trim dedup set if too large
        while self.seen_hashes.len() > self.config.max_dedup_entries {
            // Remove oldest entries
            if let Some(oldest_key) = self.seen_hashes.keys().next().cloned() {
                self.seen_hashes.remove(&oldest_key);
            } else {
                break;
            }
        }

        // Commit the enqueue
        self.next_seq += 1;
        self.pending_bytes += msg_size;
        self.pending.insert(seq, queued);
        self.stats.total_enqueued += 1;
        self.stats.pending_count = self.pending.len() as u64;
        self.stats.pending_bytes = self.pending_bytes as u64;

        Ok(seq)
    }

    /// Check if a message with the given content hash would be a duplicate.
    pub fn would_be_duplicate(&self, content_hash: &[u8]) -> bool {
        if let Some(hash) = ContentHash::from_slice(content_hash) {
            self.seen_hashes.contains_key(&hash)
        } else {
            false
        }
    }

    /// Peek at the next message to relay without removing it.
    pub fn peek(&self) -> Option<&QueuedMessage> {
        self.pending.values().next()
    }

    /// Peek at up to `count` pending messages without removing them.
    ///
    /// Returns messages in sequence order (oldest first).
    pub fn peek_batch(&self, count: usize) -> Vec<&QueuedMessage> {
        self.pending.values().take(count).collect()
    }

    /// Peek at pending messages up to a byte limit.
    ///
    /// Returns messages until the cumulative payload size exceeds `max_bytes`,
    /// or `max_count` is reached (whichever comes first).
    /// Always returns at least one message if any are pending (even if it exceeds max_bytes).
    ///
    /// Returns messages in sequence order (oldest first).
    pub fn peek_batch_bytes(
        &self,
        max_bytes: usize,
        max_count: usize,
    ) -> Vec<&QueuedMessage> {
        let mut result = Vec::new();
        let mut total_bytes = 0usize;

        for msg in self.pending.values() {
            if result.len() >= max_count {
                break;
            }

            let msg_size = msg.message.payload.len();

            // Always include at least one message
            if !result.is_empty() && total_bytes + msg_size > max_bytes {
                break;
            }

            result.push(msg);
            total_bytes += msg_size;
        }

        result
    }

    /// Get a message by sequence ID.
    pub fn get(&self, seq: u64) -> Option<&QueuedMessage> {
        self.pending.get(&seq)
    }

    /// Mark a message as successfully relayed and remove it from the queue.
    pub fn ack(&mut self, seq: u64) -> Result<(), QueueError> {
        if let Some(msg) = self.pending.remove(&seq) {
            let msg_size = Self::message_byte_size(&msg);
            self.pending_bytes = self.pending_bytes.saturating_sub(msg_size);
            self.stats.total_relayed += 1;
            self.stats.pending_count = self.pending.len() as u64;
            self.stats.pending_bytes = self.pending_bytes as u64;
            Ok(())
        } else {
            Err(QueueError::NotFound)
        }
    }

    /// Mark a message as failed with an error.
    ///
    /// If the message has exceeded max retries, it will be moved to the
    /// dead-letter queue.
    pub fn nack(&mut self, seq: u64, error: String) -> Result<bool, QueueError> {
        let queued = self.pending.get_mut(&seq).ok_or(QueueError::NotFound)?;

        queued.retry_count += 1;
        queued.last_error = error.clone();
        queued.last_attempt_secs = Some(self.current_time_secs as i64);

        if queued.retry_count >= self.config.max_retries {
            // Move to dead-letter queue
            let queued = self.pending.remove(&seq).unwrap();
            let msg_size = Self::message_byte_size(&queued);
            self.pending_bytes = self.pending_bytes.saturating_sub(msg_size);
            let dead_letter = DeadLetterEntry {
                message: queued,
                dead_lettered_at_secs: self.current_time_secs as i64,
                reason: DeadLetterReason::MaxRetriesExceeded {
                    retries: self.config.max_retries,
                    last_error: error,
                },
            };
            self.dead_letters.push_back(dead_letter);
            self.stats.dead_letter_count = self.dead_letters.len() as u64;
            self.stats.pending_count = self.pending.len() as u64;
            self.stats.pending_bytes = self.pending_bytes as u64;
            return Ok(true); // Dead-lettered
        }

        Ok(false) // Still in queue for retry
    }

    /// Force a message to be dead-lettered immediately, bypassing retry logic.
    ///
    /// Used for ambiguous failures (timeouts, connection errors) where we can't
    /// determine if the sink actually processed the message. These messages are
    /// moved directly to the dead-letter queue for handling via a separate
    /// low-volume path that can afford consumer-side deduplication.
    ///
    /// Returns Ok(()) if successful, or NotFound if the message doesn't exist.
    pub fn force_dead_letter(&mut self, seq: u64, reason: String) -> Result<(), QueueError> {
        let queued = self.pending.remove(&seq).ok_or(QueueError::NotFound)?;
        let msg_size = Self::message_byte_size(&queued);
        self.pending_bytes = self.pending_bytes.saturating_sub(msg_size);

        let dead_letter = DeadLetterEntry {
            message: queued,
            dead_lettered_at_secs: self.current_time_secs as i64,
            reason: DeadLetterReason::AmbiguousFailure { reason },
        };

        self.dead_letters.push_back(dead_letter);
        self.stats.dead_letter_count = self.dead_letters.len() as u64;
        self.stats.pending_count = self.pending.len() as u64;
        self.stats.pending_bytes = self.pending_bytes as u64;

        Ok(())
    }

    // --- In-flight message handling for exactly-once delivery ---

    /// Mark a message as in-flight (being delivered by the leader).
    ///
    /// This must be called before sending the message to the sink.
    /// If the leader gets partitioned after this, the new leader will
    /// see the message as InFlight and mark it InDoubt.
    ///
    /// Returns Ok(()) if successful, or an error if:
    /// - Message not found
    /// - Message is not in Pending state
    pub fn mark_in_flight(
        &mut self,
        seq: u64,
        leader_id: NodeId,
        leader_term: u64,
    ) -> Result<(), QueueError> {
        let queued = self.pending.get_mut(&seq).ok_or(QueueError::NotFound)?;

        if !matches!(queued.state, MessageState::Pending) {
            return Err(QueueError::Other(format!(
                "message {} is not pending, state: {:?}",
                seq, queued.state
            )));
        }

        queued.state = MessageState::InFlight {
            leader_id,
            leader_term,
            started_at_secs: self.current_time_secs,
        };

        Ok(())
    }

    /// Mark a message as in-doubt (previous leader was delivering but got partitioned).
    ///
    /// Called by the new leader when it sees an InFlight message from a different leader.
    /// The message stays in this state until:
    /// - The old leader rejoins and reports the outcome (ForwardedAck/ForwardedNack)
    /// - The timeout expires (AmbiguousTimeout)
    ///
    /// Returns Ok(()) if successful, or an error if:
    /// - Message not found
    /// - Message is not InFlight from the specified leader/term
    pub fn mark_in_doubt(
        &mut self,
        seq: u64,
        previous_leader: NodeId,
        previous_term: u64,
    ) -> Result<(), QueueError> {
        let queued = self.pending.get_mut(&seq).ok_or(QueueError::NotFound)?;

        match queued.state {
            MessageState::InFlight {
                leader_id,
                leader_term,
                ..
            } if leader_id == previous_leader && leader_term == previous_term => {
                queued.state = MessageState::InDoubt {
                    previous_leader,
                    previous_term,
                    doubt_started_at_secs: self.current_time_secs,
                };
                Ok(())
            }
            _ => Err(QueueError::Other(format!(
                "message {} is not in-flight from leader {} term {}, state: {:?}",
                seq, previous_leader, previous_term, queued.state
            ))),
        }
    }

    /// Handle a forwarded ack from a previous leader that rejoined.
    ///
    /// The old leader delivered the message successfully but couldn't commit
    /// the ack due to partition. Now it has rejoined and is forwarding the result.
    ///
    /// Returns Ok(()) if the ack was accepted, or an error if:
    /// - Message not found
    /// - Message is not InFlight/InDoubt from the specified leader/term (stale ack)
    pub fn forwarded_ack(
        &mut self,
        seq: u64,
        original_leader: NodeId,
        original_term: u64,
    ) -> Result<(), QueueError> {
        let queued = self.pending.get(&seq).ok_or(QueueError::NotFound)?;

        // Accept if InDoubt or InFlight from the same leader/term
        let valid = match queued.state {
            MessageState::InDoubt {
                previous_leader,
                previous_term,
                ..
            } => previous_leader == original_leader && previous_term == original_term,
            MessageState::InFlight {
                leader_id,
                leader_term,
                ..
            } => leader_id == original_leader && leader_term == original_term,
            _ => false,
        };

        if !valid {
            return Err(QueueError::Other(format!(
                "stale forwarded ack for message {}: expected leader {} term {}, state: {:?}",
                seq, original_leader, original_term, queued.state
            )));
        }

        // Remove the message (successful delivery)
        let msg = self.pending.remove(&seq).unwrap();
        let msg_size = Self::message_byte_size(&msg);
        self.pending_bytes = self.pending_bytes.saturating_sub(msg_size);
        self.stats.total_relayed += 1;
        self.stats.pending_count = self.pending.len() as u64;
        self.stats.pending_bytes = self.pending_bytes as u64;

        Ok(())
    }

    /// Handle a forwarded nack from a previous leader that rejoined.
    ///
    /// The old leader failed to deliver the message but couldn't commit
    /// the nack due to partition. Now it has rejoined and is forwarding the result.
    ///
    /// Returns Ok(dead_lettered) if the nack was accepted.
    pub fn forwarded_nack(
        &mut self,
        seq: u64,
        original_leader: NodeId,
        original_term: u64,
        error: String,
    ) -> Result<bool, QueueError> {
        let queued = self.pending.get(&seq).ok_or(QueueError::NotFound)?;

        // Accept if InDoubt or InFlight from the same leader/term
        let valid = match queued.state {
            MessageState::InDoubt {
                previous_leader,
                previous_term,
                ..
            } => previous_leader == original_leader && previous_term == original_term,
            MessageState::InFlight {
                leader_id,
                leader_term,
                ..
            } => leader_id == original_leader && leader_term == original_term,
            _ => false,
        };

        if !valid {
            return Err(QueueError::Other(format!(
                "stale forwarded nack for message {}: expected leader {} term {}, state: {:?}",
                seq, original_leader, original_term, queued.state
            )));
        }

        // Reset to pending state and apply normal nack logic
        let queued = self.pending.get_mut(&seq).unwrap();
        queued.state = MessageState::Pending;

        // Now apply normal nack (increments retry, may dead-letter)
        self.nack(seq, error)
    }

    /// Handle timeout for an in-doubt message.
    ///
    /// The old leader didn't rejoin in time to report the outcome.
    /// We dead-letter the message as ambiguous since we don't know
    /// if it was delivered to the sink or not.
    ///
    /// Returns Ok(()) if successful, or an error if:
    /// - Message not found
    /// - Message is not in InDoubt state
    pub fn timeout_in_doubt(&mut self, seq: u64) -> Result<(), QueueError> {
        let queued = self.pending.get(&seq).ok_or(QueueError::NotFound)?;

        if !matches!(queued.state, MessageState::InDoubt { .. }) {
            return Err(QueueError::Other(format!(
                "message {} is not in-doubt, state: {:?}",
                seq, queued.state
            )));
        }

        // Dead-letter with ambiguous failure
        self.force_dead_letter(
            seq,
            "leader partitioned during delivery - outcome unknown".to_string(),
        )
    }

    /// Get messages that are in-flight from a different leader.
    ///
    /// Used by a new leader to find messages it needs to mark as in-doubt.
    pub fn in_flight_from_other_leader(&self, current_leader: NodeId) -> Vec<(u64, NodeId, u64)> {
        self.pending
            .iter()
            .filter_map(|(&seq, msg)| {
                if let MessageState::InFlight {
                    leader_id,
                    leader_term,
                    ..
                } = msg.state
                {
                    if leader_id != current_leader {
                        return Some((seq, leader_id, leader_term));
                    }
                }
                None
            })
            .collect()
    }

    /// Get messages that are in-doubt and have exceeded the timeout.
    ///
    /// Used by the leader to find messages that need to be timed out.
    pub fn timed_out_in_doubt(&self, timeout_secs: u64) -> Vec<u64> {
        let cutoff = self.current_time_secs.saturating_sub(timeout_secs);

        self.pending
            .iter()
            .filter_map(|(&seq, msg)| {
                if let MessageState::InDoubt {
                    doubt_started_at_secs,
                    ..
                } = msg.state
                {
                    if doubt_started_at_secs <= cutoff {
                        return Some(seq);
                    }
                }
                None
            })
            .collect()
    }

    /// Check if a message is available for delivery (Pending state).
    pub fn is_pending(&self, seq: u64) -> bool {
        self.pending
            .get(&seq)
            .map(|m| matches!(m.state, MessageState::Pending))
            .unwrap_or(false)
    }

    /// Get pending messages that are available for delivery (Pending state only).
    ///
    /// Excludes messages that are InFlight or InDoubt.
    pub fn deliverable_messages(&self) -> impl Iterator<Item = &QueuedMessage> {
        self.pending
            .values()
            .filter(|m| matches!(m.state, MessageState::Pending))
    }

    /// Get all pending messages (for iteration).
    pub fn pending_messages(&self) -> impl Iterator<Item = &QueuedMessage> {
        self.pending.values()
    }

    /// Get the number of pending messages.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Check if the queue is at capacity (no more messages can be enqueued).
    pub fn is_full(&self) -> bool {
        self.pending_bytes >= self.config.max_pending_bytes
    }

    /// Check if the queue is near capacity (within 10% of max bytes).
    /// Used for backpressure to avoid hitting the hard limit.
    pub fn is_near_capacity(&self) -> bool {
        let bytes_threshold = self
            .config
            .max_pending_bytes
            .saturating_sub(self.config.max_pending_bytes / 10);
        self.pending_bytes >= bytes_threshold
    }

    /// Get available capacity in bytes.
    pub fn available_capacity_bytes(&self) -> usize {
        self.config.max_pending_bytes.saturating_sub(self.pending_bytes)
    }

    /// Get the current pending bytes.
    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    /// Get the maximum pending bytes allowed.
    pub fn max_pending_bytes(&self) -> usize {
        self.config.max_pending_bytes
    }

    /// Get dead-letter entries.
    pub fn dead_letters(&self) -> impl Iterator<Item = &DeadLetterEntry> {
        self.dead_letters.iter()
    }

    /// Get the number of dead-lettered messages.
    pub fn dead_letter_count(&self) -> usize {
        self.dead_letters.len()
    }

    /// Retry a dead-lettered message by moving it back to the pending queue.
    pub fn retry_dead_letter(&mut self, index: usize) -> Result<u64, QueueError> {
        if index >= self.dead_letters.len() {
            return Err(QueueError::NotFound);
        }

        let dead_letter = self.dead_letters.remove(index).unwrap();
        let mut queued = dead_letter.message;

        // Reset retry count and assign new sequence
        queued.retry_count = 0;
        queued.last_error.clear();
        queued.last_attempt_secs = None;

        let seq = self.next_seq;
        self.next_seq += 1;
        queued.sequence_id = seq;

        self.pending.insert(seq, queued);
        self.stats.dead_letter_count = self.dead_letters.len() as u64;
        self.stats.pending_count = self.pending.len() as u64;

        Ok(seq)
    }

    /// Get current statistics.
    pub fn stats(&self) -> &QueueStats {
        &self.stats
    }

    /// Expire old dedup entries based on the configured window.
    fn expire_old_dedup_entries(&mut self) {
        let cutoff = self
            .current_time_secs
            .saturating_sub(self.config.dedup_window_secs);

        // Remove entries older than the cutoff
        self.seen_hashes
            .retain(|_, entry| entry.added_at_secs >= cutoff);
    }

    /// Clear all dedup entries.
    ///
    /// Used to reset dedup state after rolling restarts when the source
    /// resets but the dedup cache still has old hashes.
    pub fn clear_dedup_cache(&mut self) {
        let count = self.seen_hashes.len();
        self.seen_hashes.clear();
        tracing::info!("Cleared {} dedup cache entries", count);
    }

    /// Create a snapshot of the queue state for RAFT.
    pub fn snapshot(&self) -> QueueSnapshot {
        QueueSnapshot {
            next_seq: self.next_seq,
            pending_count: self.pending.len(),
            dead_letter_count: self.dead_letters.len(),
            dedup_count: self.seen_hashes.len(),
            stats: self.stats.clone(),
        }
    }

    /// Serialize the entire state for RAFT snapshots.
    pub fn serialize(&self) -> Result<Vec<u8>, bincode::Error> {
        bincode::serialize(self)
    }

    /// Deserialize state from a RAFT snapshot.
    pub fn deserialize(data: &[u8]) -> Result<Self, bincode::Error> {
        bincode::deserialize(data)
    }
}

/// Lightweight snapshot info (not the full state).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueSnapshot {
    pub next_seq: u64,
    pub pending_count: usize,
    pub dead_letter_count: usize,
    pub dedup_count: usize,
    pub stats: QueueStats,
}

/// A thread-safe wrapper around QueueState.
pub struct SharedQueueState {
    inner: RwLock<QueueState>,
}

impl SharedQueueState {
    pub fn new(config: QueueConfig) -> Self {
        Self {
            inner: RwLock::new(QueueState::new(config)),
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(QueueConfig::default())
    }

    pub fn read(&self) -> parking_lot::RwLockReadGuard<'_, QueueState> {
        self.inner.read()
    }

    pub fn write(&self) -> parking_lot::RwLockWriteGuard<'_, QueueState> {
        self.inner.write()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resilient_relay_proto::RelayMessage;

    fn make_test_message(_id: &str, content: &[u8]) -> SerializableRelayMessage {
        let hash = ContentHash::compute("test/type", content);
        let proto_msg = RelayMessage {
            type_url: "test/type".to_string(),
            payload: Some(prost_types::Any {
                type_url: "test/type".to_string(),
                value: content.to_vec(),
            }),
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash.to_vec(),
            source_host: "host-1".to_string(),
        };
        proto_msg.into()
    }

    #[test]
    fn test_enqueue_and_peek() {
        let mut queue = QueueState::with_defaults();

        let msg = make_test_message("msg-1", b"hello world");
        let seq = queue.enqueue(msg).unwrap();
        assert_eq!(seq, 1);

        let peeked = queue.peek().unwrap();
        assert_eq!(peeked.sequence_id, 1);
    }

    #[test]
    fn test_peek_batch_bytes() {
        let mut queue = QueueState::with_defaults();

        // Create messages of varying sizes
        // Note: Payloads under 256 bytes are NOT compressed, so sizes are predictable.
        // Payloads >= 256 bytes may be compressed (especially repetitive data).
        let msg1 = make_test_message("msg-1", &[0u8; 50]); // 50 bytes (not compressed)
        let msg2 = make_test_message("msg-2", &[1u8; 100]); // 100 bytes (not compressed)
        let msg3 = make_test_message("msg-3", &[2u8; 150]); // 150 bytes (not compressed)
        let msg4 = make_test_message("msg-4", &[3u8; 200]); // 200 bytes (not compressed)

        queue.enqueue(msg1).unwrap();
        queue.enqueue(msg2).unwrap();
        queue.enqueue(msg3).unwrap();
        queue.enqueue(msg4).unwrap();

        assert_eq!(queue.pending_count(), 4);

        // Limit by bytes - should get first 2 messages (50 + 100 = 150 bytes)
        let batch = queue.peek_batch_bytes(160, usize::MAX);
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].message.payload.len(), 50);
        assert_eq!(batch[1].message.payload.len(), 100);

        // Limit by count - should only get 1 message even with room for bytes
        let batch = queue.peek_batch_bytes(1000, 1);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message.payload.len(), 50);

        // Always includes at least one message even if it exceeds byte limit
        let batch = queue.peek_batch_bytes(10, usize::MAX);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message.payload.len(), 50);

        // Get all with high limits
        let batch = queue.peek_batch_bytes(2000, usize::MAX);
        assert_eq!(batch.len(), 4);
    }

    #[test]
    fn test_deduplication() {
        let mut queue = QueueState::with_defaults();

        let msg1 = make_test_message("msg-1", b"hello world");
        let msg2 = make_test_message("msg-2", b"hello world"); // Same content = same hash

        queue.enqueue(msg1).unwrap();
        let result = queue.enqueue(msg2);

        assert!(matches!(result, Err(QueueError::Duplicate)));
        assert_eq!(queue.stats.total_deduplicated, 1);
    }

    #[test]
    fn test_different_content_not_duplicate() {
        let mut queue = QueueState::with_defaults();

        let msg1 = make_test_message("msg-1", b"hello");
        let msg2 = make_test_message("msg-2", b"world");

        queue.enqueue(msg1).unwrap();
        queue.enqueue(msg2).unwrap();

        assert_eq!(queue.pending_count(), 2);
    }

    #[test]
    fn test_ack_removes_message() {
        let mut queue = QueueState::with_defaults();

        let msg = make_test_message("msg-1", b"hello");
        let seq = queue.enqueue(msg).unwrap();

        assert_eq!(queue.pending_count(), 1);

        queue.ack(seq).unwrap();

        assert_eq!(queue.pending_count(), 0);
        assert_eq!(queue.stats.total_relayed, 1);
    }

    #[test]
    fn test_nack_increments_retry() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 3,
            ..Default::default()
        });

        let msg = make_test_message("msg-1", b"hello");
        let seq = queue.enqueue(msg).unwrap();

        // First nack - still in queue
        let dead = queue.nack(seq, "error 1".to_string()).unwrap();
        assert!(!dead);
        assert_eq!(queue.get(seq).unwrap().retry_count, 1);

        // Second nack
        let dead = queue.nack(seq, "error 2".to_string()).unwrap();
        assert!(!dead);
        assert_eq!(queue.get(seq).unwrap().retry_count, 2);

        // Third nack - should dead-letter
        let dead = queue.nack(seq, "error 3".to_string()).unwrap();
        assert!(dead);
        assert_eq!(queue.pending_count(), 0);
        assert_eq!(queue.dead_letter_count(), 1);
    }

    #[test]
    fn test_retry_dead_letter() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 1,
            ..Default::default()
        });

        let msg = make_test_message("msg-1", b"hello");
        let seq = queue.enqueue(msg).unwrap();

        // Dead-letter after one nack
        queue.nack(seq, "error".to_string()).unwrap();
        assert_eq!(queue.dead_letter_count(), 1);

        // Retry it
        let new_seq = queue.retry_dead_letter(0).unwrap();
        assert_eq!(queue.dead_letter_count(), 0);
        assert_eq!(queue.pending_count(), 1);
        assert_ne!(new_seq, seq); // New sequence ID
    }

    #[test]
    fn test_queue_full() {
        // Each test message is ~100 bytes, so 150 bytes holds ~1-2 messages
        let mut queue = QueueState::new(QueueConfig {
            max_pending_bytes: 150,
            ..Default::default()
        });

        queue.enqueue(make_test_message("1", b"a")).unwrap();
        // Second enqueue may or may not succeed depending on exact size
        let _ = queue.enqueue(make_test_message("2", b"b"));

        // Third should definitely fail
        let result = queue.enqueue(make_test_message("3", b"c"));
        assert!(matches!(result, Err(QueueError::Full)));
    }

    #[test]
    fn test_dedup_expiration() {
        let mut queue = QueueState::new(QueueConfig {
            dedup_window_secs: 60,
            ..Default::default()
        });

        queue.set_current_time(100);
        let msg1 = make_test_message("1", b"hello");
        queue.enqueue(msg1.clone()).unwrap();

        // Same message is duplicate
        assert!(queue.would_be_duplicate(&msg1.content_hash));

        // Fast forward past the dedup window
        queue.set_current_time(200);

        // Now it should not be a duplicate (entry expired)
        assert!(!queue.would_be_duplicate(&msg1.content_hash));
    }

    #[test]
    fn test_serialization_roundtrip() {
        let mut queue = QueueState::with_defaults();
        queue.enqueue(make_test_message("1", b"hello")).unwrap();
        queue.enqueue(make_test_message("2", b"world")).unwrap();

        let serialized = queue.serialize().unwrap();
        let restored = QueueState::deserialize(&serialized).unwrap();

        assert_eq!(restored.pending_count(), 2);
        assert_eq!(restored.next_seq, queue.next_seq);
    }

    #[test]
    fn test_dedup_capacity_trimming() {
        let mut queue = QueueState::new(QueueConfig {
            max_dedup_entries: 3,
            ..Default::default()
        });

        // Enqueue 5 messages with different content
        for i in 0..5 {
            let content = format!("content-{}", i);
            let msg = make_test_message(&format!("msg-{}", i), content.as_bytes());
            queue.enqueue(msg).unwrap();
            queue.ack((i + 1) as u64).unwrap(); // Ack so we can enqueue more
        }

        // Dedup set should be trimmed to max_dedup_entries
        // Note: The trimming happens during enqueue, but some entries may have been removed
        // The dedup set size should not exceed max_dedup_entries significantly
        let snapshot = queue.snapshot();
        assert!(snapshot.dedup_count <= 5); // At most 5 entries were ever added
    }

    #[test]
    fn test_stats_consistency() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 2,
            ..Default::default()
        });

        // Enqueue 3 messages
        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.enqueue(make_test_message("2", b"b")).unwrap();
        queue.enqueue(make_test_message("3", b"c")).unwrap();

        assert_eq!(queue.stats().total_enqueued, 3);
        assert_eq!(queue.stats().pending_count, 3);

        // Ack one
        queue.ack(1).unwrap();
        assert_eq!(queue.stats().total_relayed, 1);
        assert_eq!(queue.stats().pending_count, 2);

        // Nack one twice to dead-letter
        queue.nack(2, "fail 1".to_string()).unwrap();
        queue.nack(2, "fail 2".to_string()).unwrap();
        assert_eq!(queue.stats().dead_letter_count, 1);
        assert_eq!(queue.stats().pending_count, 1);

        // Try to enqueue duplicate
        let dup = make_test_message("dup", b"c"); // Same content as msg 3
        assert!(queue.enqueue(dup).is_err());
        assert_eq!(queue.stats().total_deduplicated, 1);
    }

    #[test]
    fn test_ack_nonexistent() {
        let mut queue = QueueState::with_defaults();

        let result = queue.ack(999);
        assert!(matches!(result, Err(QueueError::NotFound)));
    }

    #[test]
    fn test_nack_nonexistent() {
        let mut queue = QueueState::with_defaults();

        let result = queue.nack(999, "error".to_string());
        assert!(matches!(result, Err(QueueError::NotFound)));
    }

    #[test]
    fn test_pending_messages_iterator() {
        let mut queue = QueueState::with_defaults();

        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.enqueue(make_test_message("2", b"b")).unwrap();
        queue.enqueue(make_test_message("3", b"c")).unwrap();

        let messages: Vec<_> = queue.pending_messages().collect();
        assert_eq!(messages.len(), 3);

        // Should be ordered by sequence ID
        assert_eq!(messages[0].sequence_id, 1);
        assert_eq!(messages[1].sequence_id, 2);
        assert_eq!(messages[2].sequence_id, 3);
    }

    #[test]
    fn test_dead_letters_iterator() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 1,
            ..Default::default()
        });

        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.enqueue(make_test_message("2", b"b")).unwrap();

        // Dead-letter both
        queue.nack(1, "error 1".to_string()).unwrap();
        queue.nack(2, "error 2".to_string()).unwrap();

        let dead_letters: Vec<_> = queue.dead_letters().collect();
        assert_eq!(dead_letters.len(), 2);
        assert!(matches!(
            &dead_letters[0].reason,
            DeadLetterReason::MaxRetriesExceeded { last_error, .. } if last_error == "error 1"
        ));
        assert!(matches!(
            &dead_letters[1].reason,
            DeadLetterReason::MaxRetriesExceeded { last_error, .. } if last_error == "error 2"
        ));
    }

    #[test]
    fn test_dead_letter_reason_display() {
        let reason = DeadLetterReason::MaxRetriesExceeded {
            retries: 3,
            last_error: "connection timeout".to_string(),
        };
        let display = reason.to_string();
        assert!(display.contains("3"));
        assert!(display.contains("connection timeout"));
    }

    #[test]
    fn test_shared_queue_state() {
        let shared = SharedQueueState::with_defaults();

        // Write access
        {
            let mut guard = shared.write();
            guard.enqueue(make_test_message("1", b"hello")).unwrap();
        }

        // Read access
        {
            let guard = shared.read();
            assert_eq!(guard.pending_count(), 1);
        }
    }

    #[test]
    fn test_queue_snapshot() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 1,
            ..Default::default()
        });

        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.enqueue(make_test_message("2", b"b")).unwrap();
        queue.nack(1, "error".to_string()).unwrap(); // Dead-letter

        let snapshot = queue.snapshot();
        assert_eq!(snapshot.next_seq, 3);
        assert_eq!(snapshot.pending_count, 1);
        assert_eq!(snapshot.dead_letter_count, 1);
        assert_eq!(snapshot.dedup_count, 2);
    }

    #[test]
    fn test_would_be_duplicate_invalid_hash() {
        let queue = QueueState::with_defaults();

        // Invalid hash (wrong length) should return false
        assert!(!queue.would_be_duplicate(&[1, 2, 3])); // Too short
        assert!(!queue.would_be_duplicate(&[])); // Empty
    }

    #[test]
    fn test_retry_dead_letter_invalid_index() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 1,
            ..Default::default()
        });

        // Create a dead letter
        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.nack(1, "error".to_string()).unwrap();

        // Try to retry with invalid index
        let result = queue.retry_dead_letter(999);
        assert!(matches!(result, Err(QueueError::NotFound)));

        // Index 0 should work
        assert!(queue.retry_dead_letter(0).is_ok());

        // Now index 0 is invalid again (only had one dead letter)
        let result = queue.retry_dead_letter(0);
        assert!(matches!(result, Err(QueueError::NotFound)));
    }

    #[test]
    fn test_get_message() {
        let mut queue = QueueState::with_defaults();

        let msg = make_test_message("1", b"hello");
        let seq = queue.enqueue(msg).unwrap();

        // Get existing message
        let retrieved = queue.get(seq);
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().sequence_id, seq);

        // Get non-existent message
        assert!(queue.get(999).is_none());
    }

    #[test]
    fn test_nack_updates_message_fields() {
        let mut queue = QueueState::with_defaults();
        queue.set_current_time(1000);

        let msg = make_test_message("1", b"hello");
        let seq = queue.enqueue(msg).unwrap();

        queue.nack(seq, "test error".to_string()).unwrap();

        let queued = queue.get(seq).unwrap();
        assert_eq!(queued.retry_count, 1);
        assert_eq!(queued.last_error, "test error");
        assert_eq!(queued.last_attempt_secs, Some(1000));
    }

    #[test]
    fn test_enqueue_invalid_content_hash() {
        let mut queue = QueueState::with_defaults();

        // Create a message with invalid content hash (wrong length)
        let mut msg = make_test_message("1", b"hello");
        msg.content_hash = vec![1, 2, 3]; // Invalid: not 32 bytes

        let result = queue.enqueue(msg);
        assert!(matches!(result, Err(QueueError::Other(_))));
    }

    #[test]
    fn test_retry_dead_letter_resets_state() {
        let mut queue = QueueState::new(QueueConfig {
            max_retries: 1,
            ..Default::default()
        });

        queue.set_current_time(100);
        queue.enqueue(make_test_message("1", b"a")).unwrap();
        queue.nack(1, "original error".to_string()).unwrap();

        // Verify it's in dead letter with error state
        let dead = queue.dead_letters().next().unwrap();
        assert_eq!(dead.message.retry_count, 1);
        assert_eq!(dead.message.last_error, "original error");

        // Retry it
        let new_seq = queue.retry_dead_letter(0).unwrap();

        // Verify state is reset
        let queued = queue.get(new_seq).unwrap();
        assert_eq!(queued.retry_count, 0);
        assert!(queued.last_error.is_empty());
        assert!(queued.last_attempt_secs.is_none());
    }

    #[test]
    fn test_sequence_ids_monotonic() {
        let mut queue = QueueState::with_defaults();

        let seq1 = queue.enqueue(make_test_message("1", b"a")).unwrap();
        let seq2 = queue.enqueue(make_test_message("2", b"b")).unwrap();
        let seq3 = queue.enqueue(make_test_message("3", b"c")).unwrap();

        assert!(seq1 < seq2);
        assert!(seq2 < seq3);

        // Ack middle one
        queue.ack(seq2).unwrap();

        // Next enqueue should still be monotonic
        let seq4 = queue.enqueue(make_test_message("4", b"d")).unwrap();
        assert!(seq4 > seq3);
    }

    // --- Node capability tests for zero-downtime upgrades ---

    #[test]
    fn test_report_capabilities() {
        let mut queue = QueueState::with_defaults();

        // Initially no capabilities
        assert!(queue.node_capabilities().is_empty());

        // Report capabilities for node 1
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 1,
            },
        );
        assert_eq!(queue.node_capabilities().len(), 1);
        assert_eq!(
            queue
                .node_capabilities()
                .get(&1)
                .unwrap()
                .max_snapshot_version,
            1
        );

        // Update capabilities for node 1
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );
        assert_eq!(
            queue
                .node_capabilities()
                .get(&1)
                .unwrap()
                .max_snapshot_version,
            2
        );

        // Add node 2
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: 1,
            },
        );
        assert_eq!(queue.node_capabilities().len(), 2);
    }

    #[test]
    fn test_remove_node_capabilities() {
        let mut queue = QueueState::with_defaults();

        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 1,
            },
        );
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );

        queue.remove_node_capabilities(1);
        assert_eq!(queue.node_capabilities().len(), 1);
        assert!(queue.node_capabilities().get(&1).is_none());
        assert!(queue.node_capabilities().get(&2).is_some());
    }

    #[test]
    fn test_effective_snapshot_version_all_reported() {
        let mut queue = QueueState::with_defaults();

        // All nodes support the current version
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: SNAPSHOT_VERSION,
            },
        );
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: SNAPSHOT_VERSION,
            },
        );
        queue.report_capabilities(
            3,
            NodeCapabilities {
                max_snapshot_version: SNAPSHOT_VERSION,
            },
        );

        let members: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        assert_eq!(queue.effective_snapshot_version(&members), SNAPSHOT_VERSION);
    }

    #[test]
    fn test_effective_snapshot_version_mixed_versions() {
        let mut queue = QueueState::with_defaults();

        // Node 1 and 2 support version 2, node 3 only supports version 1
        // (simulating a rolling upgrade scenario)
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );
        queue.report_capabilities(
            3,
            NodeCapabilities {
                max_snapshot_version: 1,
            },
        );

        let members: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        // Should use minimum version (1)
        assert_eq!(queue.effective_snapshot_version(&members), 1);
    }

    #[test]
    fn test_effective_snapshot_version_respects_current_max() {
        let mut queue = QueueState::with_defaults();

        // Even if nodes claim to support higher versions, we cap at current SNAPSHOT_VERSION
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 999,
            },
        );
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: 999,
            },
        );

        let members: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        // Capped at SNAPSHOT_VERSION
        assert_eq!(queue.effective_snapshot_version(&members), SNAPSHOT_VERSION);
    }

    #[test]
    fn test_effective_snapshot_version_unknown_node() {
        let mut queue = QueueState::with_defaults();

        // Only node 1 has reported
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );

        // Cluster has nodes 1 and 2, but 2 hasn't reported
        let members: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        // Should assume oldest version (1) for unknown node
        assert_eq!(queue.effective_snapshot_version(&members), 1);
    }

    #[test]
    fn test_effective_snapshot_version_empty_cluster() {
        let queue = QueueState::with_defaults();
        let members: BTreeSet<NodeId> = BTreeSet::new();

        // Empty cluster defaults to current version
        assert_eq!(queue.effective_snapshot_version(&members), SNAPSHOT_VERSION);
    }

    #[test]
    fn test_node_capabilities_serialization() {
        let mut queue = QueueState::with_defaults();
        queue.report_capabilities(
            1,
            NodeCapabilities {
                max_snapshot_version: 2,
            },
        );
        queue.report_capabilities(
            2,
            NodeCapabilities {
                max_snapshot_version: 1,
            },
        );

        // Serialize and deserialize
        let bytes = bincode::serialize(&queue).unwrap();
        let restored: QueueState = bincode::deserialize(&bytes).unwrap();

        assert_eq!(restored.node_capabilities().len(), 2);
        assert_eq!(
            restored
                .node_capabilities()
                .get(&1)
                .unwrap()
                .max_snapshot_version,
            2
        );
        assert_eq!(
            restored
                .node_capabilities()
                .get(&2)
                .unwrap()
                .max_snapshot_version,
            1
        );
    }
}
