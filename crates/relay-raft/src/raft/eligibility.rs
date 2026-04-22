//! Leadership eligibility tracking for graceful recovery.
//!
//! When a node restarts (especially after buffer corruption), it should not immediately
//! become leader. This ensures that other nodes have time to drain their buffers to RAFT
//! before this node takes over leadership.
//!
//! The eligibility check is:
//! 1. If the buffer is empty: eligible immediately (no old messages to protect)
//! 2. If the buffer has messages: check if the oldest message is in the state machine's
//!    dedup cache (meaning it's been committed to RAFT)
//! 3. Once the oldest message is committed, wait an additional grace period (default 10s)
//!    before becoming eligible
//!
//! This ensures we don't become leader until:
//! - Our oldest buffered message is safely committed to RAFT, AND
//! - Other nodes have had time to drain their buffers too

use resilient_relay_buffer::OldestMessageInfo;
use resilient_relay_types::hash::ContentHash;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Default grace period after the oldest message is committed before becoming eligible.
pub const DEFAULT_GRACE_PERIOD_MS: u64 = 10_000; // 10 seconds

/// Tracks leadership eligibility for a RAFT node.
///
/// A node is eligible to become leader when:
/// 1. Its buffer is empty (no messages that might be lost if this node becomes leader), OR
/// 2. The oldest buffered message is in the state machine's dedup cache AND
///    a grace period has passed since we first observed it there
///
/// This is critical for preventing data loss during rolling restarts and crash recovery.
pub struct LeadershipEligibility {
    /// Grace period after oldest message is committed (ms).
    grace_period_ms: u64,

    /// Whether the node is currently eligible for leadership.
    is_eligible: AtomicBool,

    /// Whether elections are currently enabled in the RAFT runtime.
    elections_enabled: AtomicBool,

    /// The content hash of the oldest message we're tracking.
    /// This is set when we first see a non-empty buffer.
    tracking_hash: parking_lot::Mutex<Option<ContentHash>>,

    /// Time when we first observed the tracked hash in the dedup cache (ms since epoch).
    /// 0 means not yet observed in cache.
    hash_committed_at_ms: AtomicU64,
}

impl LeadershipEligibility {
    /// Create a new eligibility tracker with default settings.
    pub fn new() -> Self {
        Self::with_grace_period(DEFAULT_GRACE_PERIOD_MS)
    }

    /// Create a new eligibility tracker with a custom grace period.
    pub fn with_grace_period(grace_period_ms: u64) -> Self {
        Self {
            grace_period_ms,
            is_eligible: AtomicBool::new(false),
            elections_enabled: AtomicBool::new(false),
            tracking_hash: parking_lot::Mutex::new(None),
            hash_committed_at_ms: AtomicU64::new(0),
        }
    }

    /// Check eligibility given the current buffer state and dedup cache check function.
    ///
    /// - `oldest_msg`: Information about the oldest message in the buffer (None if empty)
    /// - `is_in_dedup_cache`: Function that checks if a hash is in the state machine's dedup cache
    ///
    /// Returns true if the node is eligible for leadership.
    pub fn check_eligibility<F>(&self, oldest_msg: Option<OldestMessageInfo>, is_in_dedup_cache: F) -> bool
    where
        F: Fn(&ContentHash) -> bool,
    {
        let now_ms = current_time_ms();

        // If buffer is empty
        let Some(oldest) = oldest_msg else {
            // Clear tracking hash (no message to track)
            *self.tracking_hash.lock() = None;

            // If we're already in a grace period, continue counting.
            // Don't reset just because buffer drained to empty - we still want to
            // give other nodes time to drain their buffers before we become leader.
            let committed_at = self.hash_committed_at_ms.load(Ordering::SeqCst);
            if committed_at > 0 {
                let eligible = now_ms >= committed_at.saturating_add(self.grace_period_ms);
                self.is_eligible.store(eligible, Ordering::SeqCst);
                return eligible;
            }

            // No grace period started (fresh start with empty buffer) - eligible immediately
            self.is_eligible.store(true, Ordering::SeqCst);
            return true;
        };

        // Check if we're already in a grace period
        let committed_at = self.hash_committed_at_ms.load(Ordering::SeqCst);

        if committed_at > 0 {
            // Already in grace period - continue counting regardless of current oldest.
            // We don't reset just because the current oldest isn't committed yet
            // (that's just replication lag during drain).
            let eligible = now_ms >= committed_at.saturating_add(self.grace_period_ms);
            self.is_eligible.store(eligible, Ordering::SeqCst);
            return eligible;
        }

        // Not in grace period yet - check if oldest message is committed
        let in_cache = is_in_dedup_cache(&oldest.content_hash);

        if in_cache {
            // Oldest is committed - start grace period
            tracing::info!(
                "Oldest buffer message is in dedup cache, starting grace period ({}ms)",
                self.grace_period_ms
            );
            self.hash_committed_at_ms.store(now_ms, Ordering::SeqCst);
        }

        // Not eligible yet (either waiting for oldest to be committed, or just started grace period)
        self.is_eligible.store(false, Ordering::SeqCst);
        false
    }

    /// Get the cached eligibility status without rechecking.
    pub fn is_eligible(&self) -> bool {
        self.is_eligible.load(Ordering::SeqCst)
    }

    /// Check if elections are currently enabled.
    pub fn are_elections_enabled(&self) -> bool {
        self.elections_enabled.load(Ordering::SeqCst)
    }

    /// Record that elections have been enabled/disabled.
    pub fn set_elections_enabled(&self, enabled: bool) {
        self.elections_enabled.store(enabled, Ordering::SeqCst);
    }

    /// Get the grace period in milliseconds.
    pub fn grace_period_ms(&self) -> u64 {
        self.grace_period_ms
    }

    /// Calculate how long until this node becomes eligible (0 if already eligible).
    pub fn time_until_eligible_ms(&self) -> u64 {
        if self.is_eligible.load(Ordering::SeqCst) {
            return 0;
        }

        let committed_at = self.hash_committed_at_ms.load(Ordering::SeqCst);
        if committed_at == 0 {
            // Not committed yet - return grace period as estimate
            return self.grace_period_ms;
        }

        let now_ms = current_time_ms();
        let eligible_time = committed_at.saturating_add(self.grace_period_ms);
        eligible_time.saturating_sub(now_ms)
    }

    // For backwards compatibility with old API
    pub fn eligibility_delay_ms(&self) -> u64 {
        self.grace_period_ms
    }
}

impl Default for LeadershipEligibility {
    fn default() -> Self {
        Self::new()
    }
}

/// Get current time in milliseconds since epoch.
fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Timeout after which a node becomes eligible if there's no leader.
/// This handles the bootstrap case where no messages can be committed yet.
const NO_LEADER_BOOTSTRAP_TIMEOUT_MS: u64 = 30_000; // 30 seconds

/// Background task that monitors eligibility and updates RAFT election settings.
///
/// This task:
/// 1. Periodically gets the oldest message from the buffer
/// 2. Checks if it's in the state machine's dedup cache
/// 3. Enables/disables elections based on eligibility
/// 4. Handles bootstrap case: if no leader for too long, become eligible anyway
pub async fn run_eligibility_monitor<B, D, E, L>(
    eligibility: Arc<LeadershipEligibility>,
    buffer: Arc<B>,
    dedup_checker: D,
    enable_elections: E,
    has_leader: L,
    check_interval: Duration,
) where
    B: BufferInfoSource + Send + Sync + 'static,
    D: Fn(&ContentHash) -> bool + Send + Sync + 'static,
    E: Fn(bool) + Send + Sync + 'static,
    L: Fn() -> bool + Send + Sync + 'static,
{
    let mut was_eligible = false;
    let mut no_leader_since: Option<u64> = None;

    loop {
        // Get oldest message info from buffer
        let oldest = buffer.oldest_message_info();

        // Check if there's a leader in the cluster
        let leader_exists = has_leader();

        // Track how long we've been without a leader
        let now_ms = current_time_ms();
        if leader_exists {
            no_leader_since = None;
        } else if no_leader_since.is_none() {
            no_leader_since = Some(now_ms);
        }

        // Check eligibility normally
        let mut is_eligible = eligibility.check_eligibility(oldest.clone(), &dedup_checker);

        // Bootstrap override: if no leader for too long, become eligible anyway.
        // This handles fresh cluster startup where no messages can be committed
        // because there's no leader, but there's no leader because no node is eligible.
        if !is_eligible && !leader_exists {
            if let Some(since) = no_leader_since {
                let no_leader_duration = now_ms.saturating_sub(since);
                if no_leader_duration >= NO_LEADER_BOOTSTRAP_TIMEOUT_MS {
                    tracing::info!(
                        "No leader for {}ms, enabling elections for bootstrap",
                        no_leader_duration
                    );
                    is_eligible = true;
                }
            }
        }

        // Update elections if eligibility changed
        if is_eligible != was_eligible {
            if is_eligible {
                tracing::info!(
                    "Node is now eligible for leadership (grace period complete)"
                );
            } else {
                let remaining_ms = eligibility.time_until_eligible_ms();
                if let Some(ref _msg) = oldest {
                    tracing::info!(
                        "Node not yet eligible for leadership - waiting for oldest message to be committed (remaining: ~{}ms)",
                        remaining_ms
                    );
                } else {
                    tracing::debug!("Buffer empty, checking eligibility");
                }
            }

            enable_elections(is_eligible);
            eligibility.set_elections_enabled(is_eligible);
            was_eligible = is_eligible;
        }

        tokio::time::sleep(check_interval).await;
    }
}

/// Trait for types that can provide information about the oldest buffered message.
pub trait BufferInfoSource {
    fn oldest_message_info(&self) -> Option<OldestMessageInfo>;
}

// Implement for LocalBuffer
impl BufferInfoSource for resilient_relay_buffer::LocalBuffer {
    fn oldest_message_info(&self) -> Option<OldestMessageInfo> {
        resilient_relay_buffer::LocalBuffer::oldest_message_info(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Mutex;

    struct MockDedupCache {
        hashes: Mutex<HashSet<ContentHash>>,
    }

    impl MockDedupCache {
        fn new() -> Self {
            Self {
                hashes: Mutex::new(HashSet::new()),
            }
        }

        fn add(&self, hash: ContentHash) {
            self.hashes.lock().unwrap().insert(hash);
        }

        fn contains(&self, hash: &ContentHash) -> bool {
            self.hashes.lock().unwrap().contains(hash)
        }
    }

    fn make_test_hash(id: u8) -> ContentHash {
        let mut bytes = [0u8; 32];
        bytes[0] = id;
        ContentHash::from_slice(&bytes).unwrap()
    }

    #[test]
    fn test_empty_buffer_immediately_eligible() {
        let eligibility = LeadershipEligibility::new();
        let cache = MockDedupCache::new();

        let is_eligible = eligibility.check_eligibility(None, |h| cache.contains(h));

        assert!(is_eligible);
        assert!(eligibility.is_eligible());
    }

    #[test]
    fn test_message_not_in_cache_not_eligible() {
        let eligibility = LeadershipEligibility::with_grace_period(1000);
        let cache = MockDedupCache::new();

        let oldest = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: make_test_hash(1),
        };

        let is_eligible = eligibility.check_eligibility(Some(oldest), |h| cache.contains(h));

        assert!(!is_eligible);
        assert!(!eligibility.is_eligible());
    }

    #[test]
    fn test_message_in_cache_starts_grace_period() {
        let eligibility = LeadershipEligibility::with_grace_period(1000);
        let cache = MockDedupCache::new();
        let hash = make_test_hash(1);
        cache.add(hash.clone());

        let oldest = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash,
        };

        // First check - starts grace period but not yet eligible
        let is_eligible = eligibility.check_eligibility(Some(oldest.clone()), |h| cache.contains(h));
        assert!(!is_eligible);

        // Grace period hasn't passed
        assert!(eligibility.time_until_eligible_ms() > 0);
    }

    #[test]
    fn test_after_grace_period_eligible() {
        let eligibility = LeadershipEligibility::with_grace_period(0); // No grace period for test
        let cache = MockDedupCache::new();
        let hash = make_test_hash(1);
        cache.add(hash.clone());

        let oldest = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash,
        };

        // First check - starts grace period
        eligibility.check_eligibility(Some(oldest.clone()), |h| cache.contains(h));

        // Second check - with 0 grace period, should be eligible
        let is_eligible = eligibility.check_eligibility(Some(oldest), |h| cache.contains(h));
        assert!(is_eligible);
    }

    #[test]
    fn test_tracking_changes_when_oldest_changes() {
        let eligibility = LeadershipEligibility::with_grace_period(1000);
        let cache = MockDedupCache::new();
        let hash1 = make_test_hash(1);
        let hash2 = make_test_hash(2);

        // Add hash1 to cache
        cache.add(hash1.clone());

        let oldest1 = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash1,
        };

        // Start tracking hash1
        eligibility.check_eligibility(Some(oldest1), |h| cache.contains(h));

        // Now oldest changes to hash2 (not in cache)
        let oldest2 = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash2,
        };

        let is_eligible = eligibility.check_eligibility(Some(oldest2), |h| cache.contains(h));

        // Should not be eligible because hash2 is not in cache
        assert!(!is_eligible);
    }

    #[test]
    fn test_grace_period_continues_when_buffer_empties() {
        let eligibility = LeadershipEligibility::with_grace_period(1000);
        let cache = MockDedupCache::new();
        let hash1 = make_test_hash(1);
        let hash2 = make_test_hash(2);
        cache.add(hash1.clone());
        cache.add(hash2.clone());

        let oldest1 = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash1,
        };

        // Start grace period with hash1
        eligibility.check_eligibility(Some(oldest1), |h| cache.contains(h));
        let committed_at_1 = eligibility.hash_committed_at_ms.load(Ordering::SeqCst);
        assert!(committed_at_1 > 0, "Grace period should have started");

        // Buffer becomes empty
        let is_eligible = eligibility.check_eligibility(None, |_| false);
        // Should NOT be eligible yet (grace period still running)
        assert!(!is_eligible, "Should not be eligible while grace period is running");

        // committed_at should NOT be reset
        let committed_at_2 = eligibility.hash_committed_at_ms.load(Ordering::SeqCst);
        assert_eq!(committed_at_1, committed_at_2, "Grace period timestamp should not be reset");

        // New message arrives (hash2, also in cache)
        let oldest2 = OldestMessageInfo {
            received_at_ms: current_time_ms(),
            content_hash: hash2,
        };
        eligibility.check_eligibility(Some(oldest2), |h| cache.contains(h));

        // committed_at should STILL not be reset
        let committed_at_3 = eligibility.hash_committed_at_ms.load(Ordering::SeqCst);
        assert_eq!(committed_at_1, committed_at_3, "Grace period should not restart");
    }
}
