//! Sliding window deduplication for exactly-once message delivery.
//!
//! This module provides utilities for implementing exactly-once delivery semantics
//! at the receiver side. The sender includes monotonically increasing sequence IDs,
//! and the receiver tracks which sequences have been processed.
//!
//! ## Usage
//!
//! ```ignore
//! use resilient_relay_core::SlidingWindowDedup;
//!
//! let mut dedup = SlidingWindowDedup::new();
//!
//! // Process incoming messages
//! for msg in batch {
//!     if dedup.is_duplicate(msg.sequence_id) {
//!         // Skip - already processed
//!         continue;
//!     }
//!
//!     // Process the message
//!     process(msg)?;
//!
//!     // Mark as processed
//!     dedup.mark_processed(msg.sequence_id);
//! }
//!
//! // Return high water mark to sender
//! response.success_up_to_sequence = dedup.high_water_mark();
//! ```

use std::sync::atomic::{AtomicU64, Ordering};

/// Simple sliding window deduplication tracker.
///
/// This implements the receiver side of exactly-once delivery:
/// - Tracks the highest sequence ID successfully processed (high water mark)
/// - Any sequence <= high_water_mark is considered a duplicate
/// - Assumes in-order processing (no gaps)
///
/// For more complex scenarios with out-of-order processing, see `WindowedDedup`.
#[derive(Debug)]
pub struct SlidingWindowDedup {
    /// Highest sequence ID successfully processed.
    /// All sequences <= this value are considered duplicates.
    high_water_mark: AtomicU64,
}

impl Default for SlidingWindowDedup {
    fn default() -> Self {
        Self::new()
    }
}

impl SlidingWindowDedup {
    /// Create a new dedup tracker with high water mark at 0.
    pub fn new() -> Self {
        Self {
            high_water_mark: AtomicU64::new(0),
        }
    }

    /// Create a new dedup tracker initialized to a specific high water mark.
    ///
    /// Use this when restoring state after a restart.
    pub fn with_high_water_mark(hwm: u64) -> Self {
        Self {
            high_water_mark: AtomicU64::new(hwm),
        }
    }

    /// Get the current high water mark.
    pub fn high_water_mark(&self) -> u64 {
        self.high_water_mark.load(Ordering::SeqCst)
    }

    /// Check if a sequence ID is a duplicate (already processed).
    ///
    /// Returns `true` if `seq <= high_water_mark`.
    pub fn is_duplicate(&self, seq: u64) -> bool {
        seq <= self.high_water_mark.load(Ordering::SeqCst)
    }

    /// Mark a sequence ID as processed.
    ///
    /// Updates the high water mark if `seq > current_hwm`.
    /// Returns `true` if the high water mark was updated.
    pub fn mark_processed(&self, seq: u64) -> bool {
        let mut current = self.high_water_mark.load(Ordering::SeqCst);
        loop {
            if seq <= current {
                return false; // Already processed or older
            }
            match self.high_water_mark.compare_exchange_weak(
                current,
                seq,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

}


/// Windowed deduplication tracker for out-of-order processing.
///
/// Unlike `SlidingWindowDedup`, this can handle messages arriving out of order
/// within a fixed window size. Uses a bitmap to track which sequences in the
/// window have been processed.
///
/// Window semantics:
/// - Sequences < base are considered duplicates (already processed)
/// - Sequences in [base, base + window_size) are tracked in the bitmap
/// - Sequences >= base + window_size are too far ahead (shouldn't happen with flow control)
#[derive(Debug)]
pub struct WindowedDedup {
    /// Base of the window (lowest unprocessed sequence).
    base: u64,
    /// Window size in number of sequences.
    window_size: usize,
    /// Bitmap tracking which sequences in the window have been received.
    /// Bit i is set if sequence (base + i) has been processed.
    received: Vec<bool>,
}

impl WindowedDedup {
    /// Create a new windowed dedup tracker.
    ///
    /// `window_size` determines how many out-of-order messages can be tracked.
    /// A typical value is 2x the maximum batch size.
    pub fn new(window_size: usize) -> Self {
        Self {
            base: 0,
            window_size,
            received: vec![false; window_size],
        }
    }

    /// Create a windowed dedup tracker with a specific base sequence.
    pub fn with_base(base: u64, window_size: usize) -> Self {
        Self {
            base,
            window_size,
            received: vec![false; window_size],
        }
    }

    /// Get the current base (lowest unprocessed sequence).
    pub fn base(&self) -> u64 {
        self.base
    }

    /// Get the high water mark (highest contiguous processed sequence).
    ///
    /// This is `base - 1` if no gaps, or the highest sequence before the first gap.
    pub fn high_water_mark(&self) -> u64 {
        if self.base == 0 {
            return 0;
        }
        self.base - 1
    }

    /// Check the status of a sequence ID.
    pub fn check(&self, seq: u64) -> SequenceStatus {
        if seq < self.base {
            SequenceStatus::Duplicate
        } else if seq >= self.base + self.window_size as u64 {
            SequenceStatus::TooFarAhead
        } else {
            let idx = (seq - self.base) as usize;
            if self.received[idx] {
                SequenceStatus::Duplicate
            } else {
                SequenceStatus::New
            }
        }
    }

    /// Mark a sequence as processed.
    ///
    /// Returns the status of the sequence before marking.
    pub fn mark_processed(&mut self, seq: u64) -> SequenceStatus {
        let status = self.check(seq);

        if matches!(status, SequenceStatus::New) {
            let idx = (seq - self.base) as usize;
            self.received[idx] = true;

            // Advance base if we can
            self.advance_base();
        }

        status
    }

    /// Advance the base as far as possible (skip contiguous processed sequences).
    fn advance_base(&mut self) {
        while !self.received.is_empty() && self.received[0] {
            self.received.remove(0);
            self.received.push(false);
            self.base += 1;
        }
    }
}

/// Status of a sequence ID in the windowed dedup tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceStatus {
    /// Sequence is new and should be processed.
    New,
    /// Sequence has already been processed (duplicate).
    Duplicate,
    /// Sequence is too far ahead of the window.
    TooFarAhead,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sliding_window_basic() {
        let dedup = SlidingWindowDedup::new();

        assert!(!dedup.is_duplicate(1));
        assert!(!dedup.is_duplicate(2));

        dedup.mark_processed(1);
        assert_eq!(dedup.high_water_mark(), 1);

        assert!(dedup.is_duplicate(1));
        assert!(!dedup.is_duplicate(2));

        dedup.mark_processed(2);
        assert_eq!(dedup.high_water_mark(), 2);

        assert!(dedup.is_duplicate(1));
        assert!(dedup.is_duplicate(2));
        assert!(!dedup.is_duplicate(3));
    }

    #[test]
    fn test_sliding_window_out_of_order() {
        let dedup = SlidingWindowDedup::new();

        // Process seq 3 first
        dedup.mark_processed(3);
        assert_eq!(dedup.high_water_mark(), 3);

        // Seq 1 and 2 are now duplicates (below hwm)
        assert!(dedup.is_duplicate(1));
        assert!(dedup.is_duplicate(2));
        assert!(dedup.is_duplicate(3));
        assert!(!dedup.is_duplicate(4));
    }

    #[test]
    fn test_sliding_window_concurrent() {
        use std::sync::Arc;
        use std::thread;

        let dedup = Arc::new(SlidingWindowDedup::new());
        let mut handles = vec![];

        // Spawn threads to mark sequences concurrently
        for i in 1..=100 {
            let dedup = Arc::clone(&dedup);
            handles.push(thread::spawn(move || {
                dedup.mark_processed(i);
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // High water mark should be 100
        assert_eq!(dedup.high_water_mark(), 100);

        // All sequences 1-100 should be duplicates
        for i in 1..=100 {
            assert!(dedup.is_duplicate(i));
        }
    }

    #[test]
    fn test_sliding_window_restore() {
        let dedup = SlidingWindowDedup::with_high_water_mark(50);

        assert_eq!(dedup.high_water_mark(), 50);
        assert!(dedup.is_duplicate(50));
        assert!(dedup.is_duplicate(1));
        assert!(!dedup.is_duplicate(51));
    }

    #[test]
    fn test_windowed_dedup_basic() {
        // Window starting at sequence 1 (typical for RAFT queue)
        let mut dedup = WindowedDedup::with_base(1, 10);

        assert_eq!(dedup.check(1), SequenceStatus::New);
        assert_eq!(dedup.check(5), SequenceStatus::New);

        dedup.mark_processed(1);
        assert_eq!(dedup.base(), 2); // Advanced past 1
        assert_eq!(dedup.check(1), SequenceStatus::Duplicate);

        // Process 4 before 2 and 3 (out of order)
        dedup.mark_processed(4);
        assert_eq!(dedup.base(), 2); // Can't advance - 2 and 3 are missing
        assert_eq!(dedup.check(4), SequenceStatus::Duplicate);
        assert_eq!(dedup.check(2), SequenceStatus::New);
        assert_eq!(dedup.check(3), SequenceStatus::New);

        // Now process 2
        dedup.mark_processed(2);
        assert_eq!(dedup.base(), 3); // Advanced past 2 (but not 3)

        // Now process 3
        dedup.mark_processed(3);
        assert_eq!(dedup.base(), 5); // Advanced past 3 and 4
    }

    #[test]
    fn test_windowed_dedup_too_far_ahead() {
        let dedup = WindowedDedup::new(5);

        assert_eq!(dedup.check(1), SequenceStatus::New);
        assert_eq!(dedup.check(4), SequenceStatus::New);
        assert_eq!(dedup.check(5), SequenceStatus::TooFarAhead); // Beyond window
    }

    #[test]
    fn test_batch_process() {
        let dedup = SlidingWindowDedup::new();

        // Simulate processing a batch manually
        let sequences = [1u64, 2, 3];
        let mut success_count = 0u32;
        let mut duplicate_count = 0u32;
        let mut success_up_to = 0u64;

        for seq in sequences {
            if dedup.is_duplicate(seq) {
                duplicate_count += 1;
                continue;
            }
            // "Process" the message (always succeeds)
            dedup.mark_processed(seq);
            success_count += 1;
            success_up_to = seq;
        }

        assert_eq!(success_count, 3);
        assert_eq!(duplicate_count, 0);
        assert_eq!(success_up_to, 3);

        // Process same sequences again - all duplicates
        success_count = 0;
        duplicate_count = 0;

        for seq in sequences {
            if dedup.is_duplicate(seq) {
                duplicate_count += 1;
                continue;
            }
            dedup.mark_processed(seq);
            success_count += 1;
        }

        assert_eq!(success_count, 0);
        assert_eq!(duplicate_count, 3);
    }

    #[test]
    fn test_batch_process_with_error() {
        let dedup = SlidingWindowDedup::new();

        // Simulate a batch where the second message fails
        let sequences = [1u64, 2, 3];
        let mut success_count = 0u32;
        let mut duplicate_count = 0u32;
        let mut success_up_to = dedup.high_water_mark();
        let mut error: Option<&str> = None;

        for seq in sequences {
            if dedup.is_duplicate(seq) {
                duplicate_count += 1;
                continue;
            }

            // Simulate: seq 2 fails
            let result: Result<(), &str> = if seq == 2 {
                Err("processing failed")
            } else {
                Ok(())
            };

            match result {
                Ok(()) => {
                    dedup.mark_processed(seq);
                    success_count += 1;
                    success_up_to = seq;
                }
                Err(e) => {
                    error = Some(e);
                    break; // Fail-fast
                }
            }
        }

        assert_eq!(success_count, 1);
        assert_eq!(duplicate_count, 0);
        assert_eq!(success_up_to, 1);
        assert_eq!(error, Some("processing failed"));
    }
}
