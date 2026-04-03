//! Adaptive batch sizing based on observed throughput and latency.
//!
//! This module provides dynamic batch size calculation based on observed
//! performance characteristics. The goal is to find a batch size that balances:
//!
//! - **Throughput**: Larger batches amortize per-batch overhead (RPC setup,
//!   RAFT commits, etc.)
//! - **Latency**: Smaller batches reduce time-to-completion for individual
//!   messages
//!
//! The tracker uses exponentially weighted moving averages (EWMA) of latency
//! and throughput to smooth out noise and adapt to changing conditions.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;

/// Configuration for adaptive batch sizing.
#[derive(Debug, Clone)]
pub struct BatchSizingConfig {
    /// Number of samples to keep in the sliding window.
    pub window_size: usize,

    /// Minimum batch size in bytes.
    pub min_batch_bytes: usize,

    /// Maximum batch size in bytes.
    pub max_batch_bytes: usize,

    /// Smoothing factor for EWMA (0.0-1.0, higher = more weight to recent samples).
    pub ewma_alpha: f64,

    /// How often to recalculate the optimal batch size.
    pub recalc_interval: Duration,

    /// Target batches in flight. Higher values favor throughput over latency.
    /// A value of 1.0 means we size batches to complete one batch per RTT.
    /// A value of 2.0 means we size batches assuming 2 batches in flight.
    pub pipeline_factor: f64,
}

impl Default for BatchSizingConfig {
    fn default() -> Self {
        Self {
            window_size: 100,
            min_batch_bytes: 64 * 1024,        // 64 KB
            max_batch_bytes: 16 * 1024 * 1024, // 16 MB
            ewma_alpha: 0.2,
            recalc_interval: Duration::from_secs(1),
            pipeline_factor: 1.0,
        }
    }
}

/// A single latency/throughput sample.
#[derive(Debug, Clone)]
struct Sample {
    /// Round-trip time in microseconds.
    rtt_us: u64,
    /// Bytes transferred in this sample.
    bytes: u64,
    /// When this sample was recorded.
    #[allow(dead_code)]
    timestamp: Instant,
}

/// Tracks batch performance and calculates optimal batch sizes.
///
/// Thread-safe - can be shared across async tasks.
#[derive(Debug)]
pub struct BatchSizeTracker {
    config: BatchSizingConfig,

    /// Recent latency/throughput samples.
    samples: RwLock<VecDeque<Sample>>,

    /// EWMA of RTT in microseconds.
    ewma_rtt_us: AtomicU64,

    /// EWMA of throughput in bytes/sec.
    ewma_throughput_bps: AtomicU64,

    /// Current optimal batch size in bytes.
    optimal_batch_bytes: AtomicU64,

    /// Last time we recalculated the optimal batch size.
    last_recalc: RwLock<Instant>,
}

impl BatchSizeTracker {
    /// Create a new batch size tracker with the given configuration.
    pub fn new(config: BatchSizingConfig) -> Self {
        let initial_batch = config.min_batch_bytes as u64;
        Self {
            config,
            samples: RwLock::new(VecDeque::new()),
            ewma_rtt_us: AtomicU64::new(10_000), // 10ms default
            ewma_throughput_bps: AtomicU64::new(100 * 1024 * 1024), // 100 MB/s default
            optimal_batch_bytes: AtomicU64::new(initial_batch),
            last_recalc: RwLock::new(Instant::now()),
        }
    }

    /// Create a new batch size tracker with default configuration.
    pub fn with_defaults() -> Self {
        Self::new(BatchSizingConfig::default())
    }

    /// Record a completed batch transfer for throughput/latency tracking.
    ///
    /// Call this after each batch relay to the sink completes.
    pub fn record_transfer(&self, bytes_transferred: usize, rtt: Duration) {
        let rtt_us = rtt.as_micros() as u64;
        let bytes = bytes_transferred as u64;

        // Add sample to window
        {
            let mut samples = self.samples.write();
            samples.push_back(Sample {
                rtt_us,
                bytes,
                timestamp: Instant::now(),
            });

            // Trim to window size
            while samples.len() > self.config.window_size {
                samples.pop_front();
            }
        }

        // Update EWMA for RTT
        let alpha = self.config.ewma_alpha;
        let old_rtt = self.ewma_rtt_us.load(Ordering::Relaxed) as f64;
        let new_rtt = (alpha * rtt_us as f64 + (1.0 - alpha) * old_rtt) as u64;
        self.ewma_rtt_us.store(new_rtt, Ordering::Relaxed);

        // Update EWMA for throughput (bytes/sec)
        if rtt_us > 0 {
            let throughput = (bytes as f64 / rtt_us as f64) * 1_000_000.0;
            let old_tp = self.ewma_throughput_bps.load(Ordering::Relaxed) as f64;
            let new_tp = (alpha * throughput + (1.0 - alpha) * old_tp) as u64;
            self.ewma_throughput_bps.store(new_tp, Ordering::Relaxed);
        }

        // Recalculate optimal batch size if interval has passed
        self.maybe_recalculate();
    }

    /// Get the current optimal batch size in bytes.
    pub fn optimal_batch_bytes(&self) -> usize {
        self.optimal_batch_bytes.load(Ordering::Relaxed) as usize
    }

    /// Get the current estimated RTT.
    pub fn estimated_rtt(&self) -> Duration {
        Duration::from_micros(self.ewma_rtt_us.load(Ordering::Relaxed))
    }

    /// Get the current estimated throughput in bytes/sec.
    pub fn estimated_throughput_bps(&self) -> u64 {
        self.ewma_throughput_bps.load(Ordering::Relaxed)
    }

    /// Force recalculation of optimal batch size.
    ///
    /// The optimal batch size is calculated as:
    ///   throughput * rtt * pipeline_factor
    ///
    /// This represents the amount of data we can send during one RTT,
    /// scaled by the pipeline factor.
    pub fn recalculate(&self) {
        let rtt_secs = self.ewma_rtt_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let throughput = self.ewma_throughput_bps.load(Ordering::Relaxed) as f64;

        // Calculate: how many bytes can we process in one RTT?
        let bytes_per_rtt = (throughput * rtt_secs * self.config.pipeline_factor) as usize;

        // Clamp to configured bounds
        let optimal = bytes_per_rtt
            .max(self.config.min_batch_bytes)
            .min(self.config.max_batch_bytes);

        self.optimal_batch_bytes
            .store(optimal as u64, Ordering::Relaxed);

        *self.last_recalc.write() = Instant::now();
    }

    /// Recalculate if enough time has passed.
    fn maybe_recalculate(&self) {
        let last = *self.last_recalc.read();
        if last.elapsed() >= self.config.recalc_interval {
            self.recalculate();
        }
    }

    /// Get statistics about recent samples.
    pub fn stats(&self) -> BatchSizingStats {
        let samples = self.samples.read();

        if samples.is_empty() {
            return BatchSizingStats::default();
        }

        let rtts: Vec<u64> = samples.iter().map(|s| s.rtt_us).collect();
        let avg_rtt = rtts.iter().sum::<u64>() / rtts.len() as u64;
        let min_rtt = *rtts.iter().min().unwrap_or(&0);
        let max_rtt = *rtts.iter().max().unwrap_or(&0);

        // P50, P95, P99
        let mut sorted_rtts = rtts.clone();
        sorted_rtts.sort();
        let p50 = sorted_rtts.get(sorted_rtts.len() / 2).copied().unwrap_or(0);
        let p95 = sorted_rtts
            .get(sorted_rtts.len() * 95 / 100)
            .copied()
            .unwrap_or(0);
        let p99 = sorted_rtts
            .get(sorted_rtts.len() * 99 / 100)
            .copied()
            .unwrap_or(0);

        let total_bytes: u64 = samples.iter().map(|s| s.bytes).sum();

        BatchSizingStats {
            sample_count: samples.len(),
            avg_rtt_us: avg_rtt,
            min_rtt_us: min_rtt,
            max_rtt_us: max_rtt,
            p50_rtt_us: p50,
            p95_rtt_us: p95,
            p99_rtt_us: p99,
            total_bytes_transferred: total_bytes,
            ewma_rtt_us: self.ewma_rtt_us.load(Ordering::Relaxed),
            ewma_throughput_bps: self.ewma_throughput_bps.load(Ordering::Relaxed),
            optimal_batch_bytes: self.optimal_batch_bytes(),
        }
    }
}

/// Statistics from the batch size tracker.
#[derive(Debug, Clone, Default)]
pub struct BatchSizingStats {
    pub sample_count: usize,
    pub avg_rtt_us: u64,
    pub min_rtt_us: u64,
    pub max_rtt_us: u64,
    pub p50_rtt_us: u64,
    pub p95_rtt_us: u64,
    pub p99_rtt_us: u64,
    pub total_bytes_transferred: u64,
    pub ewma_rtt_us: u64,
    pub ewma_throughput_bps: u64,
    pub optimal_batch_bytes: usize,
}

/// Create a shared batch size tracker.
pub fn shared_tracker(config: BatchSizingConfig) -> Arc<BatchSizeTracker> {
    Arc::new(BatchSizeTracker::new(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tracker_creation() {
        let tracker = BatchSizeTracker::with_defaults();
        assert!(tracker.optimal_batch_bytes() >= 64 * 1024);
    }

    #[test]
    fn test_record_transfer_updates_ewma() {
        let tracker = BatchSizeTracker::new(BatchSizingConfig {
            ewma_alpha: 0.5, // High alpha for faster convergence in test
            ..Default::default()
        });

        // Record a 1MB transfer that took 100ms
        tracker.record_transfer(1024 * 1024, Duration::from_millis(100));

        // RTT should be updated
        let rtt = tracker.estimated_rtt();
        assert!(rtt.as_millis() > 0);

        // Throughput should be updated
        let tp = tracker.estimated_throughput_bps();
        assert!(tp > 0);
    }

    #[test]
    fn test_optimal_batch_calculation() {
        let tracker = BatchSizeTracker::new(BatchSizingConfig {
            ewma_alpha: 1.0, // Use exact values for test
            min_batch_bytes: 1024,
            max_batch_bytes: 100 * 1024 * 1024,
            pipeline_factor: 1.0,
            ..Default::default()
        });

        // 100ms RTT, 10 MB/s throughput -> optimal = 1 MB
        tracker.record_transfer(1024 * 1024, Duration::from_millis(100));
        tracker.recalculate();

        let optimal = tracker.optimal_batch_bytes();
        // Should be approximately 1MB (10 MB/s * 0.1s)
        assert!(
            optimal > 500 * 1024 && optimal < 2 * 1024 * 1024,
            "Optimal {} not in expected range",
            optimal
        );
    }

    #[test]
    fn test_batch_size_clamping() {
        let tracker = BatchSizeTracker::new(BatchSizingConfig {
            min_batch_bytes: 100 * 1024,  // 100 KB min
            max_batch_bytes: 1024 * 1024, // 1 MB max
            ewma_alpha: 1.0,
            pipeline_factor: 1.0,
            ..Default::default()
        });

        // Very fast transfer -> would want small batch, but clamped to min
        tracker.record_transfer(1024, Duration::from_micros(10));
        tracker.recalculate();
        assert!(
            tracker.optimal_batch_bytes() >= 100 * 1024,
            "Should be clamped to min"
        );

        // Reset and do very slow transfer -> would want huge batch, but clamped to max
        let tracker2 = BatchSizeTracker::new(BatchSizingConfig {
            min_batch_bytes: 100 * 1024,
            max_batch_bytes: 1024 * 1024,
            ewma_alpha: 1.0,
            pipeline_factor: 1.0,
            ..Default::default()
        });
        tracker2.record_transfer(100 * 1024 * 1024, Duration::from_secs(1));
        tracker2.recalculate();
        assert!(
            tracker2.optimal_batch_bytes() <= 1024 * 1024,
            "Should be clamped to max"
        );
    }

    #[test]
    fn test_stats() {
        let tracker = BatchSizeTracker::with_defaults();

        // Record several transfers
        for i in 1..=10 {
            tracker.record_transfer(i * 1024, Duration::from_millis(i as u64 * 10));
        }

        let stats = tracker.stats();
        assert_eq!(stats.sample_count, 10);
        assert!(stats.min_rtt_us > 0);
        assert!(stats.max_rtt_us >= stats.min_rtt_us);
        assert!(stats.p50_rtt_us > 0);
    }
}
