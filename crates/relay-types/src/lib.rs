//! Shared types for the resilient-relay service.
//!
//! This crate contains foundational types with no heavy dependencies:
//! - `ContentHash` for BLAKE3 content-hash deduplication
//! - Error types (`QueueError`, `SinkError`, `SourceError`)
//! - Statistics types (`QueueStats`, `RelayServiceStats`)
//! - Configuration types (`QueueConfig`, `RelayServiceConfig`, etc.)
//! - Deduplication utilities (`SlidingWindowDedup`, `WindowedDedup`)
//! - Adaptive batch sizing (`BatchSizeTracker`)
//! - Centralized metrics definitions

pub mod batch_sizing;
pub mod config;
pub mod dedup;
pub mod errors;
pub mod hash;
pub mod metrics;
pub mod stats;

// Re-export commonly used types
pub use batch_sizing::{BatchSizeTracker, BatchSizingConfig, BatchSizingStats};
pub use config::{
    LocalBufferConfig, QueueConfig, RaftQueueConfig, RelayServiceConfig, SinkConfig,
};
pub use dedup::{SequenceStatus, SlidingWindowDedup, WindowedDedup};
pub use errors::{QueueError, SinkError, SourceError};
pub use hash::ContentHash;
pub use stats::{QueueStats, RelayServiceStats, RelayServiceStatsSnapshot};
