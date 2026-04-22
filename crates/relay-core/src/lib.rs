//! Core orchestration library for the resilient-relay service.
//!
//! This crate provides the [`RelayService`] which ties together the focused
//! sub-crates into a complete relay pipeline:
//!
//! - **`resilient-relay-types`** — Shared types, errors, config, metrics
//! - **`resilient-relay-source`** — Message source abstractions
//! - **`resilient-relay-sink`** — Relay sink and transaction log abstractions
//! - **`resilient-relay-buffer`** — Local message buffering (in-memory / RocksDB)
//! - **`resilient-relay-raft`** — RAFT consensus, storage, and queue state machine
//!
//! All sub-crate modules are re-exported here for backward compatibility.

pub mod batch_sizing;
pub mod buffer;
pub mod config;
pub mod dedup;
pub mod errors;
pub mod hash;
pub mod metrics;
pub mod queue;
pub mod raft;
pub mod relay;
pub mod sink;
pub mod sink_txn;
pub mod sink_txn_backends;
pub mod source;
pub mod stats;

// Re-export commonly used types
pub use batch_sizing::{BatchSizeTracker, BatchSizingConfig, BatchSizingStats};
pub use buffer::{LocalBuffer, LocalBufferConfig, OldestMessageInfo};
pub use config::{QueueConfig, RelayServiceConfig};
pub use errors::{QueueError, SinkError, SourceError};
pub use hash::ContentHash;
pub use queue::{DeadLetterEntry, DeadLetterReason, NodeCapabilities, QueueState};
pub use raft::{
    Command, EnqueueError, LeadershipEligibility, NodeId, RaftNode, RaftNodeConfig, Response,
    SnapshotError, TypeConfig, VersionedSnapshot, DEFAULT_GRACE_PERIOD_MS, SNAPSHOT_VERSION,
};
pub use relay::{RelayService, RelayServiceBuilder};
pub use dedup::{SequenceStatus, SlidingWindowDedup, WindowedDedup};
pub use sink::{
    BatchRelayResult, GrpcSink, GrpcSinkConfig, MockSink, RelayResult, RelaySink, SequencedMessage,
};
pub use sink_txn::{
    CommitResult, CommitStatus, InMemoryTransactionLog, SinkDelegate, TransactionId,
    TransactionLog, TransactionLogError, TransactionalSink,
};
pub use source::{
    ClusterInfo, ConfiguredSource, InjectionSender, InjectionSource, ManualSource,
    MessageSizeDistribution, MessageSource, PartitionConfig, PartitionedMessageSource, RateMode,
    SourceMessage, StaticClusterInfo, TestSource, TestSourceConfig, compute_host_seed,
};
pub use stats::{QueueStats, RelayServiceStats, RelayServiceStatsSnapshot};
