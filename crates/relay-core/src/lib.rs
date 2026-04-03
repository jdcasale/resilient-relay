//! Core library for the resilient-relay service.
//!
//! This crate provides:
//! - `MessageSource` trait for reading messages from network producers
//! - `RelaySink` trait for sending messages to remote gRPC services
//! - RAFT-replicated queue with content-hash deduplication
//! - Leader consumption loop for reliable message relay
//!
//! # Architecture
//!
//! The resilient-relay service receives messages from a network producer (via
//! `MessageSource`), deduplicates them using content-hash based detection,
//! and reliably relays them to a remote gRPC service.
//!
//! ## Deduplication
//!
//! Since the network producer has no lookback window and may deliver the same
//! message to multiple hosts, we use content-hash based deduplication. Each
//! message's content is hashed, and duplicate hashes are rejected. This state
//! is replicated via RAFT to ensure all nodes agree on what's been seen.
//!
//! ## High Availability
//!
//! The RAFT consensus ensures:
//! - Messages are replicated to a majority before being considered enqueued
//! - Only the leader consumes and relays messages
//! - On leader failure, a new leader takes over seamlessly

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
