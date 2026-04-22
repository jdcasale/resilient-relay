//! RAFT consensus and queue state management for the resilient-relay service.
//!
//! This crate provides:
//! - `RaftNode`: High-level RAFT cluster node API
//! - `QueueState`: RAFT-replicated state machine for message queuing
//! - `RocksRaftStorage`: Persistent RAFT log/state storage via RocksDB
//! - RAFT gRPC server and network implementations
//! - Leadership eligibility tracking for graceful recovery

pub mod queue;
pub mod raft;

// Re-export key types
pub use queue::{NodeCapabilities, QueueState};
pub use raft::eligibility::LeadershipEligibility;
pub use raft::node::{EnqueueError, RaftNode, RaftNodeConfig};
pub use raft::server::RaftServer;
pub use raft::startup::wait_for_membership_or_initialize;
pub use raft::storage::RocksRaftStorage;
pub use raft::types;
