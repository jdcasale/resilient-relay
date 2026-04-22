//! RAFT consensus implementation for the relay queue.
//!
//! This module provides a RAFT-replicated queue state machine that ensures:
//! - Strong consistency across cluster nodes
//! - Idempotent enqueue operations via content-hash deduplication
//! - Leader-based message consumption and relay
//!
//! The architecture follows OpenRAFT patterns:
//! - `types.rs`: Type configuration and command/response definitions
//! - `storage.rs`: RocksDB-backed RAFT log and state machine storage
//! - `network.rs`: gRPC-based peer communication
//! - `server.rs`: gRPC server for handling RAFT RPCs
//! - `node.rs`: High-level API wrapper
//! - `eligibility.rs`: Leadership eligibility tracking for safe recovery

pub mod eligibility;
pub mod network;
pub mod node;
pub mod server;
pub mod startup;
pub mod storage;
pub mod types;

pub use eligibility::{LeadershipEligibility, DEFAULT_GRACE_PERIOD_MS};
pub use network::{ForwardError, Forwarder, GrpcForwarder};
pub use node::{EnqueueError, RaftNode, RaftNodeConfig};
pub use storage::RocksRaftStorage;
pub use types::{
    Command, NodeId, Response, SerializableRelayMessage, SnapshotError, TypeConfig,
    VersionedSnapshot, SNAPSHOT_VERSION,
};
