//! Relay sink abstractions for sending messages to remote gRPC services.
//!
//! This crate provides:
//! - `RelaySink` trait for sending messages to remote relay targets
//! - `GrpcSink` implementation with gRPC transport
//! - `MockSink` for testing
//! - `RetryingSink` and `SharedSink` wrappers
//! - Transaction log abstractions for exactly-once delivery
//! - Example backend implementations (Postgres, Redis, DynamoDB, RocksDB)

pub mod sink;
pub mod sink_txn;
pub mod sink_txn_backends;

pub use sink::*;
pub use sink_txn::{
    CommitResult, CommitStatus, InMemoryTransactionLog, TransactionId, TransactionLog,
    TransactionLogError, TransactionalSink,
};
