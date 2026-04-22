//! Local message buffer for fault-tolerant ingestion.
//!
//! This crate provides local (non-replicated) buffering implementations:
//! - `InMemoryBuffer`: Fast fixed-size ring buffer
//! - `DiskBuffer`: RocksDB-backed persistent buffer
//! - `LocalBuffer` enum for runtime selection

mod buffer;

pub use buffer::*;
