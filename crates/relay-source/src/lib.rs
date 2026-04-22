//! Message source abstractions for the resilient-relay service.
//!
//! This crate provides:
//! - `MessageSource` trait for reading messages from network producers
//! - `SourceMessage` type with content-hash deduplication
//! - `TestSource` for synthetic message generation
//! - `ManualSource` and `InjectionSource` for testing/external injection
//! - `PartitionedMessageSource` for horizontal scaling via consistent hashing

mod source;

pub use source::*;
