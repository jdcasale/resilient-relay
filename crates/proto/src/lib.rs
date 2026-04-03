//! Protocol buffer definitions for the resilient-relay service.
//!
//! This crate contains:
//! - `RelayMessage` and related types for message relay
//! - RAFT RPC message types for consensus
//! - Admin service definitions

pub mod relay {
    tonic::include_proto!("resilient_relay");
}

pub mod raft {
    tonic::include_proto!("resilient_relay.raft");
}

// Re-export commonly used types
pub use relay::{
    DeadLetterEntry, TestMessage, QueuedMessage, RelayMessage, RelayRequest, RelayResponse,
    // Verification service types
    ExpectationRequest, ExpectationResponse, BatchExpectationRequest, BatchExpectationResponse,
    VerificationStatus,
};
