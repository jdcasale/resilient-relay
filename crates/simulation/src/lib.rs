//! Simulation testing utilities for the resilient-relay service.
//!
//! This crate provides turmoil-based simulation testing infrastructure for
//! testing the RAFT-replicated message relay under various network conditions.
//!
//! All tests use the actual production `RaftNode` and `RelayService` code,
//! with only the network layer swapped for turmoil simulation.

pub mod harness;
pub mod network;
pub mod tracking_sink;

pub use harness::{
    create_test_node, make_test_message, node_host_name, node_rpc_addr,
    MessageStats, TestCluster, RAFT_PORT,
};
pub use network::{serve_raft_turmoil, TurmoilForwarder, TurmoilNetworkFactory};
pub use tracking_sink::ExactlyOnceTrackingSink;
