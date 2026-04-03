//! Verification Sink for Exactly-Once Delivery Validation
//!
//! This crate provides a verification system that:
//! 1. Generates test messages deterministically (in-memory, no persistence)
//! 2. Sends batches to all sources via direct gRPC connections
//! 3. Receives relayed messages and verifies against expectations
//!
//! The verification sink is the single source of truth - it knows exactly
//! what was sent and can verify what was received.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                     Verification Sink                            │
//! │                                                                  │
//! │  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐      │
//! │  │  Generator   │───▶│   Sender     │───▶│   Tracker    │      │
//! │  │ (in-memory)  │    │ (send phase) │    │  (verify)    │      │
//! │  └──────────────┘    └──────────────┘    └──────────────┘      │
//! │                            │                   ▲               │
//! │                            ▼                   │               │
//! │                      ┌─────────┐         ┌─────────┐          │
//! │                      │ Sources │         │  gRPC   │          │
//! │                      │ (1..N)  │         │receiver │          │
//! │                      └─────────┘         └─────────┘          │
//! │                            │                   ▲               │
//! │                            ▼                   │               │
//! │                      ┌───────────┐             │               │
//! │                      │resilient-relay │─────────────┘               │
//! │                      │  cluster  │                             │
//! │                      └───────────┘                             │
//! └─────────────────────────────────────────────────────────────────┘
//! ```

pub mod config;
pub mod controller;
pub mod generator;
pub mod grpc;
pub mod http;
pub mod metrics;
pub mod sender;
pub mod tracker;

pub use controller::{RunController, RunParams, RunState, RunReport};
pub use generator::{Generator, GeneratorConfig, GeneratorError, GeneratedMessage, MessageBatch};
pub use sender::{Sender, SenderConfig};
pub use tracker::{Tracker, TrackerConfig, TrackerStats, Orchestrator, VerificationReport};
