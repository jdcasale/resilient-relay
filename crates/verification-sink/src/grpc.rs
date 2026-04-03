//! gRPC service implementations.
//!
//! Implements RelayTarget service to receive relayed messages and track them.
//! Routes messages to the current run's tracker via the RunController.

use crate::controller::RunController;
use crate::metrics::{record_grpc_latency, record_grpc_request};
use resilient_relay_core::ContentHash;
use resilient_relay_proto::relay::relay_target_server::RelayTarget;
use resilient_relay_proto::relay::{
    BatchRelayRequest, BatchRelayResponse, RelayRequest, RelayResponse,
};
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};
use tracing::debug;

/// gRPC service for verification sink.
/// Routes received messages to the current run's tracker.
#[derive(Clone)]
pub struct VerificationGrpcService {
    controller: Arc<RunController>,
}

impl VerificationGrpcService {
    /// Create a new verification gRPC service.
    pub fn new(controller: Arc<RunController>) -> Self {
        Self { controller }
    }
}

#[tonic::async_trait]
impl RelayTarget for VerificationGrpcService {
    async fn relay(
        &self,
        request: Request<RelayRequest>,
    ) -> Result<Response<RelayResponse>, Status> {
        let start = Instant::now();
        record_grpc_request("relay");

        let req = request.into_inner();

        if let Some(msg) = req.message {
            if msg.content_hash.len() == 32 {
                let hash_bytes: [u8; 32] = msg.content_hash.try_into().unwrap();
                let hash = ContentHash::new(hash_bytes);
                self.controller.record_received(hash);
            }
        }

        record_grpc_latency("relay", start.elapsed().as_secs_f64());
        Ok(Response::new(RelayResponse {
            success: true,
            error_message: String::new(),
        }))
    }

    async fn batch_relay(
        &self,
        request: Request<BatchRelayRequest>,
    ) -> Result<Response<BatchRelayResponse>, Status> {
        let start = Instant::now();
        record_grpc_request("batch_relay");

        let req = request.into_inner();
        let mut success_count = 0u32;
        let mut max_seq = 0u64;

        // Handle sequenced messages (preferred path)
        for seq_msg in &req.sequenced_messages {
            max_seq = max_seq.max(seq_msg.sequence_id);
            if let Some(ref msg) = seq_msg.message {
                if msg.content_hash.len() == 32 {
                    let hash_bytes: [u8; 32] = msg.content_hash.clone().try_into().unwrap();
                    let hash = ContentHash::new(hash_bytes);
                    self.controller.record_received(hash);
                    success_count += 1;
                }
            }
        }

        // Legacy path: non-sequenced messages
        for msg in &req.messages {
            if msg.content_hash.len() == 32 {
                let hash_bytes: [u8; 32] = msg.content_hash.clone().try_into().unwrap();
                let hash = ContentHash::new(hash_bytes);
                self.controller.record_received(hash);
                success_count += 1;
            }
        }

        debug!(
            success = success_count,
            "Processed batch"
        );

        record_grpc_latency("batch_relay", start.elapsed().as_secs_f64());
        Ok(Response::new(BatchRelayResponse {
            all_success: true,
            results: vec![],
            success_count,
            failure_count: 0,
            success_up_to_sequence: max_seq,
            duplicate_count: 0,
        }))
    }
}
