//! gRPC service implementations.
//!
//! Implements RelayTarget service to receive relayed messages and track them.
//! Routes messages to the current run's tracker via the RunController.
//!
//! Supports both legacy batch relay and transactional batch relay for exactly-once delivery.

use crate::controller::RunController;
use crate::metrics::{record_grpc_latency, record_grpc_request};
use resilient_relay_core::{
    CommitStatus, ContentHash, InMemoryTransactionLog, TransactionId, TransactionLog,
};
use resilient_relay_proto::relay::relay_target_server::RelayTarget;
use resilient_relay_proto::relay::{
    BatchRelayRequest, BatchRelayResponse, ConflictingRange, RelayRequest, RelayResponse,
    TransactionStatus, TransactionalBatchRequest, TransactionalBatchResponse,
};
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};
use tracing::{debug, info, warn};

/// gRPC service for verification sink.
/// Routes received messages to the current run's tracker.
/// Implements transactional batch relay for exactly-once delivery.
#[derive(Clone)]
pub struct VerificationGrpcService {
    controller: Arc<RunController>,
    /// Transaction log for tracking committed sequence ranges.
    txn_log: Arc<InMemoryTransactionLog>,
}

impl VerificationGrpcService {
    /// Create a new verification gRPC service.
    pub fn new(controller: Arc<RunController>) -> Self {
        Self {
            controller,
            txn_log: Arc::new(InMemoryTransactionLog::new()),
        }
    }

    /// Create with a custom transaction log (for testing or persistence).
    pub fn with_txn_log(
        controller: Arc<RunController>,
        txn_log: Arc<InMemoryTransactionLog>,
    ) -> Self {
        Self {
            controller,
            txn_log,
        }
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

    /// Transactional batch relay for exactly-once delivery.
    ///
    /// Uses sequence-range-based transaction IDs to ensure:
    /// - New ranges are committed and tracked
    /// - Exact re-commits return AlreadyCommitted (idempotent)
    /// - Partial overlaps return Conflict (prevents double-commit)
    async fn transactional_batch_relay(
        &self,
        request: Request<TransactionalBatchRequest>,
    ) -> Result<Response<TransactionalBatchResponse>, Status> {
        let start = Instant::now();
        record_grpc_request("transactional_batch_relay");

        let req = request.into_inner();
        let txn_id = TransactionId::new(req.start_seq, req.end_seq);

        debug!(
            start_seq = req.start_seq,
            end_seq = req.end_seq,
            message_count = req.messages.len(),
            "Received transactional batch"
        );

        // Check if already committed
        let status = match self.txn_log.check_committed(txn_id).await {
            Ok(s) => s,
            Err(e) => {
                warn!("Transaction log check failed: {}", e);
                return Ok(Response::new(TransactionalBatchResponse {
                    status: TransactionStatus::TransactionRejected.into(),
                    message_count: 0,
                    conflicting_ranges: vec![],
                    message: format!("Transaction log error: {}", e),
                    high_water_mark: 0,
                }));
            }
        };

        match status {
            CommitStatus::ExactMatch => {
                // Already committed - idempotent success
                info!(%txn_id, "Transaction already committed (idempotent)");
                let hwm = self.txn_log.high_water_mark().await.unwrap_or(0);
                record_grpc_latency("transactional_batch_relay", start.elapsed().as_secs_f64());
                return Ok(Response::new(TransactionalBatchResponse {
                    status: TransactionStatus::TransactionAlreadyCommitted.into(),
                    message_count: 0,
                    conflicting_ranges: vec![],
                    message: "Transaction already committed".to_string(),
                    high_water_mark: hwm,
                }));
            }
            CommitStatus::PartialOverlap { overlapping_ranges } => {
                // Conflict - different boundaries
                warn!(
                    %txn_id,
                    ?overlapping_ranges,
                    "Transaction conflicts with committed ranges"
                );
                let hwm = self.txn_log.high_water_mark().await.unwrap_or(0);
                record_grpc_latency("transactional_batch_relay", start.elapsed().as_secs_f64());
                return Ok(Response::new(TransactionalBatchResponse {
                    status: TransactionStatus::TransactionConflict.into(),
                    message_count: 0,
                    conflicting_ranges: overlapping_ranges
                        .iter()
                        .map(|r| ConflictingRange {
                            start_seq: r.start_seq,
                            end_seq: r.end_seq,
                        })
                        .collect(),
                    message: format!(
                        "Range [{}, {}] conflicts with committed ranges",
                        req.start_seq, req.end_seq
                    ),
                    high_water_mark: hwm,
                }));
            }
            CommitStatus::NotCommitted => {
                // Proceed with commit
            }
        }

        // Process messages (record in tracker for verification)
        let mut success_count = 0u32;
        for seq_msg in &req.messages {
            if let Some(ref msg) = seq_msg.message {
                if msg.content_hash.len() == 32 {
                    let hash_bytes: [u8; 32] = msg.content_hash.clone().try_into().unwrap();
                    let hash = ContentHash::new(hash_bytes);
                    self.controller.record_received(hash);
                    success_count += 1;
                }
            }
        }

        // Record commit in transaction log
        if let Err(e) = self.txn_log.record_commit(txn_id).await {
            warn!("Failed to record commit: {}", e);
            return Ok(Response::new(TransactionalBatchResponse {
                status: TransactionStatus::TransactionRejected.into(),
                message_count: 0,
                conflicting_ranges: vec![],
                message: format!("Failed to record commit: {}", e),
                high_water_mark: 0,
            }));
        }

        let hwm = self.txn_log.high_water_mark().await.unwrap_or(0);

        info!(
            %txn_id,
            success_count,
            high_water_mark = hwm,
            "Transaction committed"
        );

        record_grpc_latency("transactional_batch_relay", start.elapsed().as_secs_f64());
        Ok(Response::new(TransactionalBatchResponse {
            status: TransactionStatus::TransactionCommitted.into(),
            message_count: success_count,
            conflicting_ranges: vec![],
            message: String::new(),
            high_water_mark: hwm,
        }))
    }
}
