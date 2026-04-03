//! Test Sink Service
//!
//! A simple gRPC service that accepts messages from resilient-relay for testing.

use clap::Parser;
use resilient_relay_proto::relay::relay_target_server::{RelayTarget, RelayTargetServer};
use resilient_relay_proto::relay::{
    BatchRelayRequest, BatchRelayResponse, TransactionStatus, TransactionalBatchRequest,
    TransactionalBatchResponse,
};
use resilient_relay_proto::{RelayRequest, RelayResponse};
use metrics::{counter, gauge};
use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tonic::{transport::Server, Request, Response, Status};
use tonic_health::server::health_reporter;
use tracing::{debug, info, warn};

#[derive(Parser, Debug)]
#[command(name = "test-sink")]
#[command(about = "Test sink service for resilient-relay")]
struct Args {
    /// gRPC server address
    #[arg(long, default_value = "0.0.0.0:8080")]
    addr: SocketAddr,

    /// Metrics server address
    #[arg(long, default_value = "0.0.0.0:9090")]
    metrics_addr: SocketAddr,

    /// Simulate failure rate (0.0 - 1.0)
    #[arg(long, default_value = "0.0")]
    failure_rate: f64,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,
}

/// The test sink service implementation
pub struct TestSinkService {
    messages_received: AtomicU64,
    messages_failed: AtomicU64,
    failure_rate: f64,
}

impl TestSinkService {
    pub fn new(failure_rate: f64) -> Self {
        Self {
            messages_received: AtomicU64::new(0),
            messages_failed: AtomicU64::new(0),
            failure_rate,
        }
    }
}

#[tonic::async_trait]
impl RelayTarget for TestSinkService {
    async fn relay(
        &self,
        request: Request<RelayRequest>,
    ) -> Result<Response<RelayResponse>, Status> {
        let req = request.into_inner();
        let count = self.messages_received.fetch_add(1, Ordering::Relaxed) + 1;

        // Record metrics
        counter!("sink_messages_received_total").increment(1);

        if let Some(msg) = &req.message {
            info!(
                count = count,
                type_url = %msg.type_url,
                source_env = %msg.source_environment,
                source_host = %msg.source_host,
                "Received message"
            );

            // Update gauge with current count
            gauge!("sink_messages_total").set(count as f64);

            // Simulate failures if configured
            if self.failure_rate > 0.0 {
                let random: f64 = (count % 100) as f64 / 100.0;
                if random < self.failure_rate {
                    self.messages_failed.fetch_add(1, Ordering::Relaxed);
                    counter!("sink_messages_failed_total").increment(1);
                    warn!(count = count, "Simulating failure");
                    return Ok(Response::new(RelayResponse {
                        success: false,
                        error_message: "Simulated failure".to_string(),
                    }));
                }
            }

            counter!("sink_messages_success_total").increment(1);
            Ok(Response::new(RelayResponse {
                success: true,
                error_message: String::new(),
            }))
        } else {
            counter!("sink_messages_invalid_total").increment(1);
            Ok(Response::new(RelayResponse {
                success: false,
                error_message: "No message in request".to_string(),
            }))
        }
    }

    async fn batch_relay(
        &self,
        request: Request<BatchRelayRequest>,
    ) -> Result<Response<BatchRelayResponse>, Status> {
        let req = request.into_inner();

        // Handle sequenced messages (preferred path for exactly-once delivery)
        let messages = if !req.sequenced_messages.is_empty() {
            req.sequenced_messages
        } else {
            // Legacy path: convert non-sequenced to sequenced with synthetic seq IDs
            req.messages
                .into_iter()
                .enumerate()
                .map(|(i, msg)| resilient_relay_proto::relay::SequencedMessage {
                    sequence_id: i as u64,
                    message: Some(msg),
                })
                .collect()
        };

        let batch_size = messages.len() as u64;
        let count = self.messages_received.fetch_add(batch_size, Ordering::Relaxed) + batch_size;

        // Record metrics
        counter!("sink_messages_received_total").increment(batch_size);
        counter!("sink_batch_received_total").increment(1);
        gauge!("sink_messages_total").set(count as f64);

        // Find the highest sequence ID in the batch
        let max_seq = messages.iter().map(|m| m.sequence_id).max().unwrap_or(0);

        debug!(
            batch_size = batch_size,
            max_seq = max_seq,
            "Received batch"
        );

        // For simplicity, we process all messages successfully
        // (failure simulation could be added here if needed)
        counter!("sink_messages_success_total").increment(batch_size);

        Ok(Response::new(BatchRelayResponse {
            all_success: true,
            results: vec![],
            success_count: batch_size as u32,
            failure_count: 0,
            success_up_to_sequence: max_seq,
            duplicate_count: 0,
        }))
    }

    async fn transactional_batch_relay(
        &self,
        request: Request<TransactionalBatchRequest>,
    ) -> Result<Response<TransactionalBatchResponse>, Status> {
        let req = request.into_inner();
        let batch_size = req.messages.len() as u64;

        // Record metrics
        counter!("sink_messages_received_total").increment(batch_size);
        counter!("sink_txn_batch_received_total").increment(1);

        let count = self.messages_received.fetch_add(batch_size, Ordering::Relaxed) + batch_size;
        gauge!("sink_messages_total").set(count as f64);

        debug!(
            start_seq = req.start_seq,
            end_seq = req.end_seq,
            batch_size = batch_size,
            "Received transactional batch"
        );

        counter!("sink_messages_success_total").increment(batch_size);

        // Simple test sink always commits successfully
        Ok(Response::new(TransactionalBatchResponse {
            status: TransactionStatus::TransactionCommitted.into(),
            message_count: batch_size as u32,
            conflicting_ranges: vec![],
            message: String::new(),
            high_water_mark: req.end_seq,
        }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| args.log_level.clone().into()),
        )
        .init();

    info!("Starting test-sink service");
    info!("gRPC address: {}", args.addr);
    info!("Metrics address: {}", args.metrics_addr);
    info!("Failure rate: {:.1}%", args.failure_rate * 100.0);

    // Start metrics server
    let metrics_handle = PrometheusBuilder::new()
        .with_http_listener(args.metrics_addr)
        .install_recorder()?;

    info!("Metrics server started on {}", args.metrics_addr);

    // Create the service
    let service = TestSinkService::new(args.failure_rate);
    let service = Arc::new(service);

    // Create gRPC health service
    let (mut health_reporter, health_service) = health_reporter();
    // Set this service as serving (empty string = overall server health)
    health_reporter.set_serving::<RelayTargetServer<TestSinkService>>().await;

    // Start gRPC server
    info!("Starting gRPC server on {}", args.addr);

    // 256MB message size limit to handle large batches
    const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

    Server::builder()
        .add_service(health_service)
        .add_service(
            RelayTargetServer::from_arc(service)
                .max_decoding_message_size(MAX_MESSAGE_SIZE)
                .max_encoding_message_size(MAX_MESSAGE_SIZE),
        )
        .serve(args.addr)
        .await?;

    drop(metrics_handle);
    Ok(())
}
