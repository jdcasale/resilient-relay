//! Message injection service for verification-driven testing.
//!
//! Receives messages from the verification sink and sends them through
//! the InjectionSource for relay through the RAFT cluster.

use bytes::Bytes;
use resilient_relay_core::source::SourceMessage;
use resilient_relay_core::{ContentHash, InjectionSender};
use resilient_relay_proto::relay::message_injection_service_server::MessageInjectionService;
use resilient_relay_proto::relay::{InjectBatchRequest, InjectBatchResponse};
use tonic::{Request, Response, Status};
use tracing::{debug, info, warn};

/// gRPC service that receives injected messages from the verification sink.
pub struct InjectionService {
    sender: InjectionSender,
    host_id: String,
}

impl InjectionService {
    /// Create a new injection service.
    pub fn new(sender: InjectionSender, host_id: String) -> Self {
        Self { sender, host_id }
    }
}

#[tonic::async_trait]
impl MessageInjectionService for InjectionService {
    async fn inject_batch(
        &self,
        request: Request<InjectBatchRequest>,
    ) -> Result<Response<InjectBatchResponse>, Status> {
        let req = request.into_inner();
        let batch_id = req.batch_id;
        let message_count = req.messages.len();

        debug!(
            batch_id = batch_id,
            count = message_count,
            "Receiving injected batch"
        );

        let mut accepted = 0u32;

        for msg in req.messages {
            // Validate content hash
            if msg.content_hash.len() != 32 {
                continue;
            }

            let hash_bytes: [u8; 32] = msg.content_hash.try_into().unwrap();
            let content_hash = ContentHash::new(hash_bytes);

            // Create a SourceMessage and send through the injection source
            let source_msg = SourceMessage {
                content_hash,
                type_url: msg.type_url,
                payload: Bytes::from(msg.payload),
                received_at: chrono::Utc::now(),
                source_host: self.host_id.clone(),
            };

            // Use try_send to avoid blocking the gRPC handler
            match self.sender.try_send(source_msg) {
                Ok(()) => {
                    accepted += 1;
                }
                Err(_) => {
                    warn!("Injection channel full, dropping message");
                }
            }
        }

        info!(
            batch_id = batch_id,
            accepted = accepted,
            total = message_count,
            "Injected batch"
        );

        Ok(Response::new(InjectBatchResponse {
            success: accepted == message_count as u32,
            accepted_count: accepted,
            error_message: if accepted < message_count as u32 {
                "Some messages dropped due to backpressure".to_string()
            } else {
                String::new()
            },
        }))
    }
}

/// Start the injection gRPC server.
pub async fn serve_injection(
    addr: std::net::SocketAddr,
    sender: InjectionSender,
    host_id: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use resilient_relay_proto::relay::message_injection_service_server::MessageInjectionServiceServer;

    // Max message size for batch injection (256MB to handle large batches)
    const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

    let service = InjectionService::new(sender, host_id);

    info!("Starting injection service on {}", addr);

    tonic::transport::Server::builder()
        .add_service(
            MessageInjectionServiceServer::new(service)
                .max_decoding_message_size(MAX_MESSAGE_SIZE)
                .max_encoding_message_size(MAX_MESSAGE_SIZE),
        )
        .serve(addr)
        .await?;

    Ok(())
}
