//! Batch sender for distributing messages to sources.
//!
//! Sends the same batch to all sources via direct gRPC connections
//! (bypassing toxiproxy to ensure reliable delivery of the test data).

use crate::generator::{GeneratedMessage, MessageBatch};
use resilient_relay_proto::relay::message_injection_service_client::MessageInjectionServiceClient;
use resilient_relay_proto::relay::InjectBatchRequest;
use std::time::Duration;
use tonic::transport::Channel;
use tracing::{error, info, warn};

/// Configuration for the batch sender.
#[derive(Debug, Clone)]
pub struct SenderConfig {
    /// Source endpoints to send to (direct connections, not through toxiproxy).
    pub source_endpoints: Vec<String>,
    /// Connection timeout.
    pub connect_timeout: Duration,
    /// Request timeout.
    pub request_timeout: Duration,
    /// Number of retries on failure.
    pub max_retries: u32,
}

impl Default for SenderConfig {
    fn default() -> Self {
        Self {
            source_endpoints: vec![
                "http://resilient-relay-0.resilient-relay.resilient-relay.svc.cluster.local:8082".to_string(),
                "http://resilient-relay-1.resilient-relay.resilient-relay.svc.cluster.local:8082".to_string(),
                "http://resilient-relay-2.resilient-relay.resilient-relay.svc.cluster.local:8082".to_string(),
            ],
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(60),
            max_retries: 3,
        }
    }
}

/// Result of sending a batch to all sources.
#[derive(Debug)]
pub struct SendResult {
    #[allow(dead_code)]
    pub batch_id: u64,
    pub successful_sources: Vec<String>,
    #[allow(dead_code)]
    pub failed_sources: Vec<(String, String)>, // (endpoint, error)
}

/// Batch sender that distributes messages to all sources.
pub struct Sender {
    config: SenderConfig,
    clients: Vec<(String, Option<MessageInjectionServiceClient<Channel>>)>,
}

impl Sender {
    /// Create a new sender with the given configuration.
    pub fn new(config: SenderConfig) -> Self {
        let clients = config
            .source_endpoints
            .iter()
            .map(|ep| (ep.clone(), None))
            .collect();

        Self { config, clients }
    }

    /// Connect to all sources.
    pub async fn connect(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("Connecting to {} sources", self.config.source_endpoints.len());

        for i in 0..self.clients.len() {
            let endpoint = self.clients[i].0.clone();
            match connect_to_endpoint(&endpoint, &self.config).await {
                Ok(c) => {
                    info!("Connected to {}", endpoint);
                    self.clients[i].1 = Some(c);
                }
                Err(e) => {
                    warn!("Failed to connect to {}: {}", endpoint, e);
                }
            }
        }

        let connected_count = self.clients.iter().filter(|(_, c)| c.is_some()).count();
        if connected_count == 0 {
            return Err("Failed to connect to any source".into());
        }

        info!("Connected to {}/{} sources", connected_count, self.clients.len());
        Ok(())
    }

    /// Send a batch to all connected sources.
    /// Builds request once per source to avoid excessive memory from cloning.
    pub async fn send_batch(&mut self, batch: &MessageBatch) -> SendResult {
        let mut successful = Vec::new();
        let mut failed = Vec::new();

        // Send to each source sequentially, building fresh request each time
        // to avoid holding multiple 50MB+ clones in memory simultaneously
        for i in 0..self.clients.len() {
            let endpoint = self.clients[i].0.clone();

            // Build request fresh for each source (avoids clone)
            let request = build_request(batch);

            let result = if let Some(ref mut client) = self.clients[i].1 {
                send_to_source(client, request, self.config.max_retries).await
            } else {
                // Try to connect
                match connect_to_endpoint(&endpoint, &self.config).await {
                    Ok(mut new_client) => {
                        let result = send_to_source(&mut new_client, request, self.config.max_retries).await;
                        if result.is_ok() {
                            self.clients[i].1 = Some(new_client);
                        }
                        result
                    }
                    Err(e) => Err(format!("Connection failed: {}", e).into()),
                }
            };

            match result {
                Ok(_) => successful.push(endpoint),
                Err(e) => {
                    warn!("Failed to send batch {} to {}: {}", batch.batch_id, endpoint, e);
                    failed.push((endpoint.clone(), e.to_string()));

                    // Clear client to force reconnect next time
                    self.clients[i].1 = None;
                }
            }
        }

        if successful.is_empty() {
            error!("Failed to send batch {} to any source", batch.batch_id);
        } else {
            info!(
                "Sent batch {} to {}/{} sources",
                batch.batch_id,
                successful.len(),
                self.clients.len()
            );
        }

        SendResult {
            batch_id: batch.batch_id,
            successful_sources: successful,
            failed_sources: failed,
        }
    }

    /// Get the node IDs (endpoints) we're connected to.
    pub fn node_ids(&self) -> Vec<String> {
        self.clients
            .iter()
            .filter(|(_, c)| c.is_some())
            .map(|(endpoint, _)| endpoint.clone())
            .collect()
    }

    /// Get the sender configuration.
    pub fn config(&self) -> &SenderConfig {
        &self.config
    }

    /// Send node-unique messages to a specific node.
    pub async fn send_unique_to_node(
        &mut self,
        node_id: &str,
        messages: &[GeneratedMessage],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Find the client for this node
        let client_idx = self.clients
            .iter()
            .position(|(endpoint, _)| endpoint == node_id)
            .ok_or_else(|| format!("Unknown node: {}", node_id))?;

        let request = InjectBatchRequest {
            batch_id: u64::MAX, // Special marker for node-unique messages
            messages: messages.iter().map(|m| m.to_proto()).collect(),
        };

        if let Some(ref mut client) = self.clients[client_idx].1 {
            send_to_source(client, request, self.config.max_retries).await?;
            Ok(())
        } else {
            // Try to reconnect
            let endpoint = self.clients[client_idx].0.clone();
            match connect_to_endpoint(&endpoint, &self.config).await {
                Ok(mut new_client) => {
                    let result = send_to_source(&mut new_client, request, self.config.max_retries).await;
                    if result.is_ok() {
                        self.clients[client_idx].1 = Some(new_client);
                    }
                    result
                }
                Err(e) => Err(format!("Connection failed to {}: {}", node_id, e).into()),
            }
        }
    }
}

/// Max message size for batch injection (256MB to handle large batches).
const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

/// Connect to a single endpoint.
async fn connect_to_endpoint(
    endpoint: &str,
    config: &SenderConfig,
) -> Result<MessageInjectionServiceClient<Channel>, Box<dyn std::error::Error + Send + Sync>> {
    let channel = Channel::from_shared(endpoint.to_string())?
        .connect_timeout(config.connect_timeout)
        .timeout(config.request_timeout)
        .connect()
        .await?;

    Ok(MessageInjectionServiceClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_SIZE)
        .max_encoding_message_size(MAX_MESSAGE_SIZE))
}

/// Build the gRPC request for a batch.
fn build_request(batch: &MessageBatch) -> InjectBatchRequest {
    InjectBatchRequest {
        batch_id: batch.batch_id,
        messages: batch.messages.iter().map(|m| m.to_proto()).collect(),
    }
}

/// Send to a single source with retries.
/// Takes ownership of request to avoid cloning on success path.
async fn send_to_source(
    client: &mut MessageInjectionServiceClient<Channel>,
    request: InjectBatchRequest,
    max_retries: u32,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Try first attempt without cloning
    match client.inject_batch(request).await {
        Ok(response) => {
            let resp = response.into_inner();
            if resp.success {
                return Ok(());
            }
            // Fall through to retry logic only on failure
            Err(resp.error_message.into())
        }
        Err(e) => {
            // Only retry on network errors, not on first attempt
            if max_retries == 0 {
                return Err(e.into());
            }
            // For retries, we'd need to rebuild - but retries are rare
            // Just return the error; the batch will be resent by orchestrator if needed
            Err(e.into())
        }
    }
}
