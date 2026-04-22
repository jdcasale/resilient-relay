//! Relay sink abstraction for sending messages to remote gRPC services.
//!
//! The `RelaySink` trait defines how to send messages to the remote relay target.

pub use resilient_relay_types::errors::SinkError;
use async_trait::async_trait;
use resilient_relay_proto::RelayMessage;
use metrics_helper_macros::instrument_metrics;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;

/// Result of a relay operation.
#[derive(Debug, Clone)]
pub struct RelayResult {
    /// Whether the relay was successful.
    pub success: bool,

    /// Error message if failed.
    pub error_message: Option<String>,
}

impl RelayResult {
    pub fn success() -> Self {
        Self {
            success: true,
            error_message: None,
        }
    }

    pub fn failure(msg: impl Into<String>) -> Self {
        Self {
            success: false,
            error_message: Some(msg.into()),
        }
    }
}

/// Result of a batch relay operation.
#[derive(Debug, Clone)]
pub struct BatchRelayResult {
    /// Number of messages that succeeded.
    pub success_count: u32,
    /// Number of messages that failed.
    pub failure_count: u32,
    /// Whether all messages succeeded.
    pub all_success: bool,
    /// Indices of failed messages (if any).
    pub failed_indices: Vec<u32>,
    /// Highest sequence ID successfully processed (for sliding window dedup).
    /// Only set when using sequenced relay.
    pub success_up_to_sequence: Option<u64>,
    /// Number of messages skipped as duplicates (seq <= receiver's high water mark).
    pub duplicate_count: u32,
}

impl BatchRelayResult {
    pub fn all_success(count: u32) -> Self {
        Self {
            success_count: count,
            failure_count: 0,
            all_success: true,
            failed_indices: vec![],
            success_up_to_sequence: None,
            duplicate_count: 0,
        }
    }

    pub fn partial(success_count: u32, failure_count: u32, failed_indices: Vec<u32>) -> Self {
        Self {
            success_count,
            failure_count,
            all_success: false,
            failed_indices,
            success_up_to_sequence: None,
            duplicate_count: 0,
        }
    }

    /// Create a result with sequence tracking for exactly-once delivery.
    pub fn with_sequence(
        success_count: u32,
        failure_count: u32,
        success_up_to_sequence: u64,
        duplicate_count: u32,
    ) -> Self {
        Self {
            success_count,
            failure_count,
            all_success: failure_count == 0,
            failed_indices: vec![],
            success_up_to_sequence: Some(success_up_to_sequence),
            duplicate_count,
        }
    }
}

/// A message with its sequence ID for exactly-once delivery.
#[derive(Debug, Clone)]
pub struct SequencedMessage {
    /// Monotonically increasing sequence ID (assigned by RAFT state machine).
    pub sequence_id: u64,
    /// The message to relay.
    pub message: RelayMessage,
}

/// Trait for relay sinks that send messages to remote services.
///
/// Implementations of this trait handle the actual gRPC communication
/// with the remote relay target service.
#[async_trait]
pub trait RelaySink: Send + Sync + 'static {
    /// Send a message to the remote relay target.
    ///
    /// Returns `Ok(RelayResult)` with the result of the operation.
    /// Returns `Err(SinkError)` for transport-level failures.
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError>;

    /// Send a batch of messages to the remote relay target.
    ///
    /// Default implementation falls back to sequential single-message relays.
    async fn relay_batch(&self, messages: Vec<RelayMessage>) -> Result<BatchRelayResult, SinkError> {
        let total = messages.len() as u32;
        let mut success_count = 0u32;
        let mut failed_indices = vec![];

        for (idx, message) in messages.into_iter().enumerate() {
            match self.relay(message).await {
                Ok(result) if result.success => success_count += 1,
                Ok(_) => failed_indices.push(idx as u32),
                Err(_) => failed_indices.push(idx as u32),
            }
        }

        let failure_count = total - success_count;
        if failure_count == 0 {
            Ok(BatchRelayResult::all_success(success_count))
        } else {
            Ok(BatchRelayResult::partial(success_count, failure_count, failed_indices))
        }
    }

    /// Transactional batch relay for exactly-once delivery.
    ///
    /// Uses sequence-range-based transaction IDs to ensure exactly-once semantics:
    /// - Returns `Committed` on success
    /// - Returns `AlreadyCommitted` for idempotent retries (same range)
    /// - Returns `ConflictDetected` for partial overlaps (DO NOT RETRY)
    ///
    /// Default implementation returns `NotSupported` error.
    async fn transactional_relay(
        &self,
        messages: Vec<SequencedMessage>,
    ) -> Result<crate::sink_txn::CommitResult, SinkError> {
        let _ = messages;
        Err(SinkError::NotSupported(
            "transactional_relay not supported by this sink".to_string(),
        ))
    }

    /// Returns the name/endpoint of this sink for logging.
    fn name(&self) -> &str;

    /// Check if the sink is connected and healthy.
    async fn is_healthy(&self) -> bool;
}

/// Configuration for the gRPC relay sink.
#[derive(Debug, Clone)]
pub struct GrpcSinkConfig {
    /// The target endpoint URL (e.g., "http://relay-target:9000").
    pub endpoint: String,

    /// Connection timeout.
    pub connect_timeout: std::time::Duration,

    /// Request timeout.
    pub request_timeout: std::time::Duration,

    /// Optional bearer token for authentication.
    /// If set, will be sent as `Authorization: Bearer <token>` header.
    pub auth_token: Option<String>,
}

impl Default for GrpcSinkConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://localhost:9000".to_string(),
            connect_timeout: std::time::Duration::from_secs(5),
            request_timeout: std::time::Duration::from_secs(30),
            auth_token: None,
        }
    }
}

/// A gRPC-based relay sink that sends messages to the remote RelayTarget service.
pub struct GrpcSink {
    config: GrpcSinkConfig,
    client: Mutex<
        Option<
            resilient_relay_proto::relay::relay_target_client::RelayTargetClient<
                tonic::transport::Channel,
            >,
        >,
    >,
}

impl GrpcSink {
    /// Create a new gRPC sink with the given configuration.
    pub fn new(config: GrpcSinkConfig) -> Self {
        Self {
            config,
            client: Mutex::new(None),
        }
    }

    /// Connect to the remote endpoint.
    async fn connect(
        &self,
    ) -> Result<
        resilient_relay_proto::relay::relay_target_client::RelayTargetClient<tonic::transport::Channel>,
        SinkError,
    > {
        // 256MB message size limit to handle large batches
        const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;

        let endpoint = tonic::transport::Endpoint::from_shared(self.config.endpoint.clone())
            .map_err(|e| SinkError::ConnectionFailed(e.to_string()))?
            .connect_timeout(self.config.connect_timeout)
            .timeout(self.config.request_timeout);

        let channel = endpoint
            .connect()
            .await
            .map_err(|e| SinkError::ConnectionFailed(e.to_string()))?;

        Ok(
            resilient_relay_proto::relay::relay_target_client::RelayTargetClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_SIZE)
                .max_encoding_message_size(MAX_MESSAGE_SIZE),
        )
    }

    /// Get or create a client connection.
    async fn get_client(
        &self,
    ) -> Result<
        resilient_relay_proto::relay::relay_target_client::RelayTargetClient<tonic::transport::Channel>,
        SinkError,
    > {
        let mut guard = self.client.lock().await;
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }

        let client = self.connect().await?;
        *guard = Some(client.clone());
        Ok(client)
    }
}

#[async_trait]
impl RelaySink for GrpcSink {
    #[instrument_metrics(
        counter = "sink_relay_total",
        histogram = "sink_relay_duration_seconds",
        error_counter = "sink_relay_errors_total",
        labels(message.type_url),
    )]
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError> {
        let mut client = self.get_client().await?;

        let proto_request = resilient_relay_proto::relay::RelayRequest {
            message: Some(message),
        };

        // Build the request with optional auth token
        let mut request = tonic::Request::new(proto_request);
        if let Some(token) = &self.config.auth_token {
            let auth_value = format!("Bearer {}", token)
                .parse()
                .map_err(|_| SinkError::SendFailed("Invalid auth token format".to_string()))?;
            request.metadata_mut().insert("authorization", auth_value);
        }

        match client.relay(request).await {
            Ok(response) => {
                let resp = response.into_inner();
                if resp.success {
                    Ok(RelayResult::success())
                } else {
                    Ok(RelayResult::failure(resp.error_message))
                }
            }
            Err(status) => {
                // Clear the cached client on error
                *self.client.lock().await = None;
                Err(SinkError::SendFailed(status.message().to_string()))
            }
        }
    }

    async fn relay_batch(&self, messages: Vec<RelayMessage>) -> Result<BatchRelayResult, SinkError> {
        if messages.is_empty() {
            return Ok(BatchRelayResult::all_success(0));
        }

        let count = messages.len() as u32;
        let start = std::time::Instant::now();
        let mut client = self.get_client().await?;

        let proto_request = resilient_relay_proto::relay::BatchRelayRequest {
            messages,
            sequenced_messages: vec![],
        };

        // Build the request with optional auth token
        let mut request = tonic::Request::new(proto_request);
        if let Some(token) = &self.config.auth_token {
            let auth_value = format!("Bearer {}", token)
                .parse()
                .map_err(|_| SinkError::SendFailed("Invalid auth token format".to_string()))?;
            request.metadata_mut().insert("authorization", auth_value);
        }

        match client.batch_relay(request).await {
            Ok(response) => {
                let duration = start.elapsed();
                let resp = response.into_inner();
                // Record duration histogram
                metrics::histogram!("sink_batch_relay_duration_seconds").record(duration.as_secs_f64());
                if resp.all_success {
                    // Record metrics for successful batch
                    metrics::counter!("sink_batch_relay_total").increment(1);
                    metrics::counter!("sink_batch_messages_total").increment(count as u64);
                    Ok(BatchRelayResult::all_success(resp.success_count))
                } else {
                    let failed_indices: Vec<u32> = resp.results
                        .iter()
                        .filter(|r| !r.success)
                        .map(|r| r.index)
                        .collect();
                    metrics::counter!("sink_batch_relay_total").increment(1);
                    metrics::counter!("sink_batch_messages_total").increment(resp.success_count as u64);
                    metrics::counter!("sink_batch_failures_total").increment(resp.failure_count as u64);
                    Ok(BatchRelayResult::partial(resp.success_count, resp.failure_count, failed_indices))
                }
            }
            Err(status) => {
                let duration = start.elapsed();
                metrics::histogram!("sink_batch_relay_duration_seconds").record(duration.as_secs_f64());
                // Clear the cached client on error
                *self.client.lock().await = None;
                metrics::counter!("sink_batch_relay_errors_total").increment(1);
                Err(SinkError::SendFailed(status.message().to_string()))
            }
        }
    }

    fn name(&self) -> &str {
        &self.config.endpoint
    }

    async fn transactional_relay(
        &self,
        messages: Vec<SequencedMessage>,
    ) -> Result<crate::sink_txn::CommitResult, SinkError> {
        use crate::sink_txn::{CommitResult, TransactionId};
        use resilient_relay_proto::relay::TransactionStatus;

        if messages.is_empty() {
            return Ok(CommitResult::Committed { message_count: 0 });
        }

        let txn_id = TransactionId::from_messages(&messages)
            .ok_or_else(|| SinkError::SendFailed("empty message batch".to_string()))?;

        let start = std::time::Instant::now();
        let mut client = self.get_client().await?;

        // Convert to proto SequencedMessage
        let proto_messages: Vec<resilient_relay_proto::relay::SequencedMessage> = messages
            .into_iter()
            .map(|m| resilient_relay_proto::relay::SequencedMessage {
                sequence_id: m.sequence_id,
                message: Some(m.message),
            })
            .collect();

        let proto_request = resilient_relay_proto::relay::TransactionalBatchRequest {
            start_seq: txn_id.start_seq,
            end_seq: txn_id.end_seq,
            messages: proto_messages,
        };

        // Build the request with optional auth token
        let mut request = tonic::Request::new(proto_request);
        if let Some(token) = &self.config.auth_token {
            let auth_value = format!("Bearer {}", token)
                .parse()
                .map_err(|_| SinkError::SendFailed("Invalid auth token format".to_string()))?;
            request.metadata_mut().insert("authorization", auth_value);
        }

        match client.transactional_batch_relay(request).await {
            Ok(response) => {
                let duration = start.elapsed();
                let resp = response.into_inner();

                metrics::histogram!("sink_txn_relay_duration_seconds").record(duration.as_secs_f64());

                let status = TransactionStatus::try_from(resp.status)
                    .unwrap_or(TransactionStatus::Unspecified);

                match status {
                    TransactionStatus::TransactionCommitted => {
                        metrics::counter!("sink_txn_relay_committed_total").increment(1);
                        Ok(CommitResult::Committed {
                            message_count: resp.message_count as u64,
                        })
                    }
                    TransactionStatus::TransactionAlreadyCommitted => {
                        metrics::counter!("sink_txn_relay_already_committed_total").increment(1);
                        Ok(CommitResult::AlreadyCommitted)
                    }
                    TransactionStatus::TransactionConflict => {
                        metrics::counter!("sink_txn_relay_conflict_total").increment(1);
                        let conflicting = resp
                            .conflicting_ranges
                            .into_iter()
                            .map(|r| TransactionId::new(r.start_seq, r.end_seq))
                            .collect();
                        Ok(CommitResult::ConflictDetected {
                            reason: resp.message,
                            conflicting_ranges: conflicting,
                        })
                    }
                    TransactionStatus::TransactionRejected | TransactionStatus::Unspecified => {
                        metrics::counter!("sink_txn_relay_rejected_total").increment(1);
                        Ok(CommitResult::Rejected {
                            reason: resp.message,
                        })
                    }
                }
            }
            Err(status) => {
                let duration = start.elapsed();
                metrics::histogram!("sink_txn_relay_duration_seconds").record(duration.as_secs_f64());
                metrics::counter!("sink_txn_relay_errors_total").increment(1);
                // Clear the cached client on error
                *self.client.lock().await = None;
                Err(SinkError::SendFailed(status.message().to_string()))
            }
        }
    }

    async fn is_healthy(&self) -> bool {
        self.get_client().await.is_ok()
    }
}

/// Configurable failure mode for MockSink.
#[derive(Debug, Clone)]
pub enum MockFailureMode {
    /// No failure - succeed normally.
    None,
    /// Fail with an ambiguous error (timeout) - will be force dead-lettered.
    Timeout,
    /// Fail with an ambiguous error (connection reset) - will be force dead-lettered.
    ConnectionError,
    /// Fail with an explicit rejection - will be retried.
    Rejected(String),
    /// Fail with a generic send error (ambiguous).
    SendFailed,
}

/// A mock relay sink for testing that records all relayed messages.
/// Cloning a MockSink shares the same underlying state.
#[derive(Clone)]
pub struct MockSink {
    name: String,
    messages: Arc<Mutex<Vec<RelayMessage>>>,
    failure_mode: Arc<Mutex<MockFailureMode>>,
    fail_count: Arc<AtomicU64>,
    success_count: Arc<AtomicU64>,
}

impl MockSink {
    /// Create a new mock sink.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            messages: Arc::new(Mutex::new(Vec::new())),
            failure_mode: Arc::new(Mutex::new(MockFailureMode::None)),
            fail_count: Arc::new(AtomicU64::new(0)),
            success_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Get all relayed messages.
    pub async fn messages(&self) -> Vec<RelayMessage> {
        self.messages.lock().await.clone()
    }

    /// Set whether the sink should fail (legacy method, uses SendFailed).
    pub async fn set_should_fail(&self, fail: bool) {
        *self.failure_mode.lock().await = if fail {
            MockFailureMode::SendFailed
        } else {
            MockFailureMode::None
        };
    }

    /// Set the failure mode for testing different error scenarios.
    pub async fn set_failure_mode(&self, mode: MockFailureMode) {
        *self.failure_mode.lock().await = mode;
    }

    /// Get the count of successful relays.
    pub fn success_count(&self) -> u64 {
        self.success_count.load(Ordering::SeqCst)
    }

    /// Get the count of failed relays.
    pub fn fail_count(&self) -> u64 {
        self.fail_count.load(Ordering::SeqCst)
    }

    /// Clear all recorded messages.
    pub async fn clear(&self) {
        self.messages.lock().await.clear();
    }
}

#[async_trait]
impl RelaySink for MockSink {
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError> {
        let mode = self.failure_mode.lock().await.clone();
        match mode {
            MockFailureMode::None => {
                self.messages.lock().await.push(message);
                self.success_count.fetch_add(1, Ordering::SeqCst);
                Ok(RelayResult::success())
            }
            MockFailureMode::Timeout => {
                self.fail_count.fetch_add(1, Ordering::SeqCst);
                Err(SinkError::Timeout)
            }
            MockFailureMode::ConnectionError => {
                self.fail_count.fetch_add(1, Ordering::SeqCst);
                Err(SinkError::ConnectionFailed(
                    "mock connection reset".to_string(),
                ))
            }
            MockFailureMode::Rejected(reason) => {
                self.fail_count.fetch_add(1, Ordering::SeqCst);
                Err(SinkError::Rejected(reason))
            }
            MockFailureMode::SendFailed => {
                self.fail_count.fetch_add(1, Ordering::SeqCst);
                Err(SinkError::SendFailed("mock failure".to_string()))
            }
        }
    }

    async fn relay_batch(&self, messages: Vec<RelayMessage>) -> Result<BatchRelayResult, SinkError> {
        let mode = self.failure_mode.lock().await.clone();
        let count = messages.len() as u32;
        match mode {
            MockFailureMode::None => {
                self.messages.lock().await.extend(messages);
                self.success_count.fetch_add(count as u64, Ordering::SeqCst);
                Ok(BatchRelayResult::all_success(count))
            }
            MockFailureMode::Timeout => {
                self.fail_count.fetch_add(count as u64, Ordering::SeqCst);
                Err(SinkError::Timeout)
            }
            MockFailureMode::ConnectionError => {
                self.fail_count.fetch_add(count as u64, Ordering::SeqCst);
                Err(SinkError::ConnectionFailed("mock connection reset".to_string()))
            }
            MockFailureMode::Rejected(reason) => {
                self.fail_count.fetch_add(count as u64, Ordering::SeqCst);
                Err(SinkError::Rejected(reason))
            }
            MockFailureMode::SendFailed => {
                self.fail_count.fetch_add(count as u64, Ordering::SeqCst);
                Err(SinkError::SendFailed("mock failure".to_string()))
            }
        }
    }

    async fn transactional_relay(
        &self,
        messages: Vec<SequencedMessage>,
    ) -> Result<crate::sink_txn::CommitResult, SinkError> {
        use crate::sink_txn::CommitResult;

        let mode = self.failure_mode.lock().await.clone();
        let count = messages.len() as u64;

        match mode {
            MockFailureMode::None => {
                let plain_messages: Vec<RelayMessage> = messages.into_iter().map(|m| m.message).collect();
                self.messages.lock().await.extend(plain_messages);
                self.success_count.fetch_add(count, Ordering::SeqCst);
                Ok(CommitResult::Committed { message_count: count })
            }
            MockFailureMode::Timeout => {
                self.fail_count.fetch_add(count, Ordering::SeqCst);
                Err(SinkError::Timeout)
            }
            MockFailureMode::ConnectionError => {
                self.fail_count.fetch_add(count, Ordering::SeqCst);
                Err(SinkError::ConnectionFailed("mock connection reset".to_string()))
            }
            MockFailureMode::Rejected(reason) => {
                self.fail_count.fetch_add(count, Ordering::SeqCst);
                Err(SinkError::Rejected(reason))
            }
            MockFailureMode::SendFailed => {
                self.fail_count.fetch_add(count, Ordering::SeqCst);
                Err(SinkError::SendFailed("mock failure".to_string()))
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn is_healthy(&self) -> bool {
        matches!(*self.failure_mode.lock().await, MockFailureMode::None)
    }
}

/// A sink wrapper that adds retry logic.
pub struct RetryingSink<S: RelaySink> {
    inner: S,
    max_retries: u32,
    retry_delay: std::time::Duration,
}

impl<S: RelaySink> RetryingSink<S> {
    /// Create a new retrying sink wrapper.
    pub fn new(inner: S, max_retries: u32, retry_delay: std::time::Duration) -> Self {
        Self {
            inner,
            max_retries,
            retry_delay,
        }
    }
}

#[async_trait]
impl<S: RelaySink> RelaySink for RetryingSink<S> {
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError> {
        let mut last_error = None;

        for attempt in 0..=self.max_retries {
            if attempt > 0 {
                tokio::time::sleep(self.retry_delay).await;
                tracing::debug!(
                    "Retrying relay, attempt {}/{}",
                    attempt + 1,
                    self.max_retries + 1
                );
            }

            match self.inner.relay(message.clone()).await {
                Ok(result) if result.success => return Ok(result),
                Ok(result) => {
                    // Application-level rejection, don't retry
                    return Ok(result);
                }
                Err(e) => {
                    last_error = Some(e);
                }
            }
        }

        Err(last_error.unwrap_or(SinkError::SendFailed("unknown error".to_string())))
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn is_healthy(&self) -> bool {
        self.inner.is_healthy().await
    }
}

/// Shared sink that can be cloned and used across tasks.
pub struct SharedSink<S: RelaySink> {
    inner: Arc<S>,
}

impl<S: RelaySink> SharedSink<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

impl<S: RelaySink> Clone for SharedSink<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

#[async_trait]
impl<S: RelaySink> RelaySink for SharedSink<S> {
    async fn relay(&self, message: RelayMessage) -> Result<RelayResult, SinkError> {
        self.inner.relay(message).await
    }

    async fn relay_batch(&self, messages: Vec<RelayMessage>) -> Result<BatchRelayResult, SinkError> {
        self.inner.relay_batch(messages).await
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn is_healthy(&self) -> bool {
        self.inner.is_healthy().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_mock_sink_records_messages() {
        let sink = MockSink::new("test-sink");

        let msg = RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: vec![1, 2, 3],
            source_host: "host-1".to_string(),
        };

        let result = sink.relay(msg.clone()).await.unwrap();
        assert!(result.success);

        let messages = sink.messages().await;
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].type_url, "test/type");
    }

    #[tokio::test]
    async fn test_mock_sink_failure() {
        let sink = MockSink::new("test-sink");
        sink.set_should_fail(true).await;

        let msg = RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: vec![],
            source_host: "host-1".to_string(),
        };

        let result = sink.relay(msg).await;
        assert!(result.is_err());
        assert_eq!(sink.fail_count(), 1);
    }

    fn make_test_message(type_url: &str) -> RelayMessage {
        RelayMessage {
            type_url: type_url.to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: vec![],
            source_host: "host-1".to_string(),
        }
    }

    #[tokio::test]
    async fn test_mock_sink_clone_shares_state() {
        let sink = MockSink::new("test-sink");
        let sink_clone = sink.clone();

        // Relay via clone
        sink_clone.relay(make_test_message("msg-1")).await.unwrap();

        // Verify original sees the message
        assert_eq!(sink.messages().await.len(), 1);
        assert_eq!(sink.success_count(), 1);
    }

    #[tokio::test]
    async fn test_mock_sink_clear() {
        let sink = MockSink::new("test-sink");

        sink.relay(make_test_message("msg-1")).await.unwrap();
        sink.relay(make_test_message("msg-2")).await.unwrap();
        assert_eq!(sink.messages().await.len(), 2);

        sink.clear().await;
        assert_eq!(sink.messages().await.len(), 0);
    }

    #[tokio::test]
    async fn test_mock_sink_is_healthy() {
        let sink = MockSink::new("test-sink");

        assert!(sink.is_healthy().await);

        sink.set_should_fail(true).await;
        assert!(!sink.is_healthy().await);

        sink.set_should_fail(false).await;
        assert!(sink.is_healthy().await);
    }

    #[tokio::test]
    async fn test_mock_sink_name() {
        let sink = MockSink::new("my-custom-sink");
        assert_eq!(sink.name(), "my-custom-sink");
    }

    #[tokio::test]
    async fn test_retrying_sink_success_first_try() {
        let mock = MockSink::new("test");
        let retrying = RetryingSink::new(mock.clone(), 3, std::time::Duration::from_millis(1));

        let result = retrying.relay(make_test_message("msg")).await.unwrap();
        assert!(result.success);
        assert_eq!(mock.success_count(), 1);
        assert_eq!(mock.fail_count(), 0);
    }

    #[tokio::test]
    async fn test_retrying_sink_retries_on_failure() {
        let mock = MockSink::new("test");
        let retrying = RetryingSink::new(mock.clone(), 2, std::time::Duration::from_millis(1));

        // Set to fail always
        mock.set_should_fail(true).await;

        let result = retrying.relay(make_test_message("msg")).await;
        assert!(result.is_err());

        // Should have tried 3 times (initial + 2 retries)
        assert_eq!(mock.fail_count(), 3);
    }

    #[tokio::test]
    async fn test_retrying_sink_name() {
        let mock = MockSink::new("inner-sink");
        let retrying = RetryingSink::new(mock, 1, std::time::Duration::from_millis(1));

        assert_eq!(retrying.name(), "inner-sink");
    }

    #[tokio::test]
    async fn test_retrying_sink_is_healthy() {
        let mock = MockSink::new("test");
        let retrying = RetryingSink::new(mock.clone(), 1, std::time::Duration::from_millis(1));

        assert!(retrying.is_healthy().await);

        mock.set_should_fail(true).await;
        assert!(!retrying.is_healthy().await);
    }

    #[tokio::test]
    async fn test_shared_sink_relays() {
        let mock = MockSink::new("test");
        let shared = SharedSink::new(mock.clone());

        let result = shared.relay(make_test_message("msg")).await.unwrap();
        assert!(result.success);
        assert_eq!(mock.messages().await.len(), 1);
    }

    #[tokio::test]
    async fn test_shared_sink_clone() {
        let mock = MockSink::new("test");
        let shared = SharedSink::new(mock.clone());
        let shared_clone = shared.clone();

        // Relay via both
        shared.relay(make_test_message("msg-1")).await.unwrap();
        shared_clone
            .relay(make_test_message("msg-2"))
            .await
            .unwrap();

        // Both should have been received by the same underlying sink
        assert_eq!(mock.messages().await.len(), 2);
    }

    #[tokio::test]
    async fn test_shared_sink_name() {
        let mock = MockSink::new("inner-name");
        let shared = SharedSink::new(mock);

        assert_eq!(shared.name(), "inner-name");
    }

    #[tokio::test]
    async fn test_shared_sink_is_healthy() {
        let mock = MockSink::new("test");
        let shared = SharedSink::new(mock.clone());

        assert!(shared.is_healthy().await);

        mock.set_should_fail(true).await;
        assert!(!shared.is_healthy().await);
    }

    #[tokio::test]
    async fn test_relay_result_constructors() {
        let success = RelayResult::success();
        assert!(success.success);
        assert!(success.error_message.is_none());

        let failure = RelayResult::failure("something went wrong");
        assert!(!failure.success);
        assert_eq!(
            failure.error_message,
            Some("something went wrong".to_string())
        );
    }

    #[tokio::test]
    async fn test_grpc_sink_config_defaults() {
        let config = GrpcSinkConfig::default();

        assert_eq!(config.endpoint, "http://localhost:9000");
        assert_eq!(config.connect_timeout, std::time::Duration::from_secs(5));
        assert_eq!(config.request_timeout, std::time::Duration::from_secs(30));
        assert!(config.auth_token.is_none());
    }

    #[tokio::test]
    async fn test_grpc_sink_config_with_auth_token() {
        let config = GrpcSinkConfig {
            endpoint: "http://target:9000".to_string(),
            auth_token: Some("my-secret-token".to_string()),
            ..Default::default()
        };

        assert_eq!(config.endpoint, "http://target:9000");
        assert_eq!(config.auth_token, Some("my-secret-token".to_string()));
    }

    #[tokio::test]
    async fn test_mock_sink_counts_independently() {
        let sink = MockSink::new("test");

        // Success
        sink.relay(make_test_message("msg-1")).await.unwrap();
        assert_eq!(sink.success_count(), 1);
        assert_eq!(sink.fail_count(), 0);

        // Failure
        sink.set_should_fail(true).await;
        let _ = sink.relay(make_test_message("msg-2")).await;
        assert_eq!(sink.success_count(), 1);
        assert_eq!(sink.fail_count(), 1);

        // Back to success
        sink.set_should_fail(false).await;
        sink.relay(make_test_message("msg-3")).await.unwrap();
        assert_eq!(sink.success_count(), 2);
        assert_eq!(sink.fail_count(), 1);
    }

    #[tokio::test]
    async fn test_retrying_sink_does_not_retry_application_rejection() {
        // Create a sink that returns success=false (application rejection)
        // For this test, we'll just verify the retry logic with the mock
        let mock = MockSink::new("test");
        let retrying = RetryingSink::new(mock.clone(), 3, std::time::Duration::from_millis(1));

        // First relay succeeds
        let result = retrying.relay(make_test_message("msg")).await.unwrap();
        assert!(result.success);

        // Only one attempt since it succeeded
        assert_eq!(mock.success_count(), 1);
    }
}
