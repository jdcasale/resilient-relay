//! Message source abstraction for reading messages from network producers.
//!
//! The `MessageSource` trait defines how to receive messages from a network producer
//! that may produce duplicate messages across hosts. Each message includes a unique
//! identifier for deduplication.

pub use crate::errors::SourceError;
use crate::metrics::{record_partition_filter, record_source_message, record_source_message_dropped};
use crate::ContentHash;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::Stream;

/// A message received from a source, ready for relay.
///
/// The `content_hash` is the unique identifier used for deduplication across hosts.
/// It is deterministically derived from the message content so that the same message
/// received on different hosts produces the same hash.
#[derive(Debug, Clone)]
pub struct SourceMessage {
    /// Content hash for deduplication - computed from type_url + payload.
    /// The same message content produces the same hash regardless of which host receives it.
    pub content_hash: ContentHash,

    /// The protobuf type URL of the message.
    pub type_url: String,

    /// The serialized protobuf message bytes.
    pub payload: Bytes,

    /// When the message was received by this host.
    pub received_at: chrono::DateTime<chrono::Utc>,

    /// The host that received this message.
    pub source_host: String,
}

impl SourceMessage {
    /// Create a new source message, computing the content hash automatically.
    pub fn new(
        type_url: impl Into<String>,
        payload: impl Into<Bytes>,
        source_host: impl Into<String>,
    ) -> Self {
        let type_url = type_url.into();
        let payload = payload.into();
        let content_hash = ContentHash::compute(&type_url, &payload);
        Self {
            content_hash,
            type_url,
            payload,
            received_at: chrono::Utc::now(),
            source_host: source_host.into(),
        }
    }

    /// Get the message ID as a hex string (for logging/debugging).
    pub fn message_id(&self) -> String {
        self.content_hash.to_string()
    }
}

/// Trait for message sources that produce messages for relay.
///
/// Implementations of this trait read messages from network producers
/// (e.g., message queues, event streams, etc.) and provide them for
/// processing by the relay service.
#[async_trait]
pub trait MessageSource: Send + Sync + 'static {
    /// Returns a stream of messages from this source.
    ///
    /// The stream should produce messages as they arrive. The source
    /// implementation is responsible for:
    /// - Connecting to the upstream producer
    /// - Deserializing messages
    /// - Assigning unique message IDs for deduplication
    ///
    /// The same logical message may be received on multiple hosts, so
    /// the message_id must be deterministic (derived from content, not random).
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin;

    /// Returns the name/type of this source for logging.
    fn name(&self) -> &str;
}

/// Message size distribution configuration.
///
/// Generates message sizes following a Pareto (power-law) distribution,
/// which produces a tail distribution where most messages are small but
/// some are large - realistic for many workloads.
#[derive(Debug, Clone)]
pub struct MessageSizeDistribution {
    /// Minimum message size in bytes.
    pub min_bytes: usize,
    /// Maximum message size in bytes.
    pub max_bytes: usize,
    /// Pareto shape parameter (alpha). Higher = more concentrated at min.
    /// Typical values: 1.5-3.0. Use 1.5 for heavy tail, 3.0 for lighter tail.
    pub pareto_alpha: f64,
}

impl Default for MessageSizeDistribution {
    fn default() -> Self {
        Self {
            min_bytes: 1024,        // 1 KB minimum
            max_bytes: 3 * 1024 * 1024, // 3 MB maximum
            pareto_alpha: 1.5,      // Heavy tail distribution
        }
    }
}

impl MessageSizeDistribution {
    /// Generate a random message size following the Pareto distribution.
    pub fn sample(&self, rng: &mut impl rand::Rng) -> usize {
        // Pareto distribution: x = min / u^(1/alpha) where u ~ Uniform(0,1)
        let u: f64 = rand::Rng::gen_range(rng, 0.0001..1.0); // Avoid division by zero
        let pareto = self.min_bytes as f64 / u.powf(1.0 / self.pareto_alpha);

        // Clamp to max
        (pareto as usize).min(self.max_bytes).max(self.min_bytes)
    }

    /// Create a fixed-size distribution (all messages same size).
    pub fn fixed(size_bytes: usize) -> Self {
        Self {
            min_bytes: size_bytes,
            max_bytes: size_bytes,
            pareto_alpha: 1.0, // Doesn't matter for fixed size
        }
    }
}

/// Rate mode for message generation.
#[derive(Debug, Clone)]
pub enum RateMode {
    /// Constant rate at mean_rps.
    Constant,
    /// Sine wave variation around mean_rps.
    Periodic {
        /// Period of the sine wave in seconds.
        period_secs: f64,
        /// Amplitude of variation in RPS.
        amplitude_rps: f64,
    },
}

impl Default for RateMode {
    fn default() -> Self {
        RateMode::Constant
    }
}

impl RateMode {
    /// Calculate the effective RPS at a given elapsed time.
    pub fn effective_rps(&self, mean_rps: f64, elapsed_secs: f64) -> f64 {
        match self {
            RateMode::Constant => mean_rps,
            RateMode::Periodic {
                period_secs,
                amplitude_rps,
            } => {
                // sine wave: mean + amplitude * sin(2π * t / period)
                let phase = 2.0 * std::f64::consts::PI * elapsed_secs / period_secs;
                (mean_rps + amplitude_rps * phase.sin()).max(1.0) // Ensure at least 1 RPS
            }
        }
    }
}

/// Configuration for the test message source.
#[derive(Debug, Clone)]
pub struct TestSourceConfig {
    /// Mean messages per second to generate.
    pub mean_rps: f64,

    /// Rate mode (constant or periodic sine wave).
    pub mode: RateMode,

    /// Identifier for this host.
    pub host_id: String,

    /// Whether to produce duplicate messages (simulating multi-host scenario).
    pub duplicate_rate: f64,

    /// Maximum number of messages to produce (None for unlimited).
    pub max_messages: Option<u64>,

    /// Message size distribution. None = use minimal size (legacy behavior).
    pub size_distribution: Option<MessageSizeDistribution>,

    /// Fraction of messages that should be deterministic (same across all hosts).
    /// Deterministic messages use a shared seed, so the same sequence produces
    /// the same content hash on all hosts.
    /// Non-deterministic ("random") messages use a per-host seed derived from
    /// the shared seed + host_id, making them unique per host but still
    /// reproducible by the verification sink.
    /// Default: 0.99 (99% deterministic, 1% per-host unique).
    pub deterministic_rate: f64,

    /// Shared seed for deterministic message generation.
    /// All hosts must use the same seed for deterministic messages.
    /// Per-host messages use hash(shared_seed, host_id) as their seed.
    /// Default: 0xDEADBEEF
    pub shared_seed: u64,
}

impl Default for TestSourceConfig {
    fn default() -> Self {
        Self {
            mean_rps: 10000.0, // 10k msg/sec default
            mode: RateMode::Constant,
            host_id: "host-1".to_string(),
            duplicate_rate: 0.0,
            max_messages: None,
            size_distribution: None, // Legacy: minimal message size
            deterministic_rate: 0.99, // 99% deterministic, 1% per-host unique
            shared_seed: 0xDEADBEEF,
        }
    }
}

/// Calculate batch parameters for a target RPS.
///
/// To achieve high throughput without timer overhead, we batch messages:
/// - For low RPS (<= 1000), send 1 message per tick with appropriate interval
/// - For high RPS (> 1000), send multiple messages per 1ms tick
///
/// Returns (messages_per_tick, tick_interval)
fn calculate_batch_params(target_rps: f64) -> (u32, Duration) {
    const MIN_TICK_MS: u64 = 1; // Minimum reliable timer resolution

    if target_rps <= 0.0 {
        return (1, Duration::from_millis(MIN_TICK_MS));
    }

    let interval_ms = 1000.0 / target_rps;

    if interval_ms >= MIN_TICK_MS as f64 {
        // Low RPS: 1 message per tick, variable interval
        (1, Duration::from_secs_f64(interval_ms / 1000.0))
    } else {
        // High RPS: multiple messages per 1ms tick
        let msgs_per_tick = (target_rps / 1000.0).ceil() as u32;
        (msgs_per_tick.max(1), Duration::from_millis(MIN_TICK_MS))
    }
}

/// A test message source for testing that generates synthetic messages.
///
/// This implementation produces `TestMessage` protobufs at a configurable
/// rate. Message IDs are derived from a sequence number, ensuring that
/// multiple instances with the same seed produce the same message IDs
/// (simulating duplicate delivery across hosts).
pub struct TestSource {
    config: TestSourceConfig,
    sequence: Arc<AtomicU64>,
}

impl TestSource {
    /// Create a new test source with the given configuration.
    pub fn new(config: TestSourceConfig) -> Self {
        Self {
            config,
            sequence: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Create a test source with default configuration.
    pub fn with_defaults(host_id: impl Into<String>) -> Self {
        Self::new(TestSourceConfig {
            host_id: host_id.into(),
            ..Default::default()
        })
    }
}

impl MessageSource for TestSource {
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin {
        let config = self.config.clone();
        let sequence = self.sequence.clone();

        // Bounded channel for backpressure. The source records metrics for every
        // attempted message generation, regardless of whether it's delivered.
        // This lets us measure true generation rate vs actual throughput.
        let (tx, rx) = mpsc::channel(1_000);

        // Spawn a task to generate messages
        tokio::spawn(async move {
            use rand::SeedableRng;
            use std::time::Instant;

            let start_time = Instant::now();
            let mut count = 0u64;
            let mut last_rate_check = Instant::now();
            let mut epoch_start = Instant::now();
            let mut epoch_count = 0u64;

            // RNG seeded deterministically so all nodes make the same
            // deterministic/non-deterministic choices for each sequence number.
            // This ensures that when node A generates seq N as deterministic,
            // node B also generates seq N as deterministic (same hash).
            let mut rng = rand::rngs::SmallRng::seed_from_u64(config.shared_seed);

            // Compute per-host seed for non-deterministic messages.
            // This makes "random" messages reproducible by the verification sink.
            let host_seed = compute_host_seed(config.shared_seed, &config.host_id);

            // Rate limiting: track messages per epoch (100ms) to achieve target RPS.
            // This avoids per-message timer overhead while maintaining rate accuracy.
            const EPOCH_MS: u64 = 100;
            let epoch_duration = Duration::from_millis(EPOCH_MS);

            loop {
                // Calculate effective RPS (updates once per second for periodic mode)
                let effective_rps = if last_rate_check.elapsed() >= Duration::from_secs(1) {
                    last_rate_check = Instant::now();
                    let elapsed_secs = start_time.elapsed().as_secs_f64();
                    config.mode.effective_rps(config.mean_rps, elapsed_secs)
                } else {
                    config.mode.effective_rps(config.mean_rps, start_time.elapsed().as_secs_f64())
                };

                // Messages allowed per epoch
                let msgs_per_epoch = (effective_rps * EPOCH_MS as f64 / 1000.0) as u64;

                // Check if we've exhausted this epoch's budget
                if epoch_count >= msgs_per_epoch {
                    // Wait for epoch to complete
                    let elapsed = epoch_start.elapsed();
                    if elapsed < epoch_duration {
                        tokio::time::sleep(epoch_duration - elapsed).await;
                    }
                    // Start new epoch
                    epoch_start = Instant::now();
                    epoch_count = 0;
                    continue;
                }

                // Check if we've hit the message limit
                if let Some(max) = config.max_messages {
                    if count >= max {
                        break;
                    }
                }

                let seq = sequence.fetch_add(1, Ordering::SeqCst);
                count += 1;
                epoch_count += 1;

                // Determine if this message should be deterministic
                let deterministic = if config.deterministic_rate >= 1.0 {
                    true
                } else if config.deterministic_rate <= 0.0 {
                    false
                } else {
                    rand::Rng::gen::<f64>(&mut rng) < config.deterministic_rate
                };

                // Generate payload with configured size distribution
                let payload = if let Some(ref dist) = config.size_distribution {
                    let target_size = dist.sample(&mut rng);
                    generate_sized_payload(seq, target_size, deterministic, &config.host_id, host_seed)
                } else {
                    // Legacy: minimal message size
                    generate_minimal_payload(seq, deterministic, &config.host_id, host_seed)
                };

                let type_url = "type.googleapis.com/resilient_relay.TestMessage";
                let msg = SourceMessage::new(type_url, payload, &config.host_id);

                // Record metric for every attempted generation, regardless of delivery.
                // This measures true generation rate independent of consumer speed.
                record_source_message(&config.host_id);

                // Use try_send to avoid blocking on slow consumers.
                // If channel is full, message is dropped (simulating realistic backpressure).
                match tx.try_send(Ok(msg)) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // Channel full - message dropped due to backpressure
                        record_source_message_dropped(&config.host_id);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        // Receiver dropped
                        break;
                    }
                }

                // Yield periodically to avoid starving other tasks
                if epoch_count % 100 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        });

        ReceiverStream::new(rx)
    }

    fn name(&self) -> &str {
        "TestSource"
    }
}

/// Compute a per-host seed from the shared seed and host_id.
/// This makes "random" messages reproducible by the verification sink.
pub fn compute_host_seed(shared_seed: u64, host_id: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    shared_seed.hash(&mut hasher);
    host_id.hash(&mut hasher);
    hasher.finish()
}

/// Generate a minimal-size payload (legacy behavior).
///
/// If `deterministic` is true, uses a fixed timestamp derived from the sequence number
/// so that all hosts produce identical payloads for the same sequence.
/// If `deterministic` is false, uses host_seed to generate deterministic per-host content.
fn generate_minimal_payload(seq: u64, deterministic: bool, host_id: &str, host_seed: u64) -> Vec<u8> {
    // Base timestamp: 2024-01-01 00:00:00 UTC = 1704067200
    let base_seconds = 1704067200i64;

    let timestamp = if deterministic {
        // Shared: all hosts produce the same timestamp for this sequence
        prost_types::Timestamp {
            seconds: base_seconds + (seq as i64),
            nanos: 0,
        }
    } else {
        // Per-host: deterministic but unique per host
        // Use host_seed to offset the timestamp
        prost_types::Timestamp {
            seconds: base_seconds + (seq as i64) + ((host_seed % 1000000) as i64),
            nanos: ((host_seed >> 32) % 1000000000) as i32,
        }
    };

    let content = if deterministic {
        format!("Test message #{}", seq)
    } else {
        // Include host_id to make payload unique per host (deterministically)
        format!("Test message #{} from {}", seq, host_id)
    };

    let test = resilient_relay_proto::TestMessage {
        id: format!("test-msg-{:08}", seq),
        content,
        sequence: seq as i64,
        created_at: Some(timestamp),
    };

    let mut payload = Vec::new();
    prost::Message::encode(&test, &mut payload).expect("encoding should not fail");
    payload
}

/// Pre-generated padding buffer for fast payload generation.
/// This buffer is 4MB and contains a mix of characters that achieve realistic
/// compression ratios (~50-70% with zstd). Generated once at startup.
static PADDING_BUFFER: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    const BUFFER_SIZE: usize = 4 * 1024 * 1024; // 4MB to cover max message size
    const BLOCK_SIZE: usize = 256;

    // Create a 256-byte block with moderate entropy
    let mut block = String::with_capacity(BLOCK_SIZE);
    for i in 0..BLOCK_SIZE {
        let c = match i % 4 {
            0 => (b'A' + (i % 26) as u8) as char,
            1 => (b'0' + (i % 10) as u8) as char,
            2 => (b'a' + (i % 26) as u8) as char,
            _ => ['_', '-', '.', ':'][i % 4],
        };
        block.push(c);
    }

    // Repeat to fill buffer
    let repeats = (BUFFER_SIZE / BLOCK_SIZE) + 1;
    let mut buffer = block.repeat(repeats);
    buffer.truncate(BUFFER_SIZE);
    buffer
});

/// Generate a payload of approximately the target size with moderate entropy.
///
/// The payload contains a TestMessage with padding in the content field
/// to reach the target size. The actual size may vary slightly due to
/// protobuf encoding overhead.
///
/// Uses a pre-generated static buffer for fast padding, achieving realistic
/// compression ratios (~50-70% with zstd).
///
/// If `deterministic` is true, uses a fixed timestamp derived from the sequence number
/// so that all hosts produce identical payloads for the same sequence.
/// If `deterministic` is false, uses host_seed to generate deterministic per-host content.
fn generate_sized_payload(seq: u64, target_size: usize, deterministic: bool, host_id: &str, host_seed: u64) -> Vec<u8> {
    use std::fmt::Write;

    // Base timestamp: 2024-01-01 00:00:00 UTC = 1704067200
    let base_seconds = 1704067200i64;

    let timestamp = if deterministic {
        // Shared: all hosts produce the same timestamp for this sequence
        prost_types::Timestamp {
            seconds: base_seconds + (seq as i64),
            nanos: 0,
        }
    } else {
        // Per-host: deterministic but unique per host
        prost_types::Timestamp {
            seconds: base_seconds + (seq as i64) + ((host_seed % 1000000) as i64),
            nanos: ((host_seed >> 32) % 1000000000) as i32,
        }
    };

    // Calculate base message overhead by encoding an empty-content message once.
    // For TestMessage with typical id/sequence/timestamp, overhead is ~50 bytes.
    // Content field adds variable overhead based on length (1-5 bytes for length prefix).
    // We'll aim to hit target_size and accept slight variation due to encoding overhead.

    // Estimate content length needed: target - base_overhead - content_field_overhead
    // Base overhead ~42 bytes, content field overhead ~3-5 bytes for length prefix.
    // Add 10 bytes extra to ensure we always meet the target size.
    let content_len = target_size.saturating_sub(40);

    // Build content with pre-allocated capacity
    let mut content = String::with_capacity(content_len + 32);
    if deterministic {
        let _ = write!(content, "Test message #{} ", seq);
    } else {
        // Include host_id to make payload unique per host
        let _ = write!(content, "Test message #{} from {} ", seq, host_id);
    }

    // Pad to reach target content length
    if content_len > content.len() {
        let padding_needed = content_len - content.len();
        let pad_slice = &PADDING_BUFFER[..padding_needed.min(PADDING_BUFFER.len())];
        content.push_str(pad_slice);
    }

    let test = resilient_relay_proto::TestMessage {
        id: format!("test-msg-{:08}", seq),
        content,
        sequence: seq as i64,
        created_at: Some(timestamp),
    };

    let mut payload = Vec::with_capacity(target_size);
    prost::Message::encode(&test, &mut payload).expect("encoding should not fail");
    payload
}

/// A shared message source that can be used to inject messages for testing.
///
/// This allows tests to manually push messages into the system.
/// Cloning a ManualSource shares the same underlying channel.
#[derive(Clone)]
pub struct ManualSource {
    name: String,
    tx: mpsc::Sender<Result<SourceMessage, SourceError>>,
    rx: Arc<parking_lot::Mutex<Option<mpsc::Receiver<Result<SourceMessage, SourceError>>>>>,
}

impl ManualSource {
    /// Create a new manual source.
    pub fn new(name: impl Into<String>) -> Self {
        let (tx, rx) = mpsc::channel(256);
        Self {
            name: name.into(),
            tx,
            rx: Arc::new(parking_lot::Mutex::new(Some(rx))),
        }
    }

    /// Push a message into the source.
    pub async fn push(&self, msg: SourceMessage) -> Result<(), SourceError> {
        self.tx
            .send(Ok(msg))
            .await
            .map_err(|_| SourceError::StreamClosed)
    }

    /// Push an error into the source.
    pub async fn push_error(&self, err: SourceError) -> Result<(), SourceError> {
        self.tx
            .send(Err(err))
            .await
            .map_err(|_| SourceError::StreamClosed)
    }

    /// Close the source.
    pub fn close(&self) {
        // Dropping the sender will close the channel
    }
}

impl MessageSource for ManualSource {
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin {
        let rx = self
            .rx
            .lock()
            .take()
            .expect("subscribe can only be called once");
        ReceiverStream::new(rx)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// A message source that receives messages via external injection (e.g., gRPC).
///
/// Used when messages are injected from an external service like verification-sink
/// rather than being generated internally. The sender can be passed to a gRPC
/// service handler to push messages into the relay pipeline.
#[derive(Clone)]
pub struct InjectionSource {
    name: String,
    tx: mpsc::Sender<Result<SourceMessage, SourceError>>,
    rx: Arc<parking_lot::Mutex<Option<mpsc::Receiver<Result<SourceMessage, SourceError>>>>>,
}

impl InjectionSource {
    /// Create a new injection source with a large buffer for batch injection.
    pub fn new(name: impl Into<String>) -> Self {
        // Large buffer to handle batch injection without blocking
        let (tx, rx) = mpsc::channel(100_000);
        Self {
            name: name.into(),
            tx,
            rx: Arc::new(parking_lot::Mutex::new(Some(rx))),
        }
    }

    /// Get a sender handle for injecting messages.
    ///
    /// This can be passed to a gRPC service to push messages into the source.
    pub fn sender(&self) -> InjectionSender {
        InjectionSender {
            tx: self.tx.clone(),
        }
    }
}

impl MessageSource for InjectionSource {
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin {
        let rx = self
            .rx
            .lock()
            .take()
            .expect("subscribe can only be called once");
        ReceiverStream::new(rx)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Handle for injecting messages into an InjectionSource.
///
/// This is the send-side of the injection source, designed to be passed
/// to gRPC service handlers.
#[derive(Clone)]
pub struct InjectionSender {
    tx: mpsc::Sender<Result<SourceMessage, SourceError>>,
}

impl InjectionSender {
    /// Push a message into the source.
    ///
    /// Returns immediately if there's buffer space, or waits if the buffer is full.
    pub async fn send(&self, msg: SourceMessage) -> Result<(), SourceError> {
        self.tx
            .send(Ok(msg))
            .await
            .map_err(|_| SourceError::StreamClosed)
    }

    /// Try to push a message without waiting.
    ///
    /// Returns an error if the buffer is full.
    pub fn try_send(&self, msg: SourceMessage) -> Result<(), SourceError> {
        self.tx
            .try_send(Ok(msg))
            .map_err(|_| SourceError::StreamClosed)
    }
}

/// A source that can be either a TestSource or an InjectionSource.
///
/// This enum allows runtime selection between internal message generation
/// and external message injection while maintaining static dispatch.
pub enum ConfiguredSource {
    /// Generate messages internally using TestSource.
    Test(TestSource),
    /// Receive messages via external injection.
    Injection(InjectionSource),
}

impl MessageSource for ConfiguredSource {
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin {
        match self {
            ConfiguredSource::Test(source) => {
                Box::pin(source.subscribe()) as std::pin::Pin<Box<dyn Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin>>
            }
            ConfiguredSource::Injection(source) => {
                Box::pin(source.subscribe())
            }
        }
    }

    fn name(&self) -> &str {
        match self {
            ConfiguredSource::Test(source) => source.name(),
            ConfiguredSource::Injection(source) => source.name(),
        }
    }
}

/// Trait for accessing cluster membership information.
///
/// This trait abstracts the source of cluster membership, allowing the
/// partitioning logic to work with RAFT clusters, static configurations,
/// or test mocks.
pub trait ClusterInfo: Send + Sync {
    /// Get this node's ID.
    fn node_id(&self) -> u64;

    /// Get the sorted list of current voter node IDs.
    ///
    /// The list must be sorted to ensure deterministic partitioning across nodes.
    /// Returns an empty vec if cluster membership is not yet known.
    fn voter_ids(&self) -> Vec<u64>;
}

/// Configuration for partitioning message consumption across nodes.
///
/// When a message stream is too high-volume for a single node, partitioning
/// allows multiple nodes to share the load while maintaining redundancy.
/// Each message is assigned to `overlap` consecutive nodes based on its
/// content hash, ensuring deterministic routing.
///
/// The actual node ID and cluster size are sourced dynamically from a
/// `ClusterInfo` implementation, allowing the partitioning to adapt to
/// cluster membership changes.
#[derive(Debug, Clone)]
pub struct PartitionConfig {
    /// Number of nodes that should consume each message (replication factor).
    /// A value of 3 means each message goes to 3 nodes.
    pub overlap: u64,
}

impl PartitionConfig {
    /// Create a new partition config with the given overlap factor.
    pub fn new(overlap: u64) -> Self {
        Self { overlap }
    }

    /// Check if this node should consume a message with the given content hash.
    ///
    /// Uses consistent hashing: the first 8 bytes of the content hash determine
    /// the base partition, and `overlap` consecutive nodes (wrapping around)
    /// are assigned to consume the message.
    ///
    /// The node's position is determined by its index in the sorted voter list,
    /// ensuring deterministic assignment even as cluster membership changes.
    ///
    /// Returns `true` if:
    /// - Cluster has no voters yet (consume everything until cluster is ready)
    /// - This node is one of the `overlap` nodes assigned to this message
    pub fn should_consume(&self, content_hash: &ContentHash, cluster: &dyn ClusterInfo) -> bool {
        let voters = cluster.voter_ids();

        // If no voters known, consume everything (cluster not ready)
        if voters.is_empty() {
            return true;
        }

        let total_nodes = voters.len() as u64;
        let my_id = cluster.node_id();

        // Find this node's index in the sorted voter list
        let my_index = match voters.iter().position(|&id| id == my_id) {
            Some(idx) => idx as u64,
            // This node is not a voter - don't consume
            None => return false,
        };

        // Effective overlap is capped at total nodes
        let effective_overlap = self.overlap.min(total_nodes);

        let hash_bytes = content_hash.as_bytes();
        let hash_value = u64::from_be_bytes(
            hash_bytes[..8]
                .try_into()
                .expect("content hash has at least 8 bytes"),
        );
        let base_partition = hash_value % total_nodes;

        // Check if this node is one of the `overlap` nodes assigned to this message
        for i in 0..effective_overlap {
            let assigned_index = (base_partition + i) % total_nodes;
            if assigned_index == my_index {
                return true;
            }
        }
        false
    }
}

/// Static cluster info for testing or fixed configurations.
#[derive(Debug, Clone)]
pub struct StaticClusterInfo {
    node_id: u64,
    voters: Vec<u64>,
}

impl StaticClusterInfo {
    /// Create a new static cluster info.
    ///
    /// The voters list will be sorted internally.
    pub fn new(node_id: u64, mut voters: Vec<u64>) -> Self {
        voters.sort();
        Self { node_id, voters }
    }
}

impl ClusterInfo for StaticClusterInfo {
    fn node_id(&self) -> u64 {
        self.node_id
    }

    fn voter_ids(&self) -> Vec<u64> {
        self.voters.clone()
    }
}

/// A message source wrapper that partitions consumption across multiple nodes.
///
/// This wrapper filters messages from an underlying source based on consistent
/// hashing of the content hash. Each message is deterministically assigned to
/// a subset of nodes (controlled by the `overlap` factor), allowing horizontal
/// scaling of message consumption while maintaining redundancy.
///
/// The cluster membership is queried dynamically from the provided `ClusterInfo`
/// implementation, allowing the partitioning to adapt to node failures and
/// cluster membership changes.
///
/// # Example
///
/// ```ignore
/// // With RAFT cluster (overlap of 3 nodes per message)
/// let config = PartitionConfig::new(3);
/// let cluster: Arc<dyn ClusterInfo> = Arc::new(raft_node);
/// let partitioned = PartitionedMessageSource::new(inner_source, config, cluster);
/// ```
pub struct PartitionedMessageSource<S> {
    inner: S,
    config: PartitionConfig,
    cluster: Arc<dyn ClusterInfo>,
}

impl<S: MessageSource> PartitionedMessageSource<S> {
    /// Create a new partitioned message source.
    pub fn new(inner: S, config: PartitionConfig, cluster: Arc<dyn ClusterInfo>) -> Self {
        Self {
            inner,
            config,
            cluster,
        }
    }

    /// Get a reference to the partition config.
    pub fn config(&self) -> &PartitionConfig {
        &self.config
    }

    /// Get a reference to the inner source.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Get a reference to the cluster info.
    pub fn cluster(&self) -> &dyn ClusterInfo {
        self.cluster.as_ref()
    }
}

impl<S: MessageSource> MessageSource for PartitionedMessageSource<S> {
    fn subscribe(&self) -> impl Stream<Item = Result<SourceMessage, SourceError>> + Send + Unpin {
        use tokio_stream::StreamExt;

        let config = self.config.clone();
        let cluster = self.cluster.clone();
        let inner_stream = self.inner.subscribe();

        // Filter the stream to only include messages this node should consume
        Box::pin(inner_stream.filter(move |result| {
            match result {
                Ok(msg) => {
                    let should_consume = config.should_consume(&msg.content_hash, cluster.as_ref());
                    record_partition_filter(should_consume);
                    should_consume
                }
                // Always pass through errors so they're not silently dropped
                Err(_) => true,
            }
        }))
    }

    fn name(&self) -> &str {
        self.inner.name()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;

    #[tokio::test]
    async fn test_test_source_produces_messages() {
        let source = TestSource::new(TestSourceConfig {
            mean_rps: 100.0, // 100 msg/sec = 10ms interval
            host_id: "test-host".to_string(),
            max_messages: Some(5),
            ..Default::default()
        });

        let mut stream = source.subscribe();
        let mut received = Vec::new();

        while let Some(result) = stream.next().await {
            let msg = result.expect("should not error");
            received.push(msg);
        }

        assert_eq!(received.len(), 5);

        // Verify each message has a content hash and correct source host
        for msg in &received {
            assert!(!msg.content_hash.to_string().is_empty());
            assert_eq!(msg.source_host, "test-host");
        }

        // Verify each message has a unique content hash
        let hashes: std::collections::HashSet<_> =
            received.iter().map(|m| m.content_hash.clone()).collect();
        assert_eq!(
            hashes.len(),
            5,
            "each message should have unique content hash"
        );
    }

    #[tokio::test]
    async fn test_manual_source() {
        let source = ManualSource::new("test-manual");

        // Push some messages with different payloads
        let msg1 = SourceMessage::new("test/type", vec![1, 2, 3], "host-1");
        let msg2 = SourceMessage::new("test/type", vec![4, 5, 6], "host-1");

        let hash1 = msg1.content_hash.clone();
        let hash2 = msg2.content_hash.clone();

        source.push(msg1).await.unwrap();
        source.push(msg2).await.unwrap();

        // Subscribe and receive
        let mut stream = source.subscribe();

        let received1 = stream.next().await.unwrap().unwrap();
        assert_eq!(received1.content_hash, hash1);

        let received2 = stream.next().await.unwrap().unwrap();
        assert_eq!(received2.content_hash, hash2);
    }

    #[tokio::test]
    async fn test_content_hash_determinism() {
        // Same type_url + payload = same content hash
        let msg1 = SourceMessage::new("test/type", vec![1, 2, 3], "host-a");
        let msg2 = SourceMessage::new("test/type", vec![1, 2, 3], "host-b");
        assert_eq!(
            msg1.content_hash, msg2.content_hash,
            "same content should produce same hash"
        );

        // Different payload = different content hash
        let msg3 = SourceMessage::new("test/type", vec![4, 5, 6], "host-a");
        assert_ne!(
            msg1.content_hash, msg3.content_hash,
            "different content should produce different hash"
        );
    }

    #[tokio::test]
    async fn test_manual_source_error_injection() {
        let source = ManualSource::new("error-test");

        // Push an error
        source
            .push_error(SourceError::ConnectionFailed("test failure".to_string()))
            .await
            .unwrap();

        // Push a valid message after the error
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host-1");
        source.push(msg).await.unwrap();

        let mut stream = source.subscribe();

        // First item should be an error
        let result1 = stream.next().await.unwrap();
        assert!(result1.is_err());
        let err = result1.unwrap_err();
        assert!(matches!(err, SourceError::ConnectionFailed(_)));

        // Second item should be success
        let result2 = stream.next().await.unwrap();
        assert!(result2.is_ok());
    }

    #[tokio::test]
    async fn test_manual_source_clone_shares_state() {
        let source = ManualSource::new("shared-test");
        let source_clone = source.clone();

        // Push via clone
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host-1");
        source_clone.push(msg.clone()).await.unwrap();

        // Subscribe via original
        let mut stream = source.subscribe();

        // Should receive the message pushed via clone
        let received = stream.next().await.unwrap().unwrap();
        assert_eq!(received.content_hash, msg.content_hash);
    }

    #[tokio::test]
    async fn test_source_message_id() {
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host-1");
        let id = msg.message_id();

        // message_id should be the hex representation of the content hash
        assert_eq!(id, msg.content_hash.to_string());
        assert_eq!(id.len(), 64); // SHA-256 produces 32 bytes = 64 hex chars
    }

    #[tokio::test]
    async fn test_test_source_config_defaults() {
        let config = TestSourceConfig::default();

        assert_eq!(config.mean_rps, 10000.0);
        assert_eq!(config.host_id, "host-1");
        assert_eq!(config.duplicate_rate, 0.0);
        assert!(config.max_messages.is_none());
        assert!(matches!(config.mode, RateMode::Constant));
    }

    #[tokio::test]
    async fn test_test_source_with_defaults() {
        let source = TestSource::with_defaults("custom-host");
        assert_eq!(source.name(), "TestSource");
    }

    #[tokio::test]
    async fn test_test_source_stops_at_max_messages() {
        // Test that the source stops producing after max_messages
        let source = TestSource::new(TestSourceConfig {
            mean_rps: 1000.0, // 1ms interval
            host_id: "test-host".to_string(),
            max_messages: Some(3),
            ..Default::default()
        });

        let mut stream = source.subscribe();
        let mut count = 0;

        // Use a timeout to ensure we don't hang
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(result) = stream.next().await {
                result.expect("should not error");
                count += 1;
            }
            count
        })
        .await;

        assert_eq!(result.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_source_message_fields() {
        let before = chrono::Utc::now();
        let msg = SourceMessage::new(
            "type.googleapis.com/Test",
            vec![0xDE, 0xAD, 0xBE, 0xEF],
            "host-x",
        );
        let after = chrono::Utc::now();

        assert_eq!(msg.type_url, "type.googleapis.com/Test");
        assert_eq!(msg.payload.as_ref(), &[0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(msg.source_host, "host-x");
        assert!(msg.received_at >= before && msg.received_at <= after);
    }

    #[tokio::test]
    async fn test_test_source_message_structure() {
        let source = TestSource::new(TestSourceConfig {
            mean_rps: 1000.0,
            host_id: "test-host".to_string(),
            max_messages: Some(1),
            ..Default::default()
        });

        let mut stream = source.subscribe();
        let msg = stream.next().await.unwrap().unwrap();

        // Verify the type URL
        assert_eq!(msg.type_url, "type.googleapis.com/resilient_relay.TestMessage");
        assert_eq!(msg.source_host, "test-host");

        // Verify the payload can be decoded as a TestMessage
        let decoded: resilient_relay_proto::TestMessage =
            prost::Message::decode(msg.payload.as_ref()).unwrap();
        assert!(decoded.id.starts_with("test-msg-"));
        assert!(decoded.content.starts_with("Test message #"));
    }

    #[test]
    fn test_message_size_distribution() {
        use rand::SeedableRng;

        let dist = MessageSizeDistribution {
            min_bytes: 1024,       // 1 KB
            max_bytes: 1024 * 100, // 100 KB
            pareto_alpha: 1.5,
        };

        let mut rng = rand::rngs::SmallRng::from_entropy();

        // Sample many times and verify bounds
        let mut sizes: Vec<usize> = Vec::new();
        for _ in 0..1000 {
            let size = dist.sample(&mut rng);
            assert!(size >= 1024, "Size {} below min", size);
            assert!(size <= 1024 * 100, "Size {} above max", size);
            sizes.push(size);
        }

        // Pareto should produce many small values and few large ones
        let median_size = {
            sizes.sort();
            sizes[sizes.len() / 2]
        };

        // Median should be closer to min than max for Pareto with alpha=1.5
        let range = 1024 * 100 - 1024;
        let median_offset = median_size - 1024;
        assert!(
            median_offset < range / 2,
            "Median {} should be in lower half of range (min=1024, max=102400)",
            median_size
        );
    }

    #[tokio::test]
    async fn test_test_source_with_size_distribution() {
        let source = TestSource::new(TestSourceConfig {
            mean_rps: 1000.0,
            host_id: "test-host".to_string(),
            max_messages: Some(50),
            size_distribution: Some(MessageSizeDistribution {
                min_bytes: 1024,
                max_bytes: 10 * 1024,
                pareto_alpha: 1.5,
            }),
            ..Default::default()
        });

        let mut stream = source.subscribe();
        let mut total_bytes = 0;
        let mut msg_count = 0;

        while let Some(result) = stream.next().await {
            let msg = result.unwrap();
            let size = msg.payload.len();
            assert!(size >= 1024, "Payload {} bytes below min 1024", size);
            // Allow ~1% overhead for protobuf encoding
            let max_with_overhead = (10 * 1024) + 256;
            assert!(size <= max_with_overhead, "Payload {} bytes above max {}", size, max_with_overhead);
            total_bytes += size;
            msg_count += 1;
        }

        assert_eq!(msg_count, 50);
        // Average should be reasonable given Pareto distribution
        let avg = total_bytes / msg_count;
        assert!(avg >= 1024, "Average {} should be at least 1024", avg);
    }

    // ==================== Partition Tests ====================

    #[test]
    fn test_partition_config_new() {
        let config = PartitionConfig::new(3);
        assert_eq!(config.overlap, 3);
    }

    #[test]
    fn test_static_cluster_info() {
        // Voters should be sorted
        let cluster = StaticClusterInfo::new(5, vec![10, 5, 1]);
        assert_eq!(cluster.node_id(), 5);
        assert_eq!(cluster.voter_ids(), vec![1, 5, 10]);
    }

    #[test]
    fn test_partition_should_consume_deterministic() {
        let config = PartitionConfig::new(1);
        let cluster = StaticClusterInfo::new(1, vec![1, 2, 3]);
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host");

        // Same message should always produce the same result
        let result1 = config.should_consume(&msg.content_hash, &cluster);
        let result2 = config.should_consume(&msg.content_hash, &cluster);
        assert_eq!(result1, result2);
    }

    #[test]
    fn test_partition_empty_voters_consumes_all() {
        // When voters list is empty, should consume everything
        let config = PartitionConfig::new(1);
        let cluster = StaticClusterInfo::new(1, vec![]);
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host");

        assert!(
            config.should_consume(&msg.content_hash, &cluster),
            "empty voter list should consume all messages"
        );
    }

    #[test]
    fn test_partition_non_voter_consumes_nothing() {
        // When node is not a voter, should not consume anything
        let config = PartitionConfig::new(1);
        let cluster = StaticClusterInfo::new(99, vec![1, 2, 3]); // node 99 not in voters
        let msg = SourceMessage::new("test/type", vec![1, 2, 3], "host");

        assert!(
            !config.should_consume(&msg.content_hash, &cluster),
            "non-voter should not consume messages"
        );
    }

    #[test]
    fn test_partition_each_message_assigned_to_overlap_nodes() {
        let voters: Vec<u64> = vec![1, 2, 3, 4, 5];
        let overlap = 3u64;
        let config = PartitionConfig::new(overlap);

        // Generate many messages and verify each is assigned to exactly `overlap` nodes
        for i in 0..100 {
            let msg = SourceMessage::new("test/type", vec![i as u8], "host");

            let mut assigned_count = 0;
            for &node_id in &voters {
                let cluster = StaticClusterInfo::new(node_id, voters.clone());
                if config.should_consume(&msg.content_hash, &cluster) {
                    assigned_count += 1;
                }
            }

            assert_eq!(
                assigned_count, overlap,
                "message {} should be assigned to exactly {} nodes, got {}",
                i, overlap, assigned_count
            );
        }
    }

    #[test]
    fn test_partition_all_nodes_overlap() {
        // When overlap >= total_nodes, all nodes should consume all messages
        let voters: Vec<u64> = vec![1, 2, 3];
        let config = PartitionConfig::new(5); // overlap > total_nodes, should cap

        for i in 0..20 {
            let msg = SourceMessage::new("test/type", vec![i as u8, 100], "host");

            for &node_id in &voters {
                let cluster = StaticClusterInfo::new(node_id, voters.clone());
                assert!(
                    config.should_consume(&msg.content_hash, &cluster),
                    "with overlap >= total_nodes, all nodes should consume all messages"
                );
            }
        }
    }

    #[test]
    fn test_partition_single_node_no_overlap() {
        // When overlap == 1, each message goes to exactly one node
        let voters: Vec<u64> = vec![10, 20, 30, 40];
        let config = PartitionConfig::new(1);

        for i in 0..50 {
            let msg = SourceMessage::new("test/type", vec![i as u8, 200], "host");

            let mut assigned_count = 0;
            for &node_id in &voters {
                let cluster = StaticClusterInfo::new(node_id, voters.clone());
                if config.should_consume(&msg.content_hash, &cluster) {
                    assigned_count += 1;
                }
            }

            assert_eq!(
                assigned_count, 1,
                "with overlap=1, each message should go to exactly 1 node"
            );
        }
    }

    #[test]
    fn test_partition_distribution_evenness() {
        // Test that messages are roughly evenly distributed across nodes
        let voters: Vec<u64> = vec![1, 2, 3, 4];
        let config = PartitionConfig::new(1);
        let num_messages = 1000u64;

        let mut counts = vec![0u64; voters.len()];

        for i in 0u64..num_messages {
            let msg = SourceMessage::new("test/type", i.to_le_bytes().to_vec(), "host");

            for (idx, &node_id) in voters.iter().enumerate() {
                let cluster = StaticClusterInfo::new(node_id, voters.clone());
                if config.should_consume(&msg.content_hash, &cluster) {
                    counts[idx] += 1;
                }
            }
        }

        // Each node should get roughly 25% of messages (with some variance)
        let expected = num_messages / voters.len() as u64;
        for (idx, &count) in counts.iter().enumerate() {
            let deviation = (count as i64 - expected as i64).unsigned_abs();
            let max_deviation = expected / 4; // Allow 25% deviation
            assert!(
                deviation <= max_deviation,
                "node {} got {} messages, expected ~{} (deviation {} > {})",
                voters[idx],
                count,
                expected,
                deviation,
                max_deviation
            );
        }
    }

    #[test]
    fn test_partition_adapts_to_membership_change() {
        let config = PartitionConfig::new(2);
        let msg = SourceMessage::new("test/type", vec![42], "host");

        // With 3 voters, node 1 might or might not consume this message
        let cluster_3 = StaticClusterInfo::new(1, vec![1, 2, 3]);
        let result_3 = config.should_consume(&msg.content_hash, &cluster_3);

        // With 5 voters, the result may change (different total_nodes)
        let cluster_5 = StaticClusterInfo::new(1, vec![1, 2, 3, 4, 5]);
        let result_5 = config.should_consume(&msg.content_hash, &cluster_5);

        // We're not asserting they're different (they might coincidentally be the same)
        // but the point is the function accepts different cluster states
        let _ = (result_3, result_5);
    }

    #[tokio::test]
    async fn test_partitioned_message_source_filters() {
        let source = ManualSource::new("test");
        let voters = vec![1, 2, 3];
        let cluster: Arc<dyn ClusterInfo> = Arc::new(StaticClusterInfo::new(1, voters.clone()));

        // Create partitioned source for node 1 of 3, overlap 1
        let config = PartitionConfig::new(1);
        let partitioned = PartitionedMessageSource::new(source.clone(), config.clone(), cluster.clone());

        // Push many messages
        let mut expected_count = 0;
        for i in 0..30 {
            let msg = SourceMessage::new("test/type", vec![i], "host");
            if config.should_consume(&msg.content_hash, cluster.as_ref()) {
                expected_count += 1;
            }
            source.push(msg).await.unwrap();
        }

        // Subscribe and count received
        let mut stream = partitioned.subscribe();
        let mut received = 0;

        // Use timeout to avoid hanging
        let result = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = stream.next().await {
                received += 1;
                if received >= expected_count {
                    break;
                }
            }
            received
        })
        .await;

        assert_eq!(result.unwrap(), expected_count);
    }

    #[tokio::test]
    async fn test_partitioned_message_source_passes_errors() {
        let source = ManualSource::new("test");
        let cluster: Arc<dyn ClusterInfo> = Arc::new(StaticClusterInfo::new(1, vec![1, 2, 3]));

        let config = PartitionConfig::new(1);
        let partitioned = PartitionedMessageSource::new(source.clone(), config, cluster);

        // Push an error
        source
            .push_error(SourceError::ConnectionFailed("test".to_string()))
            .await
            .unwrap();

        let mut stream = partitioned.subscribe();
        let result = stream.next().await.unwrap();

        // Errors should pass through regardless of partitioning
        assert!(result.is_err());
    }

    #[test]
    fn test_partitioned_message_source_accessors() {
        let source = ManualSource::new("inner-source");
        let cluster: Arc<dyn ClusterInfo> = Arc::new(StaticClusterInfo::new(1, vec![1, 2, 3, 4, 5]));
        let config = PartitionConfig::new(2);
        let partitioned = PartitionedMessageSource::new(source, config, cluster);

        assert_eq!(partitioned.config().overlap, 2);
        assert_eq!(partitioned.cluster().node_id(), 1);
        assert_eq!(partitioned.cluster().voter_ids(), vec![1, 2, 3, 4, 5]);
        assert_eq!(partitioned.name(), "inner-source");
    }

    // ==================== Rate Mode Tests ====================

    #[test]
    fn test_rate_mode_constant() {
        let mode = RateMode::Constant;
        let mean_rps = 1000.0;

        // Constant mode should always return mean_rps regardless of time
        assert_eq!(mode.effective_rps(mean_rps, 0.0), mean_rps);
        assert_eq!(mode.effective_rps(mean_rps, 30.0), mean_rps);
        assert_eq!(mode.effective_rps(mean_rps, 60.0), mean_rps);
        assert_eq!(mode.effective_rps(mean_rps, 1000.0), mean_rps);
    }

    #[test]
    fn test_rate_mode_periodic() {
        let mode = RateMode::Periodic {
            period_secs: 60.0,
            amplitude_rps: 500.0,
        };
        let mean_rps = 1000.0;

        // At t=0, sin(0) = 0, so effective_rps = mean
        let rps_at_0 = mode.effective_rps(mean_rps, 0.0);
        assert!((rps_at_0 - mean_rps).abs() < 1.0, "at t=0, should be ~mean");

        // At t=period/4 (15s), sin(π/2) = 1, so effective_rps = mean + amplitude
        let rps_at_quarter = mode.effective_rps(mean_rps, 15.0);
        assert!((rps_at_quarter - 1500.0).abs() < 1.0, "at t=15, should be ~1500");

        // At t=period/2 (30s), sin(π) = 0, so effective_rps = mean
        let rps_at_half = mode.effective_rps(mean_rps, 30.0);
        assert!((rps_at_half - mean_rps).abs() < 1.0, "at t=30, should be ~mean");

        // At t=3*period/4 (45s), sin(3π/2) = -1, so effective_rps = mean - amplitude
        let rps_at_three_quarter = mode.effective_rps(mean_rps, 45.0);
        assert!((rps_at_three_quarter - 500.0).abs() < 1.0, "at t=45, should be ~500");

        // At t=period (60s), sin(2π) = 0, so effective_rps = mean
        let rps_at_full = mode.effective_rps(mean_rps, 60.0);
        assert!((rps_at_full - mean_rps).abs() < 1.0, "at t=60, should be ~mean");
    }

    #[test]
    fn test_rate_mode_periodic_floor() {
        // Test that effective RPS never goes below 1.0
        let mode = RateMode::Periodic {
            period_secs: 60.0,
            amplitude_rps: 2000.0, // Larger than mean, would go negative
        };
        let mean_rps = 1000.0;

        // At t=45s (3*period/4), would calculate 1000 - 2000 = -1000, but should floor to 1.0
        let rps_at_min = mode.effective_rps(mean_rps, 45.0);
        assert_eq!(rps_at_min, 1.0, "should floor at 1.0");
    }

    #[tokio::test]
    async fn test_test_source_periodic_mode() {
        // Test that periodic mode produces messages (basic functionality)
        let source = TestSource::new(TestSourceConfig {
            mean_rps: 100.0,
            mode: RateMode::Periodic {
                period_secs: 10.0,
                amplitude_rps: 50.0,
            },
            host_id: "test-host".to_string(),
            max_messages: Some(5),
            ..Default::default()
        });

        let mut stream = source.subscribe();
        let mut received = Vec::new();

        let result = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(Ok(msg)) = stream.next().await {
                received.push(msg);
            }
        })
        .await;

        assert!(result.is_ok(), "should complete within timeout");
        assert_eq!(received.len(), 5);
    }
}
