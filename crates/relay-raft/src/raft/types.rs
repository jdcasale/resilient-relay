//! RAFT type configuration for the relay queue.
//!
//! Defines the Command and Response types for the RAFT state machine,
//! as well as the TypeConfig required by OpenRAFT.
//!
//! # Versioning
//!
//! This module supports zero-downtime upgrades through:
//! - Forward-compatible Command enum with `Unknown` variant
//! - Versioned snapshot format for state machine serialization
//!
//! When adding new commands:
//! 1. Add the new variant to Command enum (never remove existing ones)
//! 2. Handle the new variant in the state machine
//! 3. The Unknown variant catches commands from newer versions

use openraft::Config;
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::sync::Arc;

/// Current snapshot format version.
///
/// Increment this when making breaking changes to QueueState serialization.
/// The storage layer will use this to handle migrations.
pub const SNAPSHOT_VERSION: u32 = 1;

/// Node identifier type.
pub type NodeId = u64;

/// Node information including RPC address.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// The gRPC address for RAFT RPCs (e.g., "http://host:9000").
    pub rpc_addr: String,
}

impl std::fmt::Display for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Node({})", self.rpc_addr)
    }
}

/// A serializable version of RelayMessage for RAFT log storage.
///
/// This avoids the issue of prost_types::Any and Timestamp not implementing serde.
/// The payload is compressed using zstd to reduce memory usage in the RAFT log and queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerializableRelayMessage {
    /// Type URL of the message.
    pub type_url: String,

    /// Serialized payload bytes (the value from prost_types::Any).
    /// May be zstd-compressed if `compressed` is true.
    pub payload: Vec<u8>,

    /// Received timestamp (seconds since epoch).
    pub received_at_secs: i64,

    /// Received timestamp nanoseconds.
    pub received_at_nanos: i32,

    /// Source environment.
    pub source_environment: String,

    /// Content hash for deduplication.
    /// Computed on the UNCOMPRESSED payload, so dedup works without decompression.
    pub content_hash: Vec<u8>,

    /// Source host.
    pub source_host: String,

    /// Whether the payload is zstd-compressed.
    /// Default false for backwards compatibility with existing data.
    #[serde(default)]
    pub compressed: bool,
}

/// Compression level for zstd (1-22, higher = better compression but slower).
/// Level 3 is a good balance of speed and compression ratio.
const ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// Minimum payload size to compress. Small payloads may not benefit from compression.
const MIN_COMPRESS_SIZE: usize = 256;

impl From<resilient_relay_proto::RelayMessage> for SerializableRelayMessage {
    fn from(msg: resilient_relay_proto::RelayMessage) -> Self {
        let (received_at_secs, received_at_nanos) = msg
            .received_at
            .map(|t| (t.seconds, t.nanos))
            .unwrap_or((0, 0));

        let raw_payload = msg.payload.map(|a| a.value).unwrap_or_default();

        // Compress payload if it's large enough to benefit
        let (payload, compressed) = if raw_payload.len() >= MIN_COMPRESS_SIZE {
            match zstd::encode_all(raw_payload.as_slice(), ZSTD_COMPRESSION_LEVEL) {
                Ok(compressed_payload) => {
                    // Only use compressed if it's actually smaller
                    if compressed_payload.len() < raw_payload.len() {
                        (compressed_payload, true)
                    } else {
                        (raw_payload, false)
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to compress payload: {}, storing uncompressed", e);
                    (raw_payload, false)
                }
            }
        } else {
            (raw_payload, false)
        };

        Self {
            type_url: msg.type_url,
            payload,
            received_at_secs,
            received_at_nanos,
            source_environment: msg.source_environment,
            content_hash: msg.content_hash,
            source_host: msg.source_host,
            compressed,
        }
    }
}

impl From<SerializableRelayMessage> for resilient_relay_proto::RelayMessage {
    fn from(msg: SerializableRelayMessage) -> Self {
        // Decompress payload if it was compressed
        let payload_value = if msg.compressed {
            match zstd::decode_all(msg.payload.as_slice()) {
                Ok(decompressed) => decompressed,
                Err(e) => {
                    tracing::error!("Failed to decompress payload: {}, returning compressed data", e);
                    msg.payload
                }
            }
        } else {
            msg.payload
        };

        Self {
            type_url: msg.type_url.clone(),
            payload: Some(prost_types::Any {
                type_url: msg.type_url,
                value: payload_value,
            }),
            received_at: Some(prost_types::Timestamp {
                seconds: msg.received_at_secs,
                nanos: msg.received_at_nanos,
            }),
            source_environment: msg.source_environment,
            content_hash: msg.content_hash,
            source_host: msg.source_host,
        }
    }
}

/// Commands that can be applied to the RAFT state machine.
///
/// All commands are idempotent - applying the same command multiple times
/// has the same effect as applying it once.
///
/// # Versioning
///
/// New commands can be added as new variants. The `Unknown` variant provides
/// forward compatibility - if a newer node sends a command that an older node
/// doesn't understand, it will be deserialized as `Unknown` and treated as a no-op.
///
/// **Important**: Never remove or change the serialization of existing variants.
/// Only add new variants at the end.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    /// Enqueue a message for relay.
    ///
    /// Idempotency: Duplicate messages (same content hash) are rejected.
    Enqueue {
        /// The message to enqueue (serializable form).
        message: SerializableRelayMessage,
    },

    /// Acknowledge a message as successfully relayed.
    ///
    /// Idempotency: Acking a non-existent message is a no-op.
    Ack {
        /// The sequence ID of the message to acknowledge.
        sequence_id: u64,
    },

    /// Mark a message as failed with an error.
    ///
    /// Idempotency: Nacking a non-existent message is a no-op.
    Nack {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The error message.
        error: String,
    },

    /// Update the current timestamp for dedup expiration.
    ///
    /// Idempotency: Setting the same or earlier time is a no-op.
    UpdateTime {
        /// Current time in seconds since epoch.
        time_secs: u64,
    },

    /// Update the last seen timestamp (leader only).
    ///
    /// This is the timestamp of the newest message the leader has processed.
    /// Followers use this to determine if they're ahead of the leader.
    ///
    /// Idempotency: Setting the same or earlier timestamp is a no-op.
    UpdateLastSeen {
        /// Timestamp in milliseconds since epoch.
        timestamp_ms: u64,
    },

    /// Retry a dead-lettered message.
    ///
    /// Idempotency: Retrying a non-existent dead letter is a no-op.
    RetryDeadLetter {
        /// Index in the dead-letter queue.
        index: usize,
    },

    /// Force a message to be dead-lettered immediately, bypassing retry logic.
    ///
    /// Used for ambiguous failures (timeouts, connection errors) where we can't
    /// determine if the sink actually processed the message. These messages go
    /// to the dead-letter queue for handling via a separate low-volume path
    /// that can afford consumer-side deduplication.
    ///
    /// Idempotency: Force dead-lettering a non-existent message is a no-op.
    ForceDeadLetter {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The reason for force dead-lettering (e.g., "ambiguous_timeout").
        reason: String,
    },

    /// Report a node's capabilities for upgrade coordination.
    ///
    /// Nodes send this on startup and periodically to inform the cluster
    /// of their supported versions. This enables automatic snapshot version
    /// negotiation during rolling upgrades.
    ///
    /// Idempotency: Reporting the same capabilities is a no-op.
    ReportCapabilities {
        /// The node reporting its capabilities.
        node_id: NodeId,
        /// Maximum snapshot version this node can read.
        max_snapshot_version: u32,
    },

    /// Enqueue multiple messages in a single RAFT command.
    ///
    /// This is a throughput optimization - instead of one RAFT round-trip per
    /// message, we batch multiple messages into a single log entry.
    ///
    /// Idempotency: Each message in the batch is deduplicated individually.
    EnqueueBatch {
        /// The messages to enqueue.
        messages: Vec<SerializableRelayMessage>,
    },

    /// Acknowledge multiple messages in a single RAFT command.
    ///
    /// This is a throughput optimization - batch acks reduce RAFT round-trips.
    ///
    /// Idempotency: Acking non-existent messages is a no-op.
    AckBatch {
        /// The sequence IDs of messages to acknowledge.
        sequence_ids: Vec<u64>,
    },

    /// Clear the deduplication cache.
    ///
    /// Used to reset dedup state after rolling restarts when the source
    /// resets its sequence numbers but the dedup cache still has old hashes.
    ///
    /// Idempotency: Clearing an empty cache is a no-op.
    ClearDedupCache,

    // --- In-flight message handling for exactly-once delivery ---

    /// Mark a message as in-flight (leader is delivering to sink).
    ///
    /// Must be called before sending to sink. If the leader gets partitioned
    /// after this, the new leader will see it and mark it InDoubt.
    ///
    /// Idempotency: Marking an already in-flight message is rejected.
    MarkInFlight {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The leader claiming the message.
        leader_id: NodeId,
        /// The RAFT term.
        leader_term: u64,
    },

    /// Mark a message as in-doubt (previous leader was delivering but partitioned).
    ///
    /// Called by new leader when it sees InFlight messages from old leader.
    /// The message stays InDoubt until old leader reports outcome or timeout.
    ///
    /// Idempotency: Marking an already in-doubt message is rejected.
    MarkInDoubt {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The leader that was delivering.
        previous_leader: NodeId,
        /// The term when it was being delivered.
        previous_term: u64,
    },

    /// Forward an ack from a previous leader that rejoined after partition.
    ///
    /// The old leader successfully delivered to sink but couldn't commit ack.
    /// Now it has rejoined and is forwarding the result.
    ///
    /// Idempotency: Forwarding for wrong leader/term is rejected.
    ForwardedAck {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The leader that delivered the message.
        original_leader: NodeId,
        /// The term when it was delivered.
        original_term: u64,
    },

    /// Forward a nack from a previous leader that rejoined after partition.
    ///
    /// The old leader failed to deliver but couldn't commit nack.
    /// Now it has rejoined and is forwarding the result.
    ///
    /// Idempotency: Forwarding for wrong leader/term is rejected.
    ForwardedNack {
        /// The sequence ID of the message.
        sequence_id: u64,
        /// The leader that attempted delivery.
        original_leader: NodeId,
        /// The term when delivery was attempted.
        original_term: u64,
        /// The error from the failed delivery.
        error: String,
    },

    /// Timeout an in-doubt message.
    ///
    /// The old leader didn't rejoin in time to report outcome.
    /// Dead-letter the message as ambiguous.
    ///
    /// Idempotency: Timing out a non-in-doubt message is rejected.
    AmbiguousTimeout {
        /// The sequence ID of the message.
        sequence_id: u64,
    },

    /// Unknown command from a newer version.
    ///
    /// This provides forward compatibility - older nodes can receive commands
    /// from newer nodes without failing deserialization. Unknown commands are
    /// treated as no-ops.
    #[serde(other)]
    Unknown,
}

/// Response from applying a command to the state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    /// Command succeeded.
    Ok,

    /// Enqueue succeeded, returns the sequence ID.
    Enqueued { sequence_id: u64 },

    /// Command failed due to duplicate message.
    Duplicate,

    /// Queue is full.
    QueueFull,

    /// Message not found (for ack/nack).
    NotFound,

    /// Message was dead-lettered (for nack).
    DeadLettered,

    /// General error.
    Error(String),

    /// Batch enqueue result - contains individual results for each message.
    BatchResult {
        /// Results for each message in the batch, in order.
        /// Each result is either Ok(sequence_id) for success or Err(reason) for failure.
        results: Vec<BatchItemResult>,
    },

    /// Batch ack result - contains the count of successfully acked messages.
    AckBatchResult {
        /// Number of messages successfully acked.
        acked: usize,
    },

    /// Message state transition was invalid.
    InvalidStateTransition,

    /// Forwarded ack/nack was stale (wrong leader/term).
    StaleForward,
}

/// Result for a single item in a batch enqueue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BatchItemResult {
    /// Message was successfully enqueued.
    Enqueued { sequence_id: u64 },
    /// Message was a duplicate.
    Duplicate,
    /// Queue is full.
    QueueFull,
    /// Other error.
    Error(String),
}

impl Response {
    /// Check if this is a successful response.
    pub fn is_ok(&self) -> bool {
        matches!(
            self,
            Response::Ok
                | Response::Enqueued { .. }
                | Response::BatchResult { .. }
                | Response::AckBatchResult { .. }
        )
    }

    /// Check if this is a duplicate response.
    pub fn is_duplicate(&self) -> bool {
        matches!(self, Response::Duplicate)
    }
}

/// OpenRAFT type configuration for the relay queue.
#[derive(
    Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize,
)]
pub struct TypeConfig;

impl std::fmt::Display for TypeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TypeConfig")
    }
}

impl openraft::RaftTypeConfig for TypeConfig {
    type D = Command;
    type R = Response;
    type Node = Node;
    type NodeId = NodeId;
    type Entry = openraft::Entry<TypeConfig>;
    type SnapshotData = Cursor<Vec<u8>>;
    type AsyncRuntime = openraft::TokioRuntime;
    type Responder = openraft::impls::OneshotResponder<TypeConfig>;
}

/// Convenient type aliases.
pub type Entry = openraft::Entry<TypeConfig>;
pub type EntryPayload = openraft::EntryPayload<TypeConfig>;
pub type LogId = openraft::LogId<NodeId>;
pub type Vote = openraft::Vote<NodeId>;
pub type StoredMembership = openraft::StoredMembership<NodeId, Node>;
pub type Membership = openraft::Membership<NodeId, Node>;
pub type SnapshotMeta = openraft::SnapshotMeta<NodeId, Node>;
pub type Snapshot = openraft::Snapshot<TypeConfig>;

pub type Raft = openraft::Raft<TypeConfig>;
pub type RaftError<E> = openraft::error::RaftError<TypeConfig, E>;
pub type RaftMetrics = openraft::RaftMetrics<NodeId, Node>;

/// Versioned snapshot wrapper for forward-compatible state serialization.
///
/// This wrapper allows the storage layer to handle migrations between
/// different versions of the QueueState format.
///
/// # Format
///
/// The snapshot is serialized as:
/// 1. Version number (u32)
/// 2. Version-specific payload (the actual QueueState data)
///
/// # Migration
///
/// When reading a snapshot:
/// - If version matches current, deserialize directly
/// - If version is older, deserialize and migrate to current format
/// - If version is newer, fail (requires upgrade)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionedSnapshot {
    /// Snapshot format version.
    pub version: u32,
    /// Serialized state data (format depends on version).
    pub data: Vec<u8>,
}

impl VersionedSnapshot {
    /// Create a new versioned snapshot with the current version.
    pub fn new(data: Vec<u8>) -> Self {
        Self {
            version: SNAPSHOT_VERSION,
            data,
        }
    }

    /// Check if this snapshot can be read by the current version.
    pub fn is_compatible(&self) -> bool {
        self.version <= SNAPSHOT_VERSION
    }

    /// Check if this snapshot needs migration.
    pub fn needs_migration(&self) -> bool {
        self.version < SNAPSHOT_VERSION
    }
}

/// Error type for snapshot operations.
#[derive(Debug, Clone)]
pub enum SnapshotError {
    /// Snapshot version is newer than supported.
    UnsupportedVersion { found: u32, max_supported: u32 },
    /// Failed to deserialize snapshot data.
    DeserializationFailed(String),
    /// Failed to serialize snapshot data.
    SerializationFailed(String),
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SnapshotError::UnsupportedVersion {
                found,
                max_supported,
            } => {
                write!(
                    f,
                    "Snapshot version {} is not supported (max supported: {}). \
                     Please upgrade to a newer version.",
                    found, max_supported
                )
            }
            SnapshotError::DeserializationFailed(msg) => {
                write!(f, "Failed to deserialize snapshot: {}", msg)
            }
            SnapshotError::SerializationFailed(msg) => {
                write!(f, "Failed to serialize snapshot: {}", msg)
            }
        }
    }
}

impl std::error::Error for SnapshotError {}

// RPC message types
pub type VoteRequest = openraft::raft::VoteRequest<NodeId>;
pub type VoteResponse = openraft::raft::VoteResponse<NodeId>;
pub type AppendEntriesRequest = openraft::raft::AppendEntriesRequest<TypeConfig>;
pub type AppendEntriesResponse = openraft::raft::AppendEntriesResponse<NodeId>;
pub type InstallSnapshotRequest = openraft::raft::InstallSnapshotRequest<TypeConfig>;
pub type InstallSnapshotResponse = openraft::raft::InstallSnapshotResponse<NodeId>;

/// Create a default LogId with leader 0
pub fn default_log_id() -> LogId {
    LogId::new(openraft::CommittedLeaderId::new(0, 0), 0)
}

/// Create the default RAFT configuration for the relay service.
///
/// Tuned for variable message sizes (up to 3MB) with network latency tolerance.
/// - heartbeat_interval: 1000ms to accommodate large message transfer times
/// - election_timeout: 3-6s to allow for retries during network issues
/// - max_payload_entries: 10 to limit batch sizes (~30MB max)
pub fn default_config() -> Arc<Config> {
    Arc::new(Config {
        cluster_name: "resilient-relay".to_string(),
        heartbeat_interval: 1000,
        election_timeout_min: 3000,
        election_timeout_max: 6000,
        max_payload_entries: 10,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(2000),
        enable_tick: true,
        enable_heartbeat: true,
        enable_elect: true,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_command_serialization() {
        let cmd = Command::Enqueue {
            message: SerializableRelayMessage {
                type_url: "test/type".to_string(),
                payload: vec![1, 2, 3],
                received_at_secs: 0,
                received_at_nanos: 0,
                source_environment: "test".to_string(),
                content_hash: vec![1, 2, 3],
                source_host: "host-1".to_string(),
                compressed: false,
            },
        };

        let serialized = bincode::serialize(&cmd).unwrap();
        let deserialized: Command = bincode::deserialize(&serialized).unwrap();

        match deserialized {
            Command::Enqueue { message } => {
                assert_eq!(message.type_url, "test/type");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn test_response_is_ok() {
        // Success cases
        assert!(Response::Ok.is_ok());
        assert!(Response::Enqueued { sequence_id: 1 }.is_ok());

        // Failure/other cases
        assert!(!Response::Duplicate.is_ok());
        assert!(!Response::QueueFull.is_ok());
        assert!(!Response::NotFound.is_ok());
        assert!(!Response::DeadLettered.is_ok());
        assert!(!Response::Error("fail".to_string()).is_ok());
    }

    #[test]
    fn test_response_is_duplicate() {
        assert!(Response::Duplicate.is_duplicate());

        // All other variants are not duplicates
        assert!(!Response::Ok.is_duplicate());
        assert!(!Response::Enqueued { sequence_id: 1 }.is_duplicate());
        assert!(!Response::QueueFull.is_duplicate());
        assert!(!Response::NotFound.is_duplicate());
        assert!(!Response::DeadLettered.is_duplicate());
        assert!(!Response::Error("fail".to_string()).is_duplicate());
    }

    #[test]
    fn test_response_serialization() {
        let responses = vec![
            Response::Ok,
            Response::Enqueued { sequence_id: 42 },
            Response::Duplicate,
            Response::QueueFull,
            Response::NotFound,
            Response::DeadLettered,
            Response::Error("test error".to_string()),
        ];

        for resp in responses {
            let serialized = bincode::serialize(&resp).unwrap();
            let deserialized: Response = bincode::deserialize(&serialized).unwrap();
            assert_eq!(resp, deserialized);
        }
    }

    #[test]
    fn test_response_debug() {
        // Verify Debug is implemented
        let resp = Response::Enqueued { sequence_id: 123 };
        let debug_str = format!("{:?}", resp);
        assert!(debug_str.contains("Enqueued"));
        assert!(debug_str.contains("123"));
    }

    #[test]
    fn test_relay_message_roundtrip_small_payload() {
        // Small payloads (< MIN_COMPRESS_SIZE) should not be compressed
        let proto_msg = resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: Some(prost_types::Any {
                type_url: "test/type".to_string(),
                value: vec![1, 2, 3],
            }),
            received_at: Some(prost_types::Timestamp {
                seconds: 12345,
                nanos: 678,
            }),
            source_environment: "test".to_string(),
            content_hash: vec![4, 5, 6],
            source_host: "host-1".to_string(),
        };

        let serializable: SerializableRelayMessage = proto_msg.clone().into();
        assert!(!serializable.compressed, "Small payload should not be compressed");
        let restored: resilient_relay_proto::RelayMessage = serializable.into();

        assert_eq!(restored.type_url, proto_msg.type_url);
        assert_eq!(restored.payload, proto_msg.payload);
        assert_eq!(restored.received_at, proto_msg.received_at);
    }

    #[test]
    fn test_relay_message_roundtrip_large_payload_compressed() {
        // Large payloads (>= MIN_COMPRESS_SIZE) with compressible content should be compressed
        // Create a large payload with repetitive content (highly compressible)
        let large_payload: Vec<u8> = (0..1000).map(|i| (i % 256) as u8).collect();

        let proto_msg = resilient_relay_proto::RelayMessage {
            type_url: "test/large".to_string(),
            payload: Some(prost_types::Any {
                type_url: "test/large".to_string(),
                value: large_payload.clone(),
            }),
            received_at: Some(prost_types::Timestamp {
                seconds: 12345,
                nanos: 678,
            }),
            source_environment: "test".to_string(),
            content_hash: vec![7, 8, 9],
            source_host: "host-2".to_string(),
        };

        let serializable: SerializableRelayMessage = proto_msg.clone().into();

        // Repetitive pattern should compress well
        assert!(serializable.compressed, "Large compressible payload should be compressed");
        assert!(
            serializable.payload.len() < large_payload.len(),
            "Compressed payload should be smaller: {} vs {}",
            serializable.payload.len(),
            large_payload.len()
        );

        // Roundtrip should restore original data
        let restored: resilient_relay_proto::RelayMessage = serializable.into();
        assert_eq!(restored.type_url, proto_msg.type_url);
        assert_eq!(restored.payload, proto_msg.payload);
        assert_eq!(restored.received_at, proto_msg.received_at);
    }

    #[test]
    fn test_versioned_snapshot_new() {
        let data = vec![1, 2, 3, 4];
        let snapshot = VersionedSnapshot::new(data.clone());

        assert_eq!(snapshot.version, SNAPSHOT_VERSION);
        assert_eq!(snapshot.data, data);
    }

    #[test]
    fn test_versioned_snapshot_compatibility() {
        // Current version is compatible
        let current = VersionedSnapshot {
            version: SNAPSHOT_VERSION,
            data: vec![],
        };
        assert!(current.is_compatible());
        assert!(!current.needs_migration());

        // Older version is compatible but needs migration
        let older = VersionedSnapshot {
            version: SNAPSHOT_VERSION - 1,
            data: vec![],
        };
        assert!(older.is_compatible());
        assert!(older.needs_migration());

        // Newer version is not compatible
        let newer = VersionedSnapshot {
            version: SNAPSHOT_VERSION + 1,
            data: vec![],
        };
        assert!(!newer.is_compatible());
    }

    #[test]
    fn test_versioned_snapshot_serialization() {
        let snapshot = VersionedSnapshot::new(vec![1, 2, 3]);
        let serialized = bincode::serialize(&snapshot).unwrap();
        let deserialized: VersionedSnapshot = bincode::deserialize(&serialized).unwrap();

        assert_eq!(snapshot.version, deserialized.version);
        assert_eq!(snapshot.data, deserialized.data);
    }

    #[test]
    fn test_snapshot_error_display() {
        let err1 = SnapshotError::UnsupportedVersion {
            found: 5,
            max_supported: 2,
        };
        let msg = err1.to_string();
        assert!(msg.contains("5"));
        assert!(msg.contains("2"));
        assert!(msg.contains("not supported"));

        let err2 = SnapshotError::DeserializationFailed("bad data".to_string());
        assert!(err2.to_string().contains("bad data"));

        let err3 = SnapshotError::SerializationFailed("encode error".to_string());
        assert!(err3.to_string().contains("encode error"));
    }

    #[test]
    fn test_command_unknown_forward_compatibility() {
        // Simulate receiving an unknown command from a newer version
        // by serializing a valid command, then deserializing as Unknown
        // Note: In practice, serde(other) catches truly unknown variants

        // Command::Unknown should serialize/deserialize correctly
        let cmd = Command::Unknown;
        let serialized = bincode::serialize(&cmd).unwrap();
        let deserialized: Command = bincode::deserialize(&serialized).unwrap();
        assert!(matches!(deserialized, Command::Unknown));
    }
}
