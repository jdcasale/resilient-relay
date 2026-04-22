//! Local message buffer for fault-tolerant ingestion.
//!
//! Each node maintains a local buffer of recently received messages. This buffer
//! is NOT replicated via RAFT - it's purely local state. The buffer provides
//! durability during leader failover:
//!
//! 1. All nodes receive messages and buffer them locally
//! 2. Only the leader drains its buffer and commits to RAFT
//! 3. On leader failover, the new leader's buffer still has the messages
//! 4. Deduplication at RAFT level handles messages buffered on multiple nodes
//!
//! ## Buffer Implementations
//!
//! Two implementations are available:
//! - `InMemoryBuffer`: Fast fixed-size ring buffer. Good for low-latency scenarios.
//! - `DiskBuffer`: RocksDB-backed, bounded by message count. Good for low-memory deployments.
//!
//! Both use ring buffer semantics: when full, oldest messages are dropped.

use resilient_relay_types::hash::ContentHash;
use resilient_relay_source::SourceMessage;
use parking_lot::Mutex;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Configuration for the local message buffer.
#[derive(Debug, Clone)]
pub struct LocalBufferConfig {
    /// Maximum number of messages to buffer.
    /// Oldest messages are dropped when this limit is exceeded.
    pub max_messages: usize,

    /// Path for disk-based buffer storage (only used for DiskBuffer).
    pub data_path: Option<std::path::PathBuf>,
}

impl Default for LocalBufferConfig {
    fn default() -> Self {
        Self {
            max_messages: 10_000,
            data_path: None,
        }
    }
}

/// Statistics tracked by all buffer implementations.
#[derive(Debug, Default)]
pub struct BufferStats {
    /// Count of messages dropped due to buffer overflow.
    pub dropped_overflow: AtomicU64,
    /// Count of messages successfully drained from the buffer.
    pub drained_total: AtomicU64,
}

/// Information about the oldest message in the buffer.
///
/// Used for leadership eligibility checks - we need to verify that the oldest
/// buffered message has been committed to the RAFT state machine before
/// allowing this node to become leader.
#[derive(Debug, Clone)]
pub struct OldestMessageInfo {
    /// Timestamp when the message was received (ms since epoch).
    pub received_at_ms: u64,
    /// Content hash of the message (for checking against dedup cache).
    pub content_hash: ContentHash,
}

/// Information about a peeked batch of messages.
///
/// Used for follower drain logic - followers peek a batch and compare
/// the newest timestamp with the leader's last_seen_timestamp to determine
/// if the leader has caught up.
#[derive(Debug)]
pub struct PeekedBatch {
    /// The messages in the batch.
    pub messages: Vec<SourceMessage>,
    /// Timestamp of the newest message in the batch (ms since epoch).
    /// None if the batch is empty.
    pub newest_timestamp_ms: Option<u64>,
}

impl BufferStats {
    pub fn record_overflow(&self) {
        self.dropped_overflow.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_drained(&self, count: u64) {
        self.drained_total.fetch_add(count, Ordering::Relaxed);
    }
}

// ============================================================================
// In-Memory Ring Buffer Implementation
// ============================================================================

/// A simple fixed-size ring buffer for messages.
///
/// This is a true ring buffer with:
/// - Fixed capacity set at creation
/// - Automatic drop of oldest when full (ring buffer semantics)
/// - FIFO ordering
/// - No dynamic allocation after init
/// - No expiration tracking (rely on backpressure)
pub struct RingBuffer {
    /// The buffer storage. Fixed size, uses indices to track head/tail.
    buffer: Vec<Option<SourceMessage>>,
    /// Index of the next slot to write to.
    write_idx: usize,
    /// Index of the next slot to read from.
    read_idx: usize,
    /// Current number of messages in the buffer.
    count: usize,
    /// Maximum capacity.
    capacity: usize,
    /// Statistics.
    stats: BufferStats,
}

impl RingBuffer {
    /// Create a new ring buffer with the specified capacity.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1); // Ensure at least 1 slot
        let mut buffer = Vec::with_capacity(capacity);
        buffer.resize_with(capacity, || None);

        Self {
            buffer,
            write_idx: 0,
            read_idx: 0,
            count: 0,
            capacity,
            stats: BufferStats::default(),
        }
    }

    /// Push a message into the buffer.
    ///
    /// If the buffer is full, drops the oldest message first.
    /// Returns true if a message was dropped due to overflow.
    pub fn push(&mut self, message: SourceMessage) -> bool {
        let dropped = if self.count >= self.capacity {
            // Buffer full - drop oldest (at read_idx)
            self.buffer[self.read_idx] = None;
            self.read_idx = (self.read_idx + 1) % self.capacity;
            self.count -= 1;
            self.stats.record_overflow();
            true
        } else {
            false
        };

        // Write new message at write_idx
        self.buffer[self.write_idx] = Some(message);
        self.write_idx = (self.write_idx + 1) % self.capacity;
        self.count += 1;

        dropped
    }

    /// Drain up to `max_count` messages from the buffer.
    ///
    /// Returns messages in FIFO order.
    pub fn drain(&mut self, max_count: usize) -> Vec<SourceMessage> {
        let drain_count = max_count.min(self.count);
        let mut result = Vec::with_capacity(drain_count);

        for _ in 0..drain_count {
            if let Some(msg) = self.buffer[self.read_idx].take() {
                result.push(msg);
            }
            self.read_idx = (self.read_idx + 1) % self.capacity;
            self.count -= 1;
        }

        if !result.is_empty() {
            self.stats.record_drained(result.len() as u64);
        }

        result
    }

    /// Peek at up to `max_count` messages without removing them.
    ///
    /// Returns a PeekedBatch containing cloned messages and the newest timestamp.
    pub fn peek_batch(&self, max_count: usize) -> PeekedBatch {
        let peek_count = max_count.min(self.count);
        let mut messages = Vec::with_capacity(peek_count);
        let mut newest_timestamp_ms: Option<u64> = None;

        let mut idx = self.read_idx;
        for _ in 0..peek_count {
            if let Some(msg) = &self.buffer[idx] {
                let ts = msg.received_at.timestamp_millis() as u64;
                newest_timestamp_ms = Some(newest_timestamp_ms.map_or(ts, |n| n.max(ts)));
                messages.push(msg.clone());
            }
            idx = (idx + 1) % self.capacity;
        }

        PeekedBatch {
            messages,
            newest_timestamp_ms,
        }
    }

    /// Get the current number of messages in the buffer.
    pub fn len(&self) -> usize {
        self.count
    }

    /// Check if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Get the buffer capacity.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Check if the buffer is near capacity.
    ///
    /// Used to trigger retention mode - when near capacity, we expire
    /// oldest messages instead of forwarding to the leader.
    pub fn is_near_capacity(&self, threshold: f64) -> bool {
        let threshold_count = (self.capacity as f64 * threshold) as usize;
        self.count >= threshold_count
    }

    /// Get buffer statistics.
    pub fn stats(&self) -> &BufferStats {
        &self.stats
    }

    /// Get the timestamp (ms since epoch) of the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_timestamp_ms(&self) -> Option<u64> {
        self.oldest_message_info().map(|info| info.received_at_ms)
    }

    /// Get information about the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_info(&self) -> Option<OldestMessageInfo> {
        if self.count == 0 {
            return None;
        }
        // Get the message at read_idx (the oldest)
        self.buffer[self.read_idx].as_ref().map(|msg| OldestMessageInfo {
            received_at_ms: msg.received_at.timestamp_millis() as u64,
            content_hash: msg.content_hash.clone(),
        })
    }

    /// Remove committed messages from the front of the buffer.
    ///
    /// Iterates from the oldest message, removing any that are already committed
    /// (present in the dedup cache). If an uncommitted message is found but the
    /// next message IS committed (a "gap"), returns that uncommitted message
    /// for forwarding to the leader.
    ///
    /// Returns (removed_count, message_to_forward).
    /// message_to_forward is always None (gap handling removed - not needed).
    pub fn remove_committed<F>(&mut self, is_committed: F) -> (usize, Option<SourceMessage>)
    where
        F: Fn(&ContentHash) -> bool,
    {
        let mut removed = 0;

        // Remove committed messages from the front.
        // Stop at first uncommitted - everything after is also uncommitted.
        while self.count > 0 {
            let msg = match &self.buffer[self.read_idx] {
                Some(m) => m,
                None => break,
            };

            if is_committed(&msg.content_hash) {
                // Committed - remove and continue
                self.buffer[self.read_idx] = None;
                self.read_idx = (self.read_idx + 1) % self.capacity;
                self.count -= 1;
                removed += 1;
            } else {
                // First uncommitted - stop here
                break;
            }
        }

        (removed, None)
    }

    /// Clear all messages from the buffer.
    #[cfg(test)]
    pub fn clear(&mut self) {
        for slot in self.buffer.iter_mut() {
            *slot = None;
        }
        self.read_idx = 0;
        self.write_idx = 0;
        self.count = 0;
    }
}

/// Thread-safe in-memory ring buffer.
pub struct InMemoryBuffer {
    inner: Mutex<RingBuffer>,
}

impl InMemoryBuffer {
    pub fn new(config: LocalBufferConfig) -> Self {
        Self {
            inner: Mutex::new(RingBuffer::new(config.max_messages)),
        }
    }

    pub fn push(&self, message: SourceMessage) -> bool {
        let mut guard = self.inner.lock();
        !guard.push(message)
    }

    pub fn drain(&self, max_count: usize) -> Vec<SourceMessage> {
        let mut guard = self.inner.lock();
        guard.drain(max_count)
    }

    /// Peek at up to `max_count` messages without removing them.
    pub fn peek_batch(&self, max_count: usize) -> PeekedBatch {
        self.inner.lock().peek_batch(max_count)
    }

    pub fn len(&self) -> usize {
        self.inner.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().is_empty()
    }

    /// Get the buffer capacity.
    pub fn capacity(&self) -> usize {
        self.inner.lock().capacity()
    }

    /// Check if the buffer is near capacity.
    pub fn is_near_capacity(&self, threshold: f64) -> bool {
        self.inner.lock().is_near_capacity(threshold)
    }

    pub fn stats(&self) -> (u64, u64) {
        let guard = self.inner.lock();
        let stats = guard.stats();
        (
            stats.dropped_overflow.load(Ordering::Relaxed),
            stats.drained_total.load(Ordering::Relaxed),
        )
    }

    /// Get the timestamp (ms since epoch) of the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_timestamp_ms(&self) -> Option<u64> {
        self.inner.lock().oldest_message_timestamp_ms()
    }

    /// Get information about the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_info(&self) -> Option<OldestMessageInfo> {
        self.inner.lock().oldest_message_info()
    }

    /// Remove committed messages from the front of the buffer.
    /// See RingBuffer::remove_committed for details.
    pub fn remove_committed<F>(&self, is_committed: F) -> (usize, Option<SourceMessage>)
    where
        F: Fn(&ContentHash) -> bool,
    {
        self.inner.lock().remove_committed(is_committed)
    }

    #[cfg(test)]
    pub fn clear(&self) {
        self.inner.lock().clear();
    }
}

// ============================================================================
// Disk-Based Buffer Implementation (RocksDB)
// ============================================================================

/// A buffered message stored on disk.
#[derive(Debug)]
struct DiskMessage {
    message: SourceMessage,
    buffered_at_ms: u64,
}

impl DiskMessage {
    fn serialize(&self) -> Vec<u8> {
        // Simple format: [buffered_at_ms: 8 bytes][type_url_len: 4 bytes][type_url][payload_len: 4 bytes][payload][hash: 32 bytes][host_len: 4 bytes][host]
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.buffered_at_ms.to_be_bytes());

        let type_url = self.message.type_url.as_bytes();
        buf.extend_from_slice(&(type_url.len() as u32).to_be_bytes());
        buf.extend_from_slice(type_url);

        buf.extend_from_slice(&(self.message.payload.len() as u32).to_be_bytes());
        buf.extend_from_slice(&self.message.payload);

        let hash_bytes: Vec<u8> = self.message.content_hash.clone().into();
        buf.extend_from_slice(&hash_bytes);

        let host = self.message.source_host.as_bytes();
        buf.extend_from_slice(&(host.len() as u32).to_be_bytes());
        buf.extend_from_slice(host);

        buf
    }

    fn deserialize(data: &[u8]) -> Option<Self> {
        if data.len() < 8 {
            return None;
        }

        let mut pos = 0;

        let buffered_at_ms = u64::from_be_bytes(data[pos..pos + 8].try_into().ok()?);
        pos += 8;

        let type_url_len = u32::from_be_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        pos += 4;
        if pos + type_url_len > data.len() {
            return None;
        }
        let type_url = String::from_utf8(data[pos..pos + type_url_len].to_vec()).ok()?;
        pos += type_url_len;

        let payload_len = u32::from_be_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        pos += 4;
        if pos + payload_len > data.len() {
            return None;
        }
        let payload = bytes::Bytes::copy_from_slice(&data[pos..pos + payload_len]);
        pos += payload_len;

        if pos + 32 > data.len() {
            return None;
        }
        let content_hash = ContentHash::from_slice(&data[pos..pos + 32])?;
        pos += 32;

        let host_len = u32::from_be_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        pos += 4;
        if pos + host_len > data.len() {
            return None;
        }
        let source_host = String::from_utf8(data[pos..pos + host_len].to_vec()).ok()?;

        // Use buffered_at_ms as received_at - close enough for age-based forwarding.
        // This is critical for follower drain logic which skips messages that are "too fresh".
        let received_at = chrono::DateTime::from_timestamp_millis(buffered_at_ms as i64)
            .unwrap_or_else(chrono::Utc::now);

        Some(DiskMessage {
            message: SourceMessage {
                type_url,
                payload,
                content_hash,
                source_host,
                received_at,
            },
            buffered_at_ms,
        })
    }
}

/// Disk-backed buffer using RocksDB with write batching.
///
/// Best for low-memory scenarios where RAM is constrained.
/// Messages are persisted to disk and survive process restarts.
/// Uses ring buffer semantics: drops oldest when full.
pub struct DiskBuffer {
    db: rocksdb::DB,
    config: LocalBufferConfig,
    stats: BufferStats,
    /// Sequence number for ordering within the same millisecond.
    sequence: AtomicU64,
    /// Approximate count (may drift slightly, but avoids expensive iteration).
    approx_len: AtomicU64,
    /// Pending writes for batching.
    pending_writes: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
}

/// How many writes to batch before flushing to RocksDB.
const WRITE_BATCH_SIZE: usize = 100;

impl DiskBuffer {
    pub fn new(config: LocalBufferConfig) -> Result<Self, rocksdb::Error> {
        let path = config
            .data_path
            .as_ref()
            .map(|p| p.join("buffer"))
            .unwrap_or_else(|| std::path::PathBuf::from("./data/buffer"));

        Self::open(&path, config)
    }

    pub fn open(path: &Path, config: LocalBufferConfig) -> Result<Self, rocksdb::Error> {
        // Try to open, recovering from corruption if needed
        match Self::try_open(path, &config) {
            Ok(buffer) => Ok(buffer),
            Err(e) if Self::is_corruption_error(&e) => {
                tracing::warn!(
                    "RocksDB corruption detected at {}: {}. Deleting and recreating buffer. \
                     This is safe because WAL is disabled and RAFT provides durability.",
                    path.display(),
                    e
                );

                // Delete the corrupted database directory
                if let Err(remove_err) = std::fs::remove_dir_all(path) {
                    tracing::error!("Failed to remove corrupted RocksDB dir: {}", remove_err);
                    return Err(e);
                }

                // Retry with fresh database
                Self::try_open(path, &config)
            }
            Err(e) => Err(e),
        }
    }

    /// Check if an error indicates database corruption.
    fn is_corruption_error(e: &rocksdb::Error) -> bool {
        let msg = e.to_string().to_lowercase();
        msg.contains("corruption")
            || msg.contains("bad table magic number")
            || msg.contains("manifest")
            || msg.contains("invalid argument")
    }

    fn try_open(path: &Path, config: &LocalBufferConfig) -> Result<Self, rocksdb::Error> {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);

        // Disable compression for maximum read throughput (we don't care about disk space)
        opts.set_compression_type(rocksdb::DBCompressionType::None);

        // Write optimization
        opts.set_write_buffer_size(64 * 1024 * 1024); // 64MB
        opts.set_max_write_buffer_number(3);
        opts.set_target_file_size_base(64 * 1024 * 1024);
        opts.set_manual_wal_flush(true);

        // Read optimization - large block cache and larger blocks for sequential reads
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_block_cache(&rocksdb::Cache::new_lru_cache(1024 * 1024 * 1024)); // 1GB cache
        block_opts.set_block_size(64 * 1024); // 64KB blocks for better sequential read
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_cache_index_and_filter_blocks(true);
        block_opts.set_pin_l0_filter_and_index_blocks_in_cache(true);
        opts.set_block_based_table_factory(&block_opts);

        // Enable read-ahead for sequential iteration (drain pattern)
        opts.set_compaction_readahead_size(4 * 1024 * 1024); // 4MB read-ahead

        let db = rocksdb::DB::open(&opts, path)?;

        // Count existing entries (only on startup)
        let mut count = 0u64;
        for item in db.iterator(rocksdb::IteratorMode::Start) {
            if item.is_ok() {
                count += 1;
            }
        }

        Ok(Self {
            db,
            config: config.clone(),
            stats: BufferStats::default(),
            sequence: AtomicU64::new(0),
            approx_len: AtomicU64::new(count),
            pending_writes: Mutex::new(Vec::with_capacity(WRITE_BATCH_SIZE)),
        })
    }

    /// Generate a key that maintains FIFO ordering.
    /// Format: [timestamp_ms: 8 bytes][sequence: 8 bytes]
    fn make_key(&self) -> Vec<u8> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let seq = self.sequence.fetch_add(1, Ordering::SeqCst);

        let mut key = vec![0u8; 16];
        key[0..8].copy_from_slice(&now_ms.to_be_bytes());
        key[8..16].copy_from_slice(&seq.to_be_bytes());
        key
    }

    /// Flush pending writes to RocksDB using a write batch.
    fn flush_writes(&self) {
        let mut pending = self.pending_writes.lock();
        if pending.is_empty() {
            return;
        }

        let mut batch = rocksdb::WriteBatch::default();
        for (key, value) in pending.drain(..) {
            batch.put(key, value);
        }

        // Use write options optimized for throughput
        let mut write_opts = rocksdb::WriteOptions::default();
        write_opts.disable_wal(true); // Faster writes, acceptable data loss on crash

        if let Err(e) = self.db.write_opt(batch, &write_opts) {
            tracing::error!("Failed to flush write batch: {}", e);
        }
    }

    pub fn push(&self, message: SourceMessage) -> bool {
        let current_len = self.approx_len.load(Ordering::Relaxed) as usize;

        // Check if we need to drop oldest (ring buffer semantics)
        if current_len >= self.config.max_messages {
            // Flush pending writes first so we can delete accurately
            self.flush_writes();

            // Delete the oldest entry
            if let Some(Ok((key, _))) = self.db.iterator(rocksdb::IteratorMode::Start).next() {
                let _ = self.db.delete(&key);
                self.stats.record_overflow();
                self.approx_len.fetch_sub(1, Ordering::Relaxed);
            }
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let disk_msg = DiskMessage {
            message,
            buffered_at_ms: now_ms,
        };

        let key = self.make_key();
        let value = disk_msg.serialize();

        // Add to pending writes
        {
            let mut pending = self.pending_writes.lock();
            pending.push((key, value));

            // Flush if batch is full
            if pending.len() >= WRITE_BATCH_SIZE {
                drop(pending); // Release lock before flush
                self.flush_writes();
            }
        }

        self.approx_len.fetch_add(1, Ordering::Relaxed);
        current_len < self.config.max_messages
    }

    pub fn drain(&self, max_count: usize) -> Vec<SourceMessage> {
        // Flush any pending writes first
        self.flush_writes();

        let mut result = Vec::with_capacity(max_count);
        let mut batch = rocksdb::WriteBatch::default();
        let mut delete_count = 0u64;

        // Use read options optimized for sequential iteration
        let mut read_opts = rocksdb::ReadOptions::default();
        read_opts.set_readahead_size(8 * 1024 * 1024); // 8MB readahead
        read_opts.fill_cache(true);

        for item in self.db.iterator_opt(rocksdb::IteratorMode::Start, read_opts) {
            if result.len() >= max_count {
                break;
            }

            let (key, value) = match item {
                Ok(kv) => kv,
                Err(_) => continue,
            };

            if let Some(disk_msg) = DiskMessage::deserialize(&value) {
                result.push(disk_msg.message);
                batch.delete(&key);
                delete_count += 1;
            } else {
                // Corrupted entry, delete it
                batch.delete(&key);
                delete_count += 1;
            }
        }

        // Execute batch delete
        if delete_count > 0 {
            let mut write_opts = rocksdb::WriteOptions::default();
            write_opts.disable_wal(true);
            if let Err(e) = self.db.write_opt(batch, &write_opts) {
                tracing::error!("Failed to delete drained messages: {}", e);
            }

            let current = self.approx_len.load(Ordering::Relaxed);
            self.approx_len
                .store(current.saturating_sub(delete_count), Ordering::Relaxed);
        }

        if !result.is_empty() {
            self.stats.record_drained(result.len() as u64);
        }

        result
    }

    /// Peek at up to `max_count` messages without removing them.
    pub fn peek_batch(&self, max_count: usize) -> PeekedBatch {
        // Flush any pending writes first
        self.flush_writes();

        let mut messages = Vec::with_capacity(max_count);
        let mut newest_timestamp_ms: Option<u64> = None;

        // Use read options optimized for sequential iteration
        let mut read_opts = rocksdb::ReadOptions::default();
        read_opts.set_readahead_size(8 * 1024 * 1024); // 8MB readahead
        read_opts.fill_cache(true);

        for item in self.db.iterator_opt(rocksdb::IteratorMode::Start, read_opts) {
            if messages.len() >= max_count {
                break;
            }

            let (key, value) = match item {
                Ok(kv) => kv,
                Err(_) => continue,
            };

            if let Some(disk_msg) = DiskMessage::deserialize(&value) {
                // Get timestamp from the key (first 8 bytes)
                if key.len() >= 8 {
                    let ts = u64::from_be_bytes(key[0..8].try_into().unwrap());
                    newest_timestamp_ms = Some(newest_timestamp_ms.map_or(ts, |n| n.max(ts)));
                }
                messages.push(disk_msg.message);
            }
        }

        PeekedBatch {
            messages,
            newest_timestamp_ms,
        }
    }

    pub fn len(&self) -> usize {
        self.approx_len.load(Ordering::Relaxed) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get the buffer capacity.
    pub fn capacity(&self) -> usize {
        self.config.max_messages
    }

    /// Check if the buffer is near capacity.
    pub fn is_near_capacity(&self, threshold: f64) -> bool {
        let threshold_count = (self.config.max_messages as f64 * threshold) as usize;
        self.len() >= threshold_count
    }

    pub fn stats(&self) -> &BufferStats {
        &self.stats
    }

    /// Get the timestamp (ms since epoch) of the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_timestamp_ms(&self) -> Option<u64> {
        self.oldest_message_info().map(|info| info.received_at_ms)
    }

    /// Get information about the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    pub fn oldest_message_info(&self) -> Option<OldestMessageInfo> {
        // Flush pending writes first to ensure we see all messages
        self.flush_writes();

        // The key format is [timestamp_ms: 8 bytes][sequence: 8 bytes]
        // First key in iteration order is the oldest
        if let Some(Ok((key, value))) = self.db.iterator(rocksdb::IteratorMode::Start).next() {
            if key.len() >= 8 {
                let timestamp_ms = u64::from_be_bytes(key[0..8].try_into().unwrap());
                // Deserialize the value to get the content hash
                if let Some(disk_msg) = DiskMessage::deserialize(&value) {
                    return Some(OldestMessageInfo {
                        received_at_ms: timestamp_ms,
                        content_hash: disk_msg.message.content_hash,
                    });
                }
            }
        }
        None
    }

    /// Remove committed messages from the front of the buffer.
    ///
    /// Iterates from the oldest message, removing any that are already committed
    /// (present in the dedup cache). If an uncommitted message is found but the
    /// next message IS committed (a "gap"), returns that uncommitted message
    /// for forwarding to the leader.
    ///
    /// Returns (removed_count, message_to_forward).
    /// message_to_forward is always None for DiskBuffer (gap handling not needed).
    pub fn remove_committed<F>(&self, is_committed: F) -> (usize, Option<SourceMessage>)
    where
        F: Fn(&ContentHash) -> bool,
    {
        // Flush pending writes first
        self.flush_writes();

        let mut batch = rocksdb::WriteBatch::default();
        let mut removed = 0u64;

        // Iterate from the front. Buffer is ordered by time, commits happen in order.
        // Stop at first uncommitted message - everything after is also uncommitted.
        for item in self.db.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = match item {
                Ok(kv) => kv,
                Err(_) => continue,
            };

            let disk_msg = match DiskMessage::deserialize(&value) {
                Some(m) => m,
                None => {
                    // Corrupted, delete it
                    batch.delete(&key);
                    removed += 1;
                    continue;
                }
            };

            if is_committed(&disk_msg.message.content_hash) {
                // Committed - delete and continue
                batch.delete(&key);
                removed += 1;
            } else {
                // First uncommitted message - stop here
                break;
            }
        }

        // Execute batch delete
        if removed > 0 {
            let mut write_opts = rocksdb::WriteOptions::default();
            write_opts.disable_wal(true);
            if let Err(e) = self.db.write_opt(batch, &write_opts) {
                tracing::error!("Failed to delete committed messages: {}", e);
            }

            let current = self.approx_len.load(Ordering::Relaxed);
            self.approx_len
                .store(current.saturating_sub(removed), Ordering::Relaxed);
        }

        (removed as usize, None)
    }
}

impl Drop for DiskBuffer {
    fn drop(&mut self) {
        // Flush any remaining writes
        self.flush_writes();
    }
}

// ============================================================================
// LocalBuffer Enum - Static Dispatch
// ============================================================================

/// Local message buffer with static dispatch between implementations.
///
/// Use `LocalBuffer::in_memory()` for fast, memory-bounded buffering.
/// Use `LocalBuffer::on_disk()` for low-memory, disk-backed buffering.
pub enum LocalBuffer {
    InMemory(InMemoryBuffer),
    OnDisk(DiskBuffer),
}

impl LocalBuffer {
    /// Create an in-memory ring buffer.
    pub fn in_memory(config: LocalBufferConfig) -> Self {
        LocalBuffer::InMemory(InMemoryBuffer::new(config))
    }

    /// Create a disk-backed buffer.
    pub fn on_disk(config: LocalBufferConfig) -> Result<Self, rocksdb::Error> {
        Ok(LocalBuffer::OnDisk(DiskBuffer::new(config)?))
    }

    /// Create a buffer with the specified type.
    /// If buffer_type is "disk" and path is provided, uses disk buffer.
    /// Otherwise uses in-memory ring buffer.
    pub fn new(config: LocalBufferConfig, buffer_type: &str) -> Self {
        if buffer_type == "disk" {
            match Self::on_disk(config.clone()) {
                Ok(buffer) => {
                    tracing::info!("Using disk-backed buffer with RocksDB");
                    buffer
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to create disk buffer: {}. Falling back to in-memory buffer.",
                        e
                    );
                    Self::in_memory(config)
                }
            }
        } else {
            tracing::info!(
                "Using in-memory ring buffer with capacity {} messages",
                config.max_messages
            );
            Self::in_memory(config)
        }
    }

    /// Create a buffer with default configuration (in-memory).
    pub fn with_defaults() -> Self {
        Self::in_memory(LocalBufferConfig::default())
    }

    /// Add a message to the buffer.
    pub fn push(&self, message: SourceMessage) -> bool {
        match self {
            LocalBuffer::InMemory(buf) => buf.push(message),
            LocalBuffer::OnDisk(buf) => buf.push(message),
        }
    }

    /// Drain up to `max_count` messages from the buffer.
    pub fn drain(&self, max_count: usize) -> Vec<SourceMessage> {
        match self {
            LocalBuffer::InMemory(buf) => buf.drain(max_count),
            LocalBuffer::OnDisk(buf) => buf.drain(max_count),
        }
    }

    /// Peek at up to `max_count` messages without removing them.
    ///
    /// Returns a PeekedBatch containing cloned messages and the newest timestamp.
    /// Used for follower drain logic - followers peek a batch and compare
    /// the newest timestamp with the leader's last_seen_timestamp.
    pub fn peek_batch(&self, max_count: usize) -> PeekedBatch {
        match self {
            LocalBuffer::InMemory(buf) => buf.peek_batch(max_count),
            LocalBuffer::OnDisk(buf) => buf.peek_batch(max_count),
        }
    }

    /// Get the current buffer length.
    pub fn len(&self) -> usize {
        match self {
            LocalBuffer::InMemory(buf) => buf.len(),
            LocalBuffer::OnDisk(buf) => buf.len(),
        }
    }

    /// Check if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        match self {
            LocalBuffer::InMemory(buf) => buf.is_empty(),
            LocalBuffer::OnDisk(buf) => buf.is_empty(),
        }
    }

    /// Get the buffer capacity.
    pub fn capacity(&self) -> usize {
        match self {
            LocalBuffer::InMemory(buf) => buf.capacity(),
            LocalBuffer::OnDisk(buf) => buf.capacity(),
        }
    }

    /// Check if the buffer is near capacity.
    ///
    /// Used to trigger retention mode - when near capacity, we expire
    /// oldest messages instead of forwarding to the leader.
    ///
    /// # Arguments
    /// * `threshold` - Fraction of capacity (0.0-1.0). Returns true if current
    ///   size >= capacity * threshold. E.g., 0.9 means 90% full.
    pub fn is_near_capacity(&self, threshold: f64) -> bool {
        match self {
            LocalBuffer::InMemory(buf) => buf.is_near_capacity(threshold),
            LocalBuffer::OnDisk(buf) => buf.is_near_capacity(threshold),
        }
    }

    /// Get the count of messages dropped due to buffer overflow.
    pub fn dropped_overflow_count(&self) -> u64 {
        match self {
            LocalBuffer::InMemory(buf) => buf.stats().0,
            LocalBuffer::OnDisk(buf) => buf.stats().dropped_overflow.load(Ordering::Relaxed),
        }
    }

    /// Get the count of messages dropped due to expiration.
    /// Always returns 0 (no expiration tracking).
    pub fn dropped_expired_count(&self) -> u64 {
        0 // Neither implementation tracks expiration
    }

    /// Get the count of messages successfully drained from the buffer.
    pub fn drained_total_count(&self) -> u64 {
        match self {
            LocalBuffer::InMemory(buf) => buf.stats().1,
            LocalBuffer::OnDisk(buf) => buf.stats().drained_total.load(Ordering::Relaxed),
        }
    }

    /// Get the timestamp (ms since epoch) of the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    ///
    /// This is used for leadership eligibility checks - a node should not become
    /// leader until the state machine has commits newer than the oldest buffered
    /// message plus some threshold, to ensure other nodes have had time to drain
    /// their buffers.
    pub fn oldest_message_timestamp_ms(&self) -> Option<u64> {
        match self {
            LocalBuffer::InMemory(buf) => buf.oldest_message_timestamp_ms(),
            LocalBuffer::OnDisk(buf) => buf.oldest_message_timestamp_ms(),
        }
    }

    /// Get information about the oldest message in the buffer.
    /// Returns None if the buffer is empty.
    ///
    /// This is used for leadership eligibility checks - we need the content hash
    /// to verify the oldest buffered message has been committed to the RAFT state
    /// machine's dedup cache before allowing this node to become leader.
    pub fn oldest_message_info(&self) -> Option<OldestMessageInfo> {
        match self {
            LocalBuffer::InMemory(buf) => buf.oldest_message_info(),
            LocalBuffer::OnDisk(buf) => buf.oldest_message_info(),
        }
    }

    /// Remove committed messages from the front of the buffer.
    ///
    /// All nodes (including followers) should periodically call this to trim
    /// messages that have already been committed to RAFT. This prevents buffer
    /// overflow and the associated CPU spikes.
    ///
    /// Returns (removed_count, message_to_forward).
    /// If message_to_forward is Some, it means a "gap" was detected - an uncommitted
    /// message exists before committed messages. The caller should forward this
    /// message to the leader and then call remove_committed again.
    pub fn remove_committed<F>(&self, is_committed: F) -> (usize, Option<SourceMessage>)
    where
        F: Fn(&ContentHash) -> bool,
    {
        match self {
            LocalBuffer::InMemory(buf) => buf.remove_committed(is_committed),
            LocalBuffer::OnDisk(buf) => buf.remove_committed(is_committed),
        }
    }

    /// Clear all pending messages.
    #[cfg(test)]
    pub fn clear(&self) {
        match self {
            LocalBuffer::InMemory(buf) => buf.clear(),
            LocalBuffer::OnDisk(_) => {
                // For disk buffer, we'd need to iterate and delete all keys
                // Skip for now in tests
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn make_message(id: &str) -> SourceMessage {
        SourceMessage::new("test/type", Bytes::from(id.to_string()), "test-host")
    }

    #[test]
    fn test_ring_buffer_basic() {
        let mut rb = RingBuffer::new(5);

        rb.push(make_message("msg-1"));
        rb.push(make_message("msg-2"));
        rb.push(make_message("msg-3"));

        assert_eq!(rb.len(), 3);
        assert!(!rb.is_empty());

        let drained = rb.drain(2);
        assert_eq!(drained.len(), 2);
        assert_eq!(rb.len(), 1);
    }

    #[test]
    fn test_ring_buffer_overflow() {
        let mut rb = RingBuffer::new(3);

        // Fill the buffer
        assert!(!rb.push(make_message("msg-1"))); // No drop
        assert!(!rb.push(make_message("msg-2"))); // No drop
        assert!(!rb.push(make_message("msg-3"))); // No drop

        // Buffer is full, next push drops oldest
        assert!(rb.push(make_message("msg-4"))); // Drops msg-1

        assert_eq!(rb.len(), 3);
        assert_eq!(rb.stats().dropped_overflow.load(Ordering::Relaxed), 1);

        // Drain should return msg-2, msg-3, msg-4 (msg-1 was dropped)
        let drained = rb.drain(10);
        assert_eq!(drained.len(), 3);
        assert!(String::from_utf8_lossy(&drained[0].payload).contains("msg-2"));
        assert!(String::from_utf8_lossy(&drained[1].payload).contains("msg-3"));
        assert!(String::from_utf8_lossy(&drained[2].payload).contains("msg-4"));
    }

    #[test]
    fn test_ring_buffer_wraparound() {
        let mut rb = RingBuffer::new(3);

        // Fill and drain multiple times to test wraparound
        // Each round: push 2, drain 1 -> net +1
        // Round 0: push 2 (count=2), drain 1 (count=1)
        // Round 1: push 2 (count=3), drain 1 (count=2)
        // Round 2: push 1 (count=3), push 1 drops oldest (count=3), drain 1 (count=2)
        // Round 3: push 1 (count=3), push 1 drops oldest (count=3), drain 1 (count=2)
        // Round 4: push 1 (count=3), push 1 drops oldest (count=3), drain 1 (count=2)
        for round in 0..5 {
            rb.push(make_message(&format!("r{}-1", round)));
            rb.push(make_message(&format!("r{}-2", round)));

            let drained = rb.drain(1);
            assert_eq!(drained.len(), 1);
        }

        // Should have 2 messages left (from ring buffer wraparound behavior)
        assert_eq!(rb.len(), 2);
    }

    #[test]
    fn test_in_memory_buffer_push_and_drain() {
        let buffer = LocalBuffer::in_memory(LocalBufferConfig::default());

        buffer.push(make_message("msg-1"));
        buffer.push(make_message("msg-2"));
        buffer.push(make_message("msg-3"));

        assert_eq!(buffer.len(), 3);

        let drained = buffer.drain(2);
        assert_eq!(drained.len(), 2);
        assert_eq!(buffer.len(), 1);

        let remaining = buffer.drain(10);
        assert_eq!(remaining.len(), 1);
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_in_memory_buffer_overflow() {
        let config = LocalBufferConfig {
            max_messages: 3,
            data_path: None,
        };
        let buffer = LocalBuffer::in_memory(config);

        buffer.push(make_message("msg-1"));
        buffer.push(make_message("msg-2"));
        buffer.push(make_message("msg-3"));
        assert_eq!(buffer.dropped_overflow_count(), 0);

        buffer.push(make_message("msg-4"));
        assert_eq!(buffer.len(), 3);
        assert_eq!(buffer.dropped_overflow_count(), 1);

        let drained = buffer.drain(10);
        assert_eq!(drained.len(), 3);
        assert!(String::from_utf8_lossy(&drained[0].payload).contains("msg-2"));
    }

    #[test]
    fn test_local_buffer_thread_safety() {
        use std::sync::Arc;
        use std::thread;

        let buffer = Arc::new(LocalBuffer::in_memory(LocalBufferConfig {
            max_messages: 1000,
            data_path: None,
        }));

        let mut handles = vec![];

        // Spawn multiple writers
        for i in 0..10 {
            let buffer = buffer.clone();
            handles.push(thread::spawn(move || {
                for j in 0..100 {
                    buffer.push(make_message(&format!("thread-{}-msg-{}", i, j)));
                }
            }));
        }

        // Wait for all writers
        for handle in handles {
            handle.join().unwrap();
        }

        // All 1000 messages should be in the buffer
        assert_eq!(buffer.len(), 1000);
    }

    #[test]
    fn test_local_buffer_concurrent_read_write() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        use std::sync::Arc;
        use std::thread;

        let buffer = Arc::new(LocalBuffer::in_memory(LocalBufferConfig {
            max_messages: 100,
            data_path: None,
        }));
        let writer_started = Arc::new(AtomicBool::new(false));

        let writer_buffer = buffer.clone();
        let writer_started_clone = writer_started.clone();

        // Writer thread
        let writer = thread::spawn(move || {
            writer_started_clone.store(true, AtomicOrdering::SeqCst);
            for i in 0..500 {
                writer_buffer.push(make_message(&format!("msg-{}", i)));
                // Small sleep to ensure reader has a chance to drain
                if i % 50 == 0 {
                    thread::sleep(std::time::Duration::from_micros(100));
                }
            }
        });

        let reader_buffer = buffer.clone();

        // Reader thread - wait for writer to start before reading
        let reader = thread::spawn(move || {
            // Wait for writer to start
            while !writer_started.load(AtomicOrdering::SeqCst) {
                thread::yield_now();
            }

            let mut total_drained = 0;
            for _ in 0..200 {
                let drained = reader_buffer.drain(10);
                total_drained += drained.len();
                thread::sleep(std::time::Duration::from_micros(50));
            }
            total_drained
        });

        writer.join().unwrap();
        let total_drained = reader.join().unwrap();

        // Should have drained some messages
        assert!(total_drained > 0, "Expected to drain some messages");

        // Total = drained + remaining + dropped
        let remaining = buffer.len();
        let dropped = buffer.dropped_overflow_count() as usize;
        assert_eq!(total_drained + remaining + dropped, 500);
    }

    #[test]
    fn test_disk_buffer_basic() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = LocalBufferConfig {
            max_messages: 100,
            data_path: Some(temp_dir.path().to_path_buf()),
        };

        let buffer = LocalBuffer::on_disk(config).unwrap();

        buffer.push(make_message("msg-1"));
        buffer.push(make_message("msg-2"));
        buffer.push(make_message("msg-3"));

        assert_eq!(buffer.len(), 3);

        let drained = buffer.drain(2);
        assert_eq!(drained.len(), 2);
        assert_eq!(buffer.len(), 1);
    }

    #[test]
    fn test_disk_buffer_overflow() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = LocalBufferConfig {
            max_messages: 3,
            data_path: Some(temp_dir.path().to_path_buf()),
        };

        let buffer = LocalBuffer::on_disk(config).unwrap();

        buffer.push(make_message("msg-1"));
        buffer.push(make_message("msg-2"));
        buffer.push(make_message("msg-3"));
        assert_eq!(buffer.dropped_overflow_count(), 0);

        buffer.push(make_message("msg-4"));
        assert_eq!(buffer.len(), 3);
        assert_eq!(buffer.dropped_overflow_count(), 1);
    }

    #[test]
    fn test_drain_empty_buffer() {
        let mut rb = RingBuffer::new(5);
        let drained = rb.drain(10);
        assert!(drained.is_empty());
    }

    #[test]
    fn test_drain_partial() {
        let mut rb = RingBuffer::new(5);
        rb.push(make_message("msg-1"));
        rb.push(make_message("msg-2"));

        // Request more than available
        let drained = rb.drain(10);
        assert_eq!(drained.len(), 2);
        assert!(rb.is_empty());
    }

    #[test]
    fn test_clear() {
        let buffer = LocalBuffer::in_memory(LocalBufferConfig {
            max_messages: 10,
            data_path: None,
        });

        buffer.push(make_message("msg-1"));
        buffer.push(make_message("msg-2"));
        assert_eq!(buffer.len(), 2);

        buffer.clear();
        assert!(buffer.is_empty());
    }
}
