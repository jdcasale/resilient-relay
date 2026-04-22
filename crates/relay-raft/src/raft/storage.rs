//! RAFT storage implementation using RocksDB.
//!
//! This module provides persistent storage for:
//! - RAFT log entries
//! - RAFT metadata (vote, committed index, etc.)
//! - Queue state machine (with content-hash deduplication)
//!
//! We implement the deprecated `RaftStorage` trait and use `Adaptor` to convert it
//! to the new sealed traits.

// StorageError<NodeId> from openraft is intentionally large for diagnostic info
#![allow(clippy::result_large_err)]

use resilient_relay_types::config::QueueConfig;
use resilient_relay_types::errors::QueueError;
use resilient_relay_types::metrics::{record_snapshot_operation, values};
use crate::queue::QueueState;
use crate::raft::types::*;
use metrics::histogram;
use openraft::storage::{LogState, RaftSnapshotBuilder};
use openraft::{OptionalSend, RaftLogId, RaftLogReader, RaftStorage, StorageError, StorageIOError};
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock as TokioRwLock;

// RocksDB key prefixes
const KEY_VOTE: &[u8] = b"raft:vote";
const KEY_LOG_PREFIX: &[u8] = b"raft:log:";
const KEY_COMMITTED: &[u8] = b"raft:committed";
const KEY_LAST_PURGED: &[u8] = b"raft:last_purged";
const KEY_SNAPSHOT: &[u8] = b"raft:snapshot";
const KEY_SNAPSHOT_META: &[u8] = b"raft:snapshot_meta";
const KEY_LAST_APPLIED: &[u8] = b"raft:last_applied";
const KEY_LAST_MEMBERSHIP: &[u8] = b"raft:last_membership";
const KEY_QUEUE_STATE: &[u8] = b"queue:state";

/// Shared state for the storage implementation.
struct SharedState {
    /// In-memory log cache for fast reads.
    log_cache: TokioRwLock<BTreeMap<u64, Entry>>,
    /// Last purged log ID.
    last_purged: TokioRwLock<Option<LogId>>,
    /// Current vote.
    vote: TokioRwLock<Option<Vote>>,
    /// Last applied log ID.
    last_applied: TokioRwLock<Option<LogId>>,
    /// Last membership configuration.
    last_membership: TokioRwLock<StoredMembership>,
    /// Committed log ID.
    committed: TokioRwLock<Option<LogId>>,
}

/// RocksDB-backed RAFT storage for the relay queue.
///
/// This implements the deprecated `RaftStorage` trait which can be wrapped
/// with `Adaptor` to get the new sealed `RaftLogStorage` and `RaftStateMachine` traits.
pub struct RocksRaftStorage {
    db: Arc<rocksdb::DB>,
    state: Arc<SharedState>,
    queue_state: Arc<RwLock<QueueState>>,
}

impl RocksRaftStorage {
    /// Column family name for RAFT data.
    const CF_RAFT: &'static str = "raft";

    /// Create a new storage instance.
    pub fn new(
        db: Arc<rocksdb::DB>,
        queue_config: QueueConfig,
    ) -> Result<Self, StorageError<NodeId>> {
        // Load state from disk synchronously
        let vote = Self::load_vote(&db)?;
        let committed = Self::load_committed(&db)?;
        let last_purged = Self::load_last_purged(&db)?;
        let last_applied = Self::load_last_applied(&db)?;
        let last_membership = Self::load_last_membership(&db)?;
        let log_cache = Self::load_logs(&db)?;
        let queue_state = Self::load_queue_state(&db, queue_config.clone())?;

        // Validate storage consistency: if last_purged is None, logs should start at index 1.
        // If logs exist but start at a higher index, the storage is corrupted (likely due to
        // crash with sync=false losing the last_purged write). Wipe and force snapshot recovery.
        if last_purged.is_none() && !log_cache.is_empty() {
            let first_log_index = *log_cache.keys().next().unwrap();
            if first_log_index > 1 {
                tracing::warn!(
                    first_log_index,
                    "Inconsistent storage state: last_purged=None but logs start at index {}. \
                     Wiping storage to force snapshot recovery from leader.",
                    first_log_index
                );
                Self::wipe_all_state(&db)?;
                // Return fresh empty storage
                return Self::new(db, queue_config);
            }
        }

        let state = Arc::new(SharedState {
            log_cache: TokioRwLock::new(log_cache),
            last_purged: TokioRwLock::new(last_purged),
            vote: TokioRwLock::new(vote),
            last_applied: TokioRwLock::new(last_applied),
            last_membership: TokioRwLock::new(last_membership),
            committed: TokioRwLock::new(committed),
        });

        Ok(Self {
            db,
            state,
            queue_state: Arc::new(RwLock::new(queue_state)),
        })
    }

    /// Create storage with default queue config.
    pub fn with_defaults(db: Arc<rocksdb::DB>) -> Result<Self, StorageError<NodeId>> {
        Self::new(db, QueueConfig::default())
    }

    /// Open a RocksDB database with the required column families.
    pub fn open_db(path: &std::path::Path) -> Result<Arc<rocksdb::DB>, StorageError<NodeId>> {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);

        let cf_descriptors = vec![
            rocksdb::ColumnFamilyDescriptor::new("default", rocksdb::Options::default()),
            rocksdb::ColumnFamilyDescriptor::new(Self::CF_RAFT, rocksdb::Options::default()),
        ];

        let db = rocksdb::DB::open_cf_descriptors(&opts, path, cf_descriptors).map_err(io_err)?;

        Ok(Arc::new(db))
    }

    /// Wipe all RAFT state from storage.
    ///
    /// Used to recover from inconsistent state after crash. After wiping,
    /// the node will receive a fresh snapshot from the leader.
    fn wipe_all_state(db: &rocksdb::DB) -> Result<(), StorageError<NodeId>> {
        let cf = Self::get_cf(db);
        let mut batch = rocksdb::WriteBatch::default();

        // Delete all metadata keys
        batch.delete_cf(cf, KEY_VOTE);
        batch.delete_cf(cf, KEY_COMMITTED);
        batch.delete_cf(cf, KEY_LAST_PURGED);
        batch.delete_cf(cf, KEY_LAST_APPLIED);
        batch.delete_cf(cf, KEY_LAST_MEMBERSHIP);
        batch.delete_cf(cf, KEY_SNAPSHOT);
        batch.delete_cf(cf, KEY_SNAPSHOT_META);
        batch.delete_cf(cf, KEY_QUEUE_STATE);

        // Delete all log entries
        let iter = db.iterator_cf(
            cf,
            rocksdb::IteratorMode::From(KEY_LOG_PREFIX, rocksdb::Direction::Forward),
        );
        for item in iter {
            let (key, _) = item.map_err(io_err)?;
            if !key.starts_with(KEY_LOG_PREFIX) {
                break;
            }
            batch.delete_cf(cf, &key);
        }

        // Use sync=true for the wipe to ensure it persists
        let mut write_opts = rocksdb::WriteOptions::default();
        write_opts.set_sync(true);
        db.write_opt(batch, &write_opts).map_err(io_err)?;

        tracing::info!("Wiped all RAFT state from storage");
        Ok(())
    }

    /// Get the RAFT column family handle.
    fn cf(&self) -> &rocksdb::ColumnFamily {
        self.db
            .cf_handle(Self::CF_RAFT)
            .expect("raft cf should exist")
    }

    fn get_cf(db: &rocksdb::DB) -> &rocksdb::ColumnFamily {
        db.cf_handle(Self::CF_RAFT).expect("raft cf should exist")
    }

    /// Create write options for RAFT log writes.
    ///
    /// Note: sync=false for performance. We rely on RAFT replication for
    /// durability rather than local disk persistence. On node failure,
    /// state is recovered via snapshot replication from peers.
    fn write_options() -> rocksdb::WriteOptions {
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(false);
        opts
    }

    /// Create a log key from an index.
    fn log_key(index: u64) -> Vec<u8> {
        let mut key = KEY_LOG_PREFIX.to_vec();
        key.extend_from_slice(&index.to_be_bytes());
        key
    }

    fn load_vote(db: &rocksdb::DB) -> Result<Option<Vote>, StorageError<NodeId>> {
        if let Some(data) = db.get_cf(Self::get_cf(db), KEY_VOTE).map_err(io_err)? {
            let vote: Vote = bincode::deserialize(&data).map_err(io_err)?;
            return Ok(Some(vote));
        }
        Ok(None)
    }

    fn load_committed(db: &rocksdb::DB) -> Result<Option<LogId>, StorageError<NodeId>> {
        if let Some(data) = db.get_cf(Self::get_cf(db), KEY_COMMITTED).map_err(io_err)? {
            let committed: LogId = bincode::deserialize(&data).map_err(io_err)?;
            return Ok(Some(committed));
        }
        Ok(None)
    }

    fn load_last_purged(db: &rocksdb::DB) -> Result<Option<LogId>, StorageError<NodeId>> {
        if let Some(data) = db
            .get_cf(Self::get_cf(db), KEY_LAST_PURGED)
            .map_err(io_err)?
        {
            let purged: LogId = bincode::deserialize(&data).map_err(io_err)?;
            return Ok(Some(purged));
        }
        Ok(None)
    }

    fn load_last_applied(db: &rocksdb::DB) -> Result<Option<LogId>, StorageError<NodeId>> {
        if let Some(data) = db
            .get_cf(Self::get_cf(db), KEY_LAST_APPLIED)
            .map_err(io_err)?
        {
            let applied: LogId = bincode::deserialize(&data).map_err(io_err)?;
            return Ok(Some(applied));
        }
        Ok(None)
    }

    fn load_last_membership(db: &rocksdb::DB) -> Result<StoredMembership, StorageError<NodeId>> {
        if let Some(data) = db
            .get_cf(Self::get_cf(db), KEY_LAST_MEMBERSHIP)
            .map_err(io_err)?
        {
            let membership: StoredMembership = bincode::deserialize(&data).map_err(io_err)?;
            return Ok(membership);
        }
        Ok(StoredMembership::default())
    }

    fn load_logs(db: &rocksdb::DB) -> Result<BTreeMap<u64, Entry>, StorageError<NodeId>> {
        let start_key = KEY_LOG_PREFIX.to_vec();

        let iter = db.iterator_cf(
            Self::get_cf(db),
            rocksdb::IteratorMode::From(&start_key, rocksdb::Direction::Forward),
        );

        let mut cache = BTreeMap::new();
        for item in iter {
            let (key, value) = item.map_err(io_err)?;
            if !key.starts_with(KEY_LOG_PREFIX) {
                break;
            }
            let entry: Entry = bincode::deserialize(&value).map_err(io_err)?;
            cache.insert(entry.get_log_id().index, entry);
        }

        Ok(cache)
    }

    fn load_queue_state(
        db: &rocksdb::DB,
        default_config: QueueConfig,
    ) -> Result<QueueState, StorageError<NodeId>> {
        if let Some(data) = db
            .get_cf(Self::get_cf(db), KEY_QUEUE_STATE)
            .map_err(io_err)?
        {
            // Try to deserialize as versioned snapshot first
            if let Ok(versioned) = bincode::deserialize::<VersionedSnapshot>(&data) {
                return Self::deserialize_versioned_queue_state(&versioned);
            }

            // Fall back to legacy unversioned format (for backwards compatibility)
            // This handles data from before versioning was introduced
            if let Ok(queue) = bincode::deserialize::<QueueState>(&data) {
                tracing::info!(
                    "Loaded legacy unversioned queue state, will be migrated on next save"
                );
                return Ok(queue);
            }

            return Err(io_err(std::io::Error::other(
                "Failed to deserialize queue state",
            )));
        }
        Ok(QueueState::new(default_config))
    }

    /// Deserialize queue state from a versioned snapshot.
    fn deserialize_versioned_queue_state(
        versioned: &VersionedSnapshot,
    ) -> Result<QueueState, StorageError<NodeId>> {
        if !versioned.is_compatible() {
            let err = SnapshotError::UnsupportedVersion {
                found: versioned.version,
                max_supported: SNAPSHOT_VERSION,
            };
            return Err(io_err(std::io::Error::other(err.to_string())));
        }

        // Currently only version 1 exists, so no migration needed
        // When version 2 is added, add migration logic here:
        // if versioned.version == 1 {
        //     let v1_state: QueueStateV1 = bincode::deserialize(&versioned.data)?;
        //     return Ok(v1_state.migrate_to_v2());
        // }

        let queue: QueueState = bincode::deserialize(&versioned.data).map_err(io_err)?;
        Ok(queue)
    }

    /// Apply a command to the queue state machine.
    fn apply_command(&self, cmd: &Command) -> Response {
        let mut queue = self.queue_state.write();

        match cmd {
            Command::Enqueue { message } => match queue.enqueue(message.clone()) {
                Ok(seq) => Response::Enqueued { sequence_id: seq },
                Err(QueueError::Duplicate) => Response::Duplicate,
                Err(QueueError::Full) => Response::QueueFull,
                Err(e) => Response::Error(e.to_string()),
            },
            Command::Ack { sequence_id } => match queue.ack(*sequence_id) {
                Ok(()) => Response::Ok,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(e) => Response::Error(e.to_string()),
            },
            Command::Nack { sequence_id, error } => match queue.nack(*sequence_id, error.clone()) {
                Ok(true) => Response::DeadLettered,
                Ok(false) => Response::Ok,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(e) => Response::Error(e.to_string()),
            },
            Command::UpdateTime { time_secs } => {
                queue.set_current_time(*time_secs);
                Response::Ok
            }
            Command::UpdateLastSeen { timestamp_ms } => {
                queue.set_last_seen_timestamp(*timestamp_ms);
                Response::Ok
            }
            Command::RetryDeadLetter { index } => match queue.retry_dead_letter(*index) {
                Ok(seq) => Response::Enqueued { sequence_id: seq },
                Err(QueueError::NotFound) => Response::NotFound,
                Err(e) => Response::Error(e.to_string()),
            },
            Command::ForceDeadLetter {
                sequence_id,
                reason,
            } => match queue.force_dead_letter(*sequence_id, reason.clone()) {
                Ok(()) => Response::DeadLettered,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(e) => Response::Error(e.to_string()),
            },
            Command::ReportCapabilities {
                node_id,
                max_snapshot_version,
            } => {
                queue.report_capabilities(
                    *node_id,
                    crate::queue::NodeCapabilities {
                        max_snapshot_version: *max_snapshot_version,
                    },
                );
                Response::Ok
            }
            Command::EnqueueBatch { messages } => {
                let results: Vec<BatchItemResult> = messages
                    .iter()
                    .map(|message| match queue.enqueue(message.clone()) {
                        Ok(seq) => BatchItemResult::Enqueued { sequence_id: seq },
                        Err(QueueError::Duplicate) => BatchItemResult::Duplicate,
                        Err(QueueError::Full) => BatchItemResult::QueueFull,
                        Err(e) => BatchItemResult::Error(e.to_string()),
                    })
                    .collect();
                Response::BatchResult { results }
            }
            Command::AckBatch { sequence_ids } => {
                let mut acked = 0;
                for seq_id in sequence_ids {
                    if queue.ack(*seq_id).is_ok() {
                        acked += 1;
                    }
                }
                Response::AckBatchResult { acked }
            }
            Command::ClearDedupCache => {
                queue.clear_dedup_cache();
                Response::Ok
            }

            // --- In-flight message handling for exactly-once delivery ---

            Command::MarkInFlight {
                sequence_id,
                leader_id,
                leader_term,
            } => match queue.mark_in_flight(*sequence_id, *leader_id, *leader_term) {
                Ok(()) => Response::Ok,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(_) => Response::InvalidStateTransition,
            },

            Command::MarkInDoubt {
                sequence_id,
                previous_leader,
                previous_term,
            } => match queue.mark_in_doubt(*sequence_id, *previous_leader, *previous_term) {
                Ok(()) => Response::Ok,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(_) => Response::InvalidStateTransition,
            },

            Command::ForwardedAck {
                sequence_id,
                original_leader,
                original_term,
            } => match queue.forwarded_ack(*sequence_id, *original_leader, *original_term) {
                Ok(()) => Response::Ok,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(_) => Response::StaleForward,
            },

            Command::ForwardedNack {
                sequence_id,
                original_leader,
                original_term,
                error,
            } => {
                match queue.forwarded_nack(*sequence_id, *original_leader, *original_term, error.clone())
                {
                    Ok(true) => Response::DeadLettered,
                    Ok(false) => Response::Ok,
                    Err(QueueError::NotFound) => Response::NotFound,
                    Err(_) => Response::StaleForward,
                }
            }

            Command::AmbiguousTimeout { sequence_id } => match queue.timeout_in_doubt(*sequence_id) {
                Ok(()) => Response::DeadLettered,
                Err(QueueError::NotFound) => Response::NotFound,
                Err(_) => Response::InvalidStateTransition,
            },

            // Unknown commands from newer versions are treated as no-ops
            Command::Unknown => Response::Ok,
        }
    }

    /// Persist the queue state to the database using versioned format.
    fn persist_queue_state(&self) -> Result<(), StorageError<NodeId>> {
        let queue = self.queue_state.read();
        let queue_data = bincode::serialize(&*queue).map_err(write_err)?;
        let versioned = VersionedSnapshot::new(queue_data);
        let data = bincode::serialize(&versioned).map_err(write_err)?;
        self.db
            .put_cf(self.cf(), KEY_QUEUE_STATE, data)
            .map_err(write_err)?;
        Ok(())
    }

    /// Get a read guard to the queue state.
    pub fn queue(&self) -> parking_lot::RwLockReadGuard<'_, QueueState> {
        self.queue_state.read()
    }

    /// Get the queue state for external access.
    pub fn queue_state(&self) -> Arc<RwLock<QueueState>> {
        self.queue_state.clone()
    }
}

/// Helper to convert IO errors to StorageError.
fn io_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::read(&e),
    }
}

/// Helper to convert write errors to StorageError.
fn write_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> StorageError<NodeId> {
    StorageError::IO {
        source: StorageIOError::write(&e),
    }
}

impl RaftLogReader<TypeConfig> for RocksRaftStorage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, StorageError<NodeId>> {
        let cache = self.state.log_cache.read().await;
        Ok(cache.range(range).map(|(_, e)| e.clone()).collect())
    }
}

impl RaftStorage<TypeConfig> for RocksRaftStorage {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), StorageError<NodeId>> {
        let data = bincode::serialize(vote).map_err(write_err)?;
        self.db
            .put_cf_opt(self.cf(), KEY_VOTE, data, &Self::write_options())
            .map_err(write_err)?;
        *self.state.vote.write().await = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, StorageError<NodeId>> {
        Ok(*self.state.vote.read().await)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId>,
    ) -> Result<(), StorageError<NodeId>> {
        if let Some(ref log_id) = committed {
            let data = bincode::serialize(log_id).map_err(write_err)?;
            self.db
                .put_cf_opt(self.cf(), KEY_COMMITTED, data, &Self::write_options())
                .map_err(write_err)?;
        }
        *self.state.committed.write().await = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, StorageError<NodeId>> {
        Ok(*self.state.committed.read().await)
    }

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let last_purged = *self.state.last_purged.read().await;
        let cache = self.state.log_cache.read().await;
        let last_log_id = cache.last_key_value().map(|(_, e)| *e.get_log_id());

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last_log_id.or(last_purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        Self {
            db: self.db.clone(),
            state: self.state.clone(),
            queue_state: self.queue_state.clone(),
        }
    }

    async fn append_to_log<I>(&mut self, entries: I) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let mut batch = rocksdb::WriteBatch::default();

        // CRITICAL: Acquire last_purged lock BEFORE cache lock to ensure atomicity.
        // get_log_state() reads last_purged first, then cache. If we update cache first,
        // there's a race window where get_log_state sees entries but last_purged is None.
        // By holding last_purged write lock during the entire operation, we ensure
        // get_log_state cannot read an inconsistent state.
        let mut last_purged_guard = self.state.last_purged.write().await;
        let mut cache = self.state.log_cache.write().await;

        // Check if cache is empty before append (this is the first batch of logs)
        let was_empty = cache.is_empty();
        let mut first_entry_log_id: Option<LogId> = None;

        for entry in entries {
            if first_entry_log_id.is_none() {
                first_entry_log_id = Some(*entry.get_log_id());
            }
            let key = Self::log_key(entry.get_log_id().index);
            let data = bincode::serialize(&entry).map_err(write_err)?;
            batch.put_cf(self.cf(), key, data);
            cache.insert(entry.get_log_id().index, entry);
        }

        // If this is the first append to an empty log and entries don't start at index 1,
        // we need to set last_purged to indicate that earlier logs are "handled" (by the
        // leader's snapshot). This prevents OpenRaft from trying to read logs at index 0.
        if let Some(first_log_id) = first_entry_log_id {
            if last_purged_guard.is_none() && first_log_id.index > 1 && was_empty {
                // Set last_purged to one before the first received log
                let implied_purged = LogId::new(*first_log_id.committed_leader_id(), first_log_id.index - 1);
                tracing::info!(
                    first_log_index = first_log_id.index,
                    "Setting implied last_purged to {} (first log received from leader starts at index > 1)",
                    implied_purged.index
                );
                let purged_data = bincode::serialize(&implied_purged).map_err(write_err)?;
                batch.put_cf(self.cf(), KEY_LAST_PURGED, purged_data);
                *last_purged_guard = Some(implied_purged);
            }
        }

        self.db
            .write_opt(batch, &Self::write_options())
            .map_err(write_err)?;
        Ok(())
    }

    async fn delete_conflict_logs_since(
        &mut self,
        log_id: LogId,
    ) -> Result<(), StorageError<NodeId>> {
        let mut cache = self.state.log_cache.write().await;
        let mut batch = rocksdb::WriteBatch::default();

        let to_delete: Vec<u64> = cache.range(log_id.index..).map(|(k, _)| *k).collect();

        for index in to_delete {
            let key = Self::log_key(index);
            batch.delete_cf(self.cf(), key);
            cache.remove(&index);
        }

        self.db.write(batch).map_err(write_err)?;
        Ok(())
    }

    async fn purge_logs_upto(&mut self, log_id: LogId) -> Result<(), StorageError<NodeId>> {
        let mut cache = self.state.log_cache.write().await;
        let mut batch = rocksdb::WriteBatch::default();

        let to_delete: Vec<u64> = cache.range(..=log_id.index).map(|(k, _)| *k).collect();

        for index in to_delete {
            let key = Self::log_key(index);
            batch.delete_cf(self.cf(), key);
            cache.remove(&index);
        }

        // Update last_purged
        let data = bincode::serialize(&log_id).map_err(write_err)?;
        batch.put_cf(self.cf(), KEY_LAST_PURGED, data);

        self.db.write(batch).map_err(write_err)?;
        *self.state.last_purged.write().await = Some(log_id);

        Ok(())
    }

    async fn last_applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembership), StorageError<NodeId>> {
        let last_applied = *self.state.last_applied.read().await;
        let membership = self.state.last_membership.read().await.clone();
        Ok((last_applied, membership))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry],
    ) -> Result<Vec<Response>, StorageError<NodeId>> {
        let start = Instant::now();
        let mut responses = Vec::with_capacity(entries.len());
        let mut last_log_id = None;

        for entry in entries {
            let log_id = *entry.get_log_id();

            let response = match &entry.payload {
                openraft::EntryPayload::Blank => Response::Ok,
                openraft::EntryPayload::Normal(cmd) => self.apply_command(cmd),
                openraft::EntryPayload::Membership(membership) => {
                    let stored = StoredMembership::new(Some(log_id), membership.clone());
                    *self.state.last_membership.write().await = stored.clone();

                    // Persist membership (membership changes are rare and critical)
                    let data = bincode::serialize(&stored).map_err(write_err)?;
                    self.db
                        .put_cf(self.cf(), KEY_LAST_MEMBERSHIP, data)
                        .map_err(write_err)?;

                    Response::Ok
                }
            };

            last_log_id = Some(log_id);
            responses.push(response);
        }

        // Update last_applied in memory only - no disk write per entry.
        // Queue state is recovered via RAFT snapshot replication, not local persistence.
        // (We use ephemeral instance-local storage, not persistent volumes.)
        if let Some(log_id) = last_log_id {
            *self.state.last_applied.write().await = Some(log_id);
        }

        histogram!(resilient_relay_types::metrics::names::STORAGE_APPLY_DURATION_SECONDS)
            .record(start.elapsed().as_secs_f64());

        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        Self {
            db: self.db.clone(),
            state: self.state.clone(),
            queue_state: self.queue_state.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let start = Instant::now();

        // Deserialize snapshot data (queue state) - handle both versioned and legacy formats
        let data = snapshot.into_inner();
        let queue = if let Ok(versioned) = bincode::deserialize::<VersionedSnapshot>(&data) {
            // Versioned format
            Self::deserialize_versioned_queue_state(&versioned)?
        } else if let Ok(queue) = bincode::deserialize::<QueueState>(&data) {
            // Legacy unversioned format (from older nodes)
            tracing::info!("Received legacy unversioned snapshot, will be saved as versioned");
            queue
        } else {
            record_snapshot_operation(values::INSTALL, start.elapsed().as_secs_f64(), false);
            return Err(io_err(std::io::Error::other(
                "Failed to deserialize snapshot",
            )));
        };

        // Update queue state
        *self.queue_state.write() = queue;
        self.persist_queue_state()?;

        // CRITICAL: When installing a snapshot, all logs up to the snapshot's last_log_id
        // are implicitly "purged" - the snapshot contains their cumulative effect.
        // We must update last_purged and clear old logs, otherwise on restart openraft
        // will expect those logs to exist (since last_purged=None means no logs were purged).
        if let Some(log_id) = &meta.last_log_id {
            // Clear log cache for entries up to and including the snapshot's log_id
            {
                let mut cache = self.state.log_cache.write().await;
                let to_remove: Vec<u64> = cache.range(..=log_id.index).map(|(k, _)| *k).collect();
                for index in &to_remove {
                    cache.remove(index);
                }

                // Delete from RocksDB
                let mut batch = rocksdb::WriteBatch::default();
                for index in to_remove {
                    let key = Self::log_key(index);
                    batch.delete_cf(self.cf(), key);
                }
                self.db.write(batch).map_err(write_err)?;
            }

            // Update last_purged to the snapshot's log_id
            let purged_data = bincode::serialize(log_id).map_err(write_err)?;
            self.db
                .put_cf(self.cf(), KEY_LAST_PURGED, purged_data)
                .map_err(write_err)?;
            *self.state.last_purged.write().await = Some(*log_id);

            tracing::info!(
                "Snapshot installed: set last_purged to {:?}, cleared logs up to index {}",
                log_id,
                log_id.index
            );
        }

        // Update state machine metadata
        *self.state.last_applied.write().await = meta.last_log_id;
        if let Some(log_id) = &meta.last_log_id {
            let data = bincode::serialize(log_id).map_err(write_err)?;
            self.db
                .put_cf(self.cf(), KEY_LAST_APPLIED, data)
                .map_err(write_err)?;
        }

        *self.state.last_membership.write().await = meta.last_membership.clone();
        let data = bincode::serialize(&meta.last_membership).map_err(write_err)?;
        self.db
            .put_cf(self.cf(), KEY_LAST_MEMBERSHIP, data)
            .map_err(write_err)?;

        // Save snapshot (always in versioned format)
        let queue_data = bincode::serialize(&*self.queue_state.read()).map_err(write_err)?;
        let versioned = VersionedSnapshot::new(queue_data);
        let snapshot_data = bincode::serialize(&versioned).map_err(write_err)?;
        self.db
            .put_cf(self.cf(), KEY_SNAPSHOT, snapshot_data)
            .map_err(write_err)?;

        let meta_data = bincode::serialize(meta).map_err(write_err)?;
        self.db
            .put_cf(self.cf(), KEY_SNAPSHOT_META, meta_data)
            .map_err(write_err)?;

        record_snapshot_operation(values::INSTALL, start.elapsed().as_secs_f64(), true);

        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, StorageError<NodeId>> {
        // Check if we have snapshot metadata
        let meta_data = match self
            .db
            .get_cf(self.cf(), KEY_SNAPSHOT_META)
            .map_err(io_err)?
        {
            Some(data) => data,
            None => return Ok(None),
        };

        let meta: SnapshotMeta = bincode::deserialize(&meta_data).map_err(io_err)?;

        // Get snapshot data
        let snapshot_data = match self.db.get_cf(self.cf(), KEY_SNAPSHOT).map_err(io_err)? {
            Some(data) => data,
            None => return Ok(None),
        };

        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(snapshot_data)),
        }))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for RocksRaftStorage {
    async fn build_snapshot(&mut self) -> Result<Snapshot, StorageError<NodeId>> {
        let start = Instant::now();
        let last_applied = *self.state.last_applied.read().await;
        let membership = self.state.last_membership.read().await.clone();

        let last_applied = last_applied.unwrap_or_else(default_log_id);

        // Determine effective snapshot version based on cluster capabilities
        let queue = self.queue_state.read();
        let cluster_members: std::collections::BTreeSet<NodeId> =
            membership.membership().nodes().map(|(id, _)| *id).collect();
        let effective_version = queue.effective_snapshot_version(&cluster_members);

        // Serialize queue state with the effective version
        let queue_data = bincode::serialize(&*queue).map_err(write_err)?;
        let versioned = VersionedSnapshot {
            version: effective_version,
            data: queue_data,
        };
        let snapshot_data = bincode::serialize(&versioned).map_err(write_err)?;
        drop(queue); // Release lock before I/O

        // Create snapshot ID (includes version for debugging)
        let snapshot_id = format!(
            "v{}-{}-{}-{}",
            effective_version,
            last_applied.leader_id,
            last_applied.index,
            chrono::Utc::now().timestamp()
        );

        // Save snapshot to database (batch write for efficiency)
        let mut batch = rocksdb::WriteBatch::default();
        batch.put_cf(self.cf(), KEY_SNAPSHOT, &snapshot_data);

        let meta = SnapshotMeta {
            last_log_id: Some(last_applied),
            last_membership: membership,
            snapshot_id,
        };
        let meta_data = bincode::serialize(&meta).map_err(write_err)?;
        batch.put_cf(self.cf(), KEY_SNAPSHOT_META, &meta_data);

        // Persist last_applied during snapshot
        let last_applied_data = bincode::serialize(&last_applied).map_err(write_err)?;
        batch.put_cf(self.cf(), KEY_LAST_APPLIED, &last_applied_data);

        // Persist queue state for consistency with install_snapshot
        let queue_data = bincode::serialize(&*self.queue_state.read()).map_err(write_err)?;
        let versioned = VersionedSnapshot::new(queue_data);
        let queue_versioned_data = bincode::serialize(&versioned).map_err(write_err)?;
        batch.put_cf(self.cf(), KEY_QUEUE_STATE, &queue_versioned_data);

        self.db.write(batch).map_err(write_err)?;

        record_snapshot_operation(values::BUILD, start.elapsed().as_secs_f64(), true);

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(snapshot_data)),
        })
    }
}

impl Clone for RocksRaftStorage {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            state: self.state.clone(),
            queue_state: self.queue_state.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn create_test_storage() -> (TempDir, RocksRaftStorage) {
        let temp_dir = TempDir::new().unwrap();
        let db = RocksRaftStorage::open_db(temp_dir.path()).unwrap();
        let storage = RocksRaftStorage::with_defaults(db).unwrap();
        (temp_dir, storage)
    }

    #[tokio::test]
    async fn test_apply_enqueue_command() {
        let (_dir, storage) = create_test_storage();

        let msg: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: resilient_relay_types::hash::ContentHash::compute("test/type", b"hello").to_vec(),
            source_host: "host-1".to_string(),
        }
        .into();

        let response = storage.apply_command(&Command::Enqueue { message: msg });

        match response {
            Response::Enqueued { sequence_id } => {
                assert_eq!(sequence_id, 1);
            }
            _ => panic!("expected Enqueued response, got {:?}", response),
        }

        assert_eq!(storage.queue().pending_count(), 1);
    }

    #[tokio::test]
    async fn test_apply_duplicate_rejected() {
        let (_dir, storage) = create_test_storage();

        let hash = resilient_relay_types::hash::ContentHash::compute("test/type", b"hello").to_vec();

        let msg1: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash.clone(),
            source_host: "host-1".to_string(),
        }
        .into();

        let msg2: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: hash,
            source_host: "host-2".to_string(), // Different host, same content
        }
        .into();

        // First enqueue succeeds
        let r1 = storage.apply_command(&Command::Enqueue { message: msg1 });
        assert!(r1.is_ok());

        // Second enqueue (duplicate) is rejected
        let r2 = storage.apply_command(&Command::Enqueue { message: msg2 });
        assert!(r2.is_duplicate());
    }

    #[tokio::test]
    async fn test_apply_ack_command() {
        let (_dir, storage) = create_test_storage();

        let msg: SerializableRelayMessage = resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: resilient_relay_types::hash::ContentHash::compute("test/type", b"hello").to_vec(),
            source_host: "host-1".to_string(),
        }
        .into();

        // Enqueue
        let r = storage.apply_command(&Command::Enqueue { message: msg });
        let seq = match r {
            Response::Enqueued { sequence_id } => sequence_id,
            _ => panic!("expected Enqueued"),
        };

        assert_eq!(storage.queue().pending_count(), 1);

        // Ack
        let r = storage.apply_command(&Command::Ack { sequence_id: seq });
        assert!(matches!(r, Response::Ok));

        assert_eq!(storage.queue().pending_count(), 0);
    }

    // ========================================================================
    // Persistence Tests
    // ========================================================================

    /// Helper to create a test message with unique content.
    fn make_test_message(content: &[u8], host: &str) -> SerializableRelayMessage {
        resilient_relay_proto::RelayMessage {
            type_url: "test/type".to_string(),
            payload: None,
            received_at: None,
            source_environment: "test".to_string(),
            content_hash: resilient_relay_types::hash::ContentHash::compute("test/type", content).to_vec(),
            source_host: host.to_string(),
        }
        .into()
    }

    /// Helper to create a LogId.
    fn make_log_id(term: u64, node_id: u64, index: u64) -> LogId {
        LogId::new(openraft::CommittedLeaderId::new(term, node_id), index)
    }

    /// Helper to create a log entry.
    fn make_entry(index: u64, term: u64, cmd: Command) -> Entry {
        Entry {
            log_id: make_log_id(term, 1, index),
            payload: openraft::EntryPayload::Normal(cmd),
        }
    }

    /// Helper to create a blank log entry.
    fn make_blank_entry(index: u64, term: u64) -> Entry {
        Entry {
            log_id: make_log_id(term, 1, index),
            payload: openraft::EntryPayload::Blank,
        }
    }

    #[tokio::test]
    async fn test_vote_persistence() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Vote::new_committed(term, node_id) creates a committed vote
        let vote = Vote::new_committed(5, 2);

        // Save vote and drop storage
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            storage.save_vote(&vote).await.unwrap();

            let read_vote = storage.read_vote().await.unwrap();
            assert_eq!(read_vote, Some(vote));
        }

        // Reopen and verify vote persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let read_vote = storage.read_vote().await.unwrap();
            assert_eq!(read_vote, Some(vote));
        }
    }

    #[tokio::test]
    async fn test_committed_persistence() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let committed = make_log_id(3, 1, 42);

        // Save committed and drop storage
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            storage.save_committed(Some(committed)).await.unwrap();

            let read = storage.read_committed().await.unwrap();
            assert_eq!(read, Some(committed));
        }

        // Reopen and verify committed persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let read = storage.read_committed().await.unwrap();
            assert_eq!(read, Some(committed));
        }
    }

    #[tokio::test]
    async fn test_log_append_and_read() {
        let (_dir, mut storage) = create_test_storage();

        let entries = vec![
            make_blank_entry(1, 1),
            make_blank_entry(2, 1),
            make_blank_entry(3, 2),
        ];

        storage.append_to_log(entries.clone()).await.unwrap();

        // Read all entries
        let read_entries = storage.try_get_log_entries(1..=3).await.unwrap();
        assert_eq!(read_entries.len(), 3);
        assert_eq!(read_entries[0].log_id.index, 1);
        assert_eq!(read_entries[1].log_id.index, 2);
        assert_eq!(read_entries[2].log_id.index, 3);

        // Read subset
        let read_entries = storage.try_get_log_entries(2..=2).await.unwrap();
        assert_eq!(read_entries.len(), 1);
        assert_eq!(read_entries[0].log_id.index, 2);

        // Verify log state
        let log_state = storage.get_log_state().await.unwrap();
        assert_eq!(log_state.last_log_id.unwrap().index, 3);
        assert!(log_state.last_purged_log_id.is_none());
    }

    #[tokio::test]
    async fn test_log_persistence_across_restart() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Append logs and drop storage
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let entries = vec![
                make_blank_entry(1, 1),
                make_blank_entry(2, 1),
                make_blank_entry(3, 2),
            ];
            storage.append_to_log(entries).await.unwrap();
        }

        // Reopen and verify logs persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let read_entries = storage.try_get_log_entries(1..=3).await.unwrap();
            assert_eq!(read_entries.len(), 3);

            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(log_state.last_log_id.unwrap().index, 3);
        }
    }

    #[tokio::test]
    async fn test_log_purge() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let purge_log_id = make_log_id(1, 1, 2);

        // Append and purge logs
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let entries = vec![
                make_blank_entry(1, 1),
                make_blank_entry(2, 1),
                make_blank_entry(3, 2),
                make_blank_entry(4, 2),
            ];
            storage.append_to_log(entries).await.unwrap();

            // Purge up to index 2
            storage.purge_logs_upto(purge_log_id).await.unwrap();

            // Verify only entries 3 and 4 remain
            let remaining = storage.try_get_log_entries(1..=4).await.unwrap();
            assert_eq!(remaining.len(), 2);
            assert_eq!(remaining[0].log_id.index, 3);
            assert_eq!(remaining[1].log_id.index, 4);

            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(log_state.last_purged_log_id, Some(purge_log_id));
        }

        // Reopen and verify purge persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let remaining = storage.try_get_log_entries(1..=4).await.unwrap();
            assert_eq!(remaining.len(), 2);

            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(log_state.last_purged_log_id, Some(purge_log_id));
            assert_eq!(log_state.last_log_id.unwrap().index, 4);
        }
    }

    #[tokio::test]
    async fn test_delete_conflict_logs() {
        let (_dir, mut storage) = create_test_storage();

        let entries = vec![
            make_blank_entry(1, 1),
            make_blank_entry(2, 1),
            make_blank_entry(3, 1),
            make_blank_entry(4, 1),
        ];
        storage.append_to_log(entries).await.unwrap();

        // Delete logs from index 3 onwards (simulating conflict resolution)
        let conflict_log_id = make_log_id(1, 1, 3);
        storage
            .delete_conflict_logs_since(conflict_log_id)
            .await
            .unwrap();

        // Verify only entries 1 and 2 remain
        let remaining = storage.try_get_log_entries(1..=4).await.unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].log_id.index, 1);
        assert_eq!(remaining[1].log_id.index, 2);

        let log_state = storage.get_log_state().await.unwrap();
        assert_eq!(log_state.last_log_id.unwrap().index, 2);
    }

    #[tokio::test]
    async fn test_apply_to_state_machine() {
        // Note: Queue state is NOT persisted on apply - recovery is via RAFT snapshots.
        // This test only verifies in-memory state machine behavior.
        let (_dir, mut storage) = create_test_storage();

        let msg = make_test_message(b"test-content", "host-1");
        let entries = vec![make_entry(1, 1, Command::Enqueue { message: msg })];

        let responses = storage.apply_to_state_machine(&entries).await.unwrap();
        assert_eq!(responses.len(), 1);
        assert!(responses[0].is_ok());

        // Verify queue state in memory
        assert_eq!(storage.queue().pending_count(), 1);

        // Verify last_applied updated in memory
        let (last_applied, _) = storage.last_applied_state().await.unwrap();
        assert_eq!(last_applied.unwrap().index, 1);
    }

    #[tokio::test]
    async fn test_snapshot_build_and_install() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let snapshot_data: Vec<u8>;
        let snapshot_meta: SnapshotMeta;

        // Build a snapshot with queue state
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Add some queue state
            let msg1 = make_test_message(b"message-1", "host-1");
            let msg2 = make_test_message(b"message-2", "host-1");
            let entries = vec![
                make_entry(1, 1, Command::Enqueue { message: msg1 }),
                make_entry(2, 1, Command::Enqueue { message: msg2 }),
            ];
            storage.apply_to_state_machine(&entries).await.unwrap();

            assert_eq!(storage.queue().pending_count(), 2);

            // Build snapshot
            let snapshot = storage.build_snapshot().await.unwrap();
            snapshot_meta = snapshot.meta.clone();
            snapshot_data = snapshot.snapshot.into_inner();

            assert!(snapshot_meta.last_log_id.is_some());
            assert_eq!(snapshot_meta.last_log_id.unwrap().index, 2);
        }

        // Install snapshot into a fresh storage
        {
            let fresh_dir = TempDir::new().unwrap();
            let db = RocksRaftStorage::open_db(fresh_dir.path()).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Verify fresh storage is empty
            assert_eq!(storage.queue().pending_count(), 0);

            // Install the snapshot
            storage
                .install_snapshot(&snapshot_meta, Box::new(Cursor::new(snapshot_data.clone())))
                .await
                .unwrap();

            // Verify queue state restored
            assert_eq!(storage.queue().pending_count(), 2);

            // Verify metadata restored
            let (last_applied, _) = storage.last_applied_state().await.unwrap();
            assert_eq!(last_applied.unwrap().index, 2);
        }
    }

    #[tokio::test]
    async fn test_get_current_snapshot() {
        let (_dir, mut storage) = create_test_storage();

        // Initially no snapshot
        let snapshot = storage.get_current_snapshot().await.unwrap();
        assert!(snapshot.is_none());

        // Add state and build snapshot
        let msg = make_test_message(b"test", "host");
        let entries = vec![make_entry(1, 1, Command::Enqueue { message: msg })];
        storage.apply_to_state_machine(&entries).await.unwrap();
        storage.build_snapshot().await.unwrap();

        // Now we should have a snapshot
        let snapshot = storage.get_current_snapshot().await.unwrap();
        assert!(snapshot.is_some());

        let snapshot = snapshot.unwrap();
        assert_eq!(snapshot.meta.last_log_id.unwrap().index, 1);
    }

    #[tokio::test]
    async fn test_snapshot_persistence_across_restart() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Build snapshot and drop storage
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let msg = make_test_message(b"snapshot-test", "host");
            let entries = vec![make_entry(1, 1, Command::Enqueue { message: msg })];
            storage.apply_to_state_machine(&entries).await.unwrap();
            storage.build_snapshot().await.unwrap();
        }

        // Reopen and verify snapshot persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let snapshot = storage.get_current_snapshot().await.unwrap();
            assert!(snapshot.is_some());

            let snapshot = snapshot.unwrap();
            assert_eq!(snapshot.meta.last_log_id.unwrap().index, 1);
        }
    }

    #[tokio::test]
    async fn test_full_recovery_scenario() {
        // Note: Queue state recovery requires a snapshot. Without a snapshot,
        // only RAFT metadata (vote, committed, logs) persists locally.
        // In production, recovery happens via RAFT snapshot replication from peers.
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let vote = Vote::new_committed(10, 3);
        let committed = make_log_id(10, 1, 5);

        // Set up full state
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Save vote
            storage.save_vote(&vote).await.unwrap();

            // Save committed
            storage.save_committed(Some(committed)).await.unwrap();

            // Create entries for both log and state machine
            let msg1 = make_test_message(b"recovery-test-1", "host");
            let msg2 = make_test_message(b"recovery-test-2", "host");
            let entries = vec![
                make_blank_entry(1, 1),
                make_blank_entry(2, 1),
                make_blank_entry(3, 2),
                make_entry(4, 2, Command::Enqueue { message: msg1 }),
                make_entry(5, 2, Command::Enqueue { message: msg2 }),
            ];

            // Append all to log
            storage.append_to_log(entries.clone()).await.unwrap();

            // Apply entries 4 and 5 to state machine
            storage.apply_to_state_machine(&entries[3..]).await.unwrap();

            // Build snapshot to persist queue state (this is how recovery works)
            storage.build_snapshot().await.unwrap();

            // Purge old logs (1 and 2)
            let purge_id = make_log_id(1, 1, 2);
            storage.purge_logs_upto(purge_id).await.unwrap();
        }

        // Full recovery - reopen and verify everything
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Verify vote
            let read_vote = storage.read_vote().await.unwrap();
            assert_eq!(read_vote, Some(vote));

            // Verify committed
            let read_committed = storage.read_committed().await.unwrap();
            assert_eq!(read_committed, Some(committed));

            // Verify log state (entries 3, 4, 5 should remain after purge)
            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(log_state.last_purged_log_id.unwrap().index, 2);
            assert_eq!(log_state.last_log_id.unwrap().index, 5);

            // Verify remaining logs
            let logs = storage.try_get_log_entries(1..=5).await.unwrap();
            assert_eq!(logs.len(), 3); // entries 3, 4, 5

            // Verify queue state recovered from snapshot
            assert_eq!(storage.queue().pending_count(), 2);

            // Verify last applied recovered from snapshot
            let (last_applied, _) = storage.last_applied_state().await.unwrap();
            assert_eq!(last_applied.unwrap().index, 5);
        }
    }

    #[tokio::test]
    async fn test_membership_persistence() {
        use openraft::Membership;

        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let membership = Membership::new(vec![btreeset! {1u64, 2, 3}], None);
        let log_id = make_log_id(1, 1, 1);

        // Apply membership change
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let entry = Entry {
                log_id,
                payload: openraft::EntryPayload::Membership(membership.clone()),
            };

            storage.apply_to_state_machine(&[entry]).await.unwrap();

            let (_, stored_membership) = storage.last_applied_state().await.unwrap();
            let voter_ids: Vec<u64> = stored_membership.membership().voter_ids().collect();
            assert_eq!(voter_ids, vec![1, 2, 3]);
        }

        // Verify persisted
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let (_, stored_membership) = storage.last_applied_state().await.unwrap();
            let voter_ids: Vec<u64> = stored_membership.membership().voter_ids().collect();
            assert_eq!(voter_ids, vec![1, 2, 3]);
        }
    }

    #[tokio::test]
    async fn test_versioned_snapshot_format() {
        let (_dir, mut storage) = create_test_storage();

        // Add state
        let msg = make_test_message(b"version-test", "host");
        let entries = vec![make_entry(1, 1, Command::Enqueue { message: msg })];
        storage.apply_to_state_machine(&entries).await.unwrap();

        // Build snapshot
        let snapshot = storage.build_snapshot().await.unwrap();
        let data = snapshot.snapshot.into_inner();

        // Verify it's in versioned format
        let versioned: VersionedSnapshot = bincode::deserialize(&data).unwrap();
        assert_eq!(versioned.version, SNAPSHOT_VERSION);
        assert!(versioned.is_compatible());

        // Verify inner data is valid queue state
        let queue: QueueState = bincode::deserialize(&versioned.data).unwrap();
        assert_eq!(queue.pending_count(), 1);
    }

    #[tokio::test]
    async fn test_legacy_snapshot_migration() {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Manually write legacy (unversioned) queue state directly to DB
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let cf = db.cf_handle(RocksRaftStorage::CF_RAFT).unwrap();

            // Create a queue state and serialize WITHOUT versioning
            let mut queue = QueueState::new(QueueConfig::default());
            let msg = make_test_message(b"legacy-data", "host");
            queue.enqueue(msg).unwrap();

            let legacy_data = bincode::serialize(&queue).unwrap();
            db.put_cf(cf, KEY_QUEUE_STATE, legacy_data).unwrap();
        }

        // Reopen - should load legacy format and migrate
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Verify data loaded correctly
            assert_eq!(storage.queue().pending_count(), 1);
        }
    }

    #[tokio::test]
    async fn test_queue_state_versioned_persistence() {
        // Queue state is persisted via snapshots, not on every apply
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Apply command and build snapshot to persist
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            let msg = make_test_message(b"versioned-persist", "host");
            let entries = vec![make_entry(1, 1, Command::Enqueue { message: msg })];
            storage.apply_to_state_machine(&entries).await.unwrap();

            // Build snapshot to persist queue state
            storage.build_snapshot().await.unwrap();
        }

        // Verify stored in versioned format
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let cf = db.cf_handle(RocksRaftStorage::CF_RAFT).unwrap();

            let data = db.get_cf(cf, KEY_QUEUE_STATE).unwrap().unwrap();

            // Should be versioned
            let versioned: VersionedSnapshot = bincode::deserialize(&data).unwrap();
            assert_eq!(versioned.version, SNAPSHOT_VERSION);
        }
    }

    #[tokio::test]
    async fn test_empty_log_state() {
        let (_dir, mut storage) = create_test_storage();

        let log_state = storage.get_log_state().await.unwrap();
        assert!(log_state.last_log_id.is_none());
        assert!(log_state.last_purged_log_id.is_none());
    }

    #[tokio::test]
    async fn test_log_reader_isolation() {
        let (_dir, mut storage) = create_test_storage();

        // Append initial entries
        let entries = vec![make_blank_entry(1, 1), make_blank_entry(2, 1)];
        storage.append_to_log(entries).await.unwrap();

        // Get a log reader
        let mut reader = storage.get_log_reader().await;

        // Append more entries to original storage
        let more_entries = vec![make_blank_entry(3, 1)];
        storage.append_to_log(more_entries).await.unwrap();

        // Reader should see all entries (shares the same Arc)
        let read_entries = reader.try_get_log_entries(1..=3).await.unwrap();
        assert_eq!(read_entries.len(), 3);
    }

    #[tokio::test]
    async fn test_install_snapshot_sets_last_purged() {
        // Regression test: When a snapshot is installed, last_purged must be set
        // to the snapshot's last_log_id. Otherwise, on restart openraft will expect
        // logs [0..last_applied] to exist (since last_purged=None means no purge),
        // but those logs were never replicated (the node caught up via snapshot).
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        let snapshot_log_id = make_log_id(5, 1, 100);

        // Install a snapshot into fresh storage (simulating a follower catching up)
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Create snapshot data
            let queue = QueueState::new(QueueConfig::default());
            let queue_data = bincode::serialize(&queue).unwrap();
            let versioned = VersionedSnapshot::new(queue_data);
            let snapshot_data = bincode::serialize(&versioned).unwrap();

            let membership = openraft::Membership::new(vec![btreeset! {1u64, 2, 3}], None);
            let meta = SnapshotMeta {
                last_log_id: Some(snapshot_log_id),
                last_membership: StoredMembership::new(Some(snapshot_log_id), membership),
                snapshot_id: "test-snapshot".to_string(),
            };

            storage
                .install_snapshot(&meta, Box::new(Cursor::new(snapshot_data)))
                .await
                .unwrap();

            // Verify last_purged is set to the snapshot's log_id
            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(
                log_state.last_purged_log_id,
                Some(snapshot_log_id),
                "last_purged must be set after snapshot installation"
            );
        }

        // Reopen storage - this should NOT fail
        // Before the fix, this would fail with:
        // "LogIndex(X) violates: try to get log at index X but got None"
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Verify state is consistent after restart
            let log_state = storage.get_log_state().await.unwrap();
            assert_eq!(
                log_state.last_purged_log_id,
                Some(snapshot_log_id),
                "last_purged must persist across restart"
            );
            assert_eq!(
                log_state.last_log_id,
                Some(snapshot_log_id),
                "last_log_id should equal last_purged when no new logs exist"
            );
        }
    }

    #[tokio::test]
    async fn test_inconsistent_state_wipes_storage() {
        // Regression test: If last_purged=None but logs start at index > 1,
        // the storage is in an inconsistent state (likely due to crash with sync=false
        // losing the last_purged write). Storage should detect this and wipe itself,
        // returning fresh empty state that will be filled via snapshot from leader.
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().to_path_buf();

        // Create inconsistent state: logs starting at index 1000 but no last_purged
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let cf = db.cf_handle(RocksRaftStorage::CF_RAFT).unwrap();

            // Write logs starting at index 1000 (simulating logs that survived crash)
            for i in 1000..1005 {
                let entry = make_blank_entry(i, 1);
                let key = RocksRaftStorage::log_key(i);
                let data = bincode::serialize(&entry).unwrap();
                db.put_cf(cf, key, data).unwrap();
            }

            // Explicitly do NOT write last_purged (simulating lost write due to crash)
            // This creates the inconsistent state: logs at 1000+ but last_purged=None
        }

        // Reopen storage - it should detect inconsistency and wipe
        {
            let db = RocksRaftStorage::open_db(&path).unwrap();
            let mut storage = RocksRaftStorage::with_defaults(db).unwrap();

            // Storage should be empty after wipe (not starting at index 1000)
            let log_state = storage.get_log_state().await.unwrap();
            assert!(
                log_state.last_purged_log_id.is_none(),
                "last_purged should be None after wipe"
            );
            assert!(
                log_state.last_log_id.is_none(),
                "last_log_id should be None after wipe (logs were wiped)"
            );

            // Verify no logs exist
            let logs = storage.try_get_log_entries(0..10000).await.unwrap();
            assert!(logs.is_empty(), "All logs should be wiped");
        }
    }

    // Helper macro for BTreeSet creation
    macro_rules! btreeset {
        ($($x:expr),+ $(,)?) => {
            {
                let mut set = std::collections::BTreeSet::new();
                $(set.insert($x);)+
                set
            }
        };
    }
    use btreeset;
}
