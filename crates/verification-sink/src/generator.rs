//! Message generator for verification testing.
//!
//! Generates batches of messages deterministically based on run_id and batch_id.
//! No persistence - batches are regenerated on-demand since generation is deterministic.

use bytes::Bytes;
use resilient_relay_core::ContentHash;
use resilient_relay_proto::relay::InjectedMessage;
use rand::{Rng, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;
use tracing::debug;

/// Errors that can occur during message generation.
#[derive(Error, Debug)]
pub enum GeneratorError {
    #[error("Generation error: {0}")]
    Generation(String),
}

/// Configuration for message generation.
#[derive(Debug, Clone)]
pub struct GeneratorConfig {
    /// Total number of messages to generate.
    pub total_messages: u64,
    /// Number of messages per batch.
    pub batch_size: usize,
    /// Base seed for deterministic generation (combined with run_id).
    pub base_seed: u64,
    /// Unique identifier for this test run.
    pub run_id: String,
    /// Number of batches to generate ahead of consumption (unused in memory-only mode).
    pub pipeline_ahead: u64,
}

impl Default for GeneratorConfig {
    fn default() -> Self {
        Self {
            total_messages: 10_000_000,
            batch_size: 10_000,
            base_seed: 0xDEADBEEF,
            run_id: String::new(),
            pipeline_ahead: 5,
        }
    }
}

/// A batch of generated messages ready for injection.
#[derive(Debug, Clone)]
pub struct MessageBatch {
    pub batch_id: u64,
    pub messages: Vec<GeneratedMessage>,
}

/// A single generated message.
#[derive(Debug, Clone)]
pub struct GeneratedMessage {
    pub batch_id: u64,
    pub batch_sequence: u64,
    pub global_sequence: u64,
    pub payload: Bytes,
    pub content_hash: ContentHash,
    pub type_url: String,
}

impl GeneratedMessage {
    /// Convert to proto message for injection.
    pub fn to_proto(&self) -> InjectedMessage {
        InjectedMessage {
            batch_id: self.batch_id,
            batch_sequence: self.batch_sequence,
            payload: self.payload.to_vec(),
            content_hash: self.content_hash.to_vec(),
            type_url: self.type_url.clone(),
        }
    }
}

/// In-memory message generator. Generates batches deterministically on-demand.
/// No persistence needed since generation is deterministic and repeatable.
pub struct Generator {
    config: GeneratorConfig,
    total_batches: u64,
    /// Number of batches generated so far (for progress tracking only).
    batches_generated: AtomicU64,
}

impl Generator {
    /// Create a new generator (no disk I/O).
    pub fn new(config: GeneratorConfig) -> Self {
        let total_batches = config.total_messages.div_ceil(config.batch_size as u64);

        debug!(
            "Created generator: run_id={}, total_messages={}, batch_size={}, total_batches={}",
            config.run_id, config.total_messages, config.batch_size, total_batches
        );

        Self {
            config,
            total_batches,
            batches_generated: AtomicU64::new(0),
        }
    }

    /// Check how many batches have been generated (for progress tracking).
    pub fn batches_generated(&self) -> u64 {
        self.batches_generated.load(Ordering::SeqCst)
    }

    /// Check if a specific batch has been generated (always true since we generate on-demand).
    pub fn is_batch_generated(&self, batch_id: u64) -> bool {
        batch_id < self.total_batches
    }

    /// Generate a batch and mark it as generated (for progress tracking).
    pub fn generate_batch(&self, batch_id: u64) -> Result<(), GeneratorError> {
        if batch_id >= self.total_batches {
            return Err(GeneratorError::Generation(format!(
                "batch_id {} >= total_batches {}",
                batch_id, self.total_batches
            )));
        }
        self.batches_generated.fetch_max(batch_id + 1, Ordering::SeqCst);
        Ok(())
    }

    /// Derive a unique seed for a specific batch.
    fn derive_batch_seed(&self, batch_id: u64) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        self.config.base_seed.hash(&mut hasher);
        self.config.run_id.hash(&mut hasher);
        batch_id.hash(&mut hasher);
        hasher.finish()
    }

    /// Generate a batch of messages on-demand.
    pub fn load_batch(&self, batch_id: u64) -> Result<MessageBatch, GeneratorError> {
        if batch_id >= self.total_batches {
            return Err(GeneratorError::Generation(format!(
                "batch_id {} >= total_batches {}",
                batch_id, self.total_batches
            )));
        }

        let batch_seed = self.derive_batch_seed(batch_id);
        let mut rng = rand::rngs::StdRng::seed_from_u64(batch_seed);

        let batch_start = batch_id * self.config.batch_size as u64;
        let batch_end = (batch_start + self.config.batch_size as u64).min(self.config.total_messages);

        let mut messages = Vec::with_capacity((batch_end - batch_start) as usize);

        for batch_seq in 0..(batch_end - batch_start) {
            let global_seq = batch_start + batch_seq;
            let msg = self.generate_message(&mut rng, batch_id, batch_seq, global_seq);
            messages.push(msg);
        }

        self.batches_generated.fetch_max(batch_id + 1, Ordering::SeqCst);

        Ok(MessageBatch { batch_id, messages })
    }

    /// Generate a single message deterministically.
    fn generate_message(
        &self,
        rng: &mut impl Rng,
        batch_id: u64,
        batch_seq: u64,
        global_seq: u64,
    ) -> GeneratedMessage {
        // Generate random payload size (1KB to 10KB)
        let payload_size = rng.random_range(1024..10240);

        // Generate deterministic content based on run_id and sequence
        let content = format!(
            "Verification message run={} seq={} batch={}",
            self.config.run_id, global_seq, batch_id
        );

        // Create TestMessage with run_id in the ID for uniqueness
        let test_msg = resilient_relay_proto::TestMessage {
            id: format!("verify-{}-{:016x}", self.config.run_id, global_seq),
            content,
            sequence: global_seq as i64,
            created_at: Some(prost_types::Timestamp {
                seconds: 1704067200 + (global_seq as i64),
                nanos: 0,
            }),
        };

        // Serialize
        let mut payload = Vec::with_capacity(payload_size);
        prost::Message::encode(&test_msg, &mut payload).expect("encoding should not fail");

        // Pad to desired size if needed
        if payload.len() < payload_size {
            payload.resize(payload_size, 0);
        }

        let type_url = "type.googleapis.com/resilient_relay.TestMessage".to_string();
        let content_hash = ContentHash::compute(&type_url, &payload);

        GeneratedMessage {
            batch_id,
            batch_sequence: batch_seq,
            global_sequence: global_seq,
            payload: Bytes::from(payload),
            content_hash,
            type_url,
        }
    }

    /// No-op cleanup since we don't persist anything.
    #[allow(dead_code)]
    pub fn cleanup(&self) -> Result<(), GeneratorError> {
        debug!("Cleanup called (no-op for in-memory generator)");
        Ok(())
    }

    /// No-op cleanup since we don't persist anything.
    #[allow(dead_code)]
    pub fn cleanup_other_run(&self, _run_id: &str) -> Result<(), GeneratorError> {
        debug!("Cleanup other run called (no-op for in-memory generator)");
        Ok(())
    }

    /// Get total number of batches.
    pub fn total_batches(&self) -> u64 {
        self.total_batches
    }

    /// Get batch size.
    pub fn batch_size(&self) -> usize {
        self.config.batch_size
    }

    /// Get the run ID.
    pub fn run_id(&self) -> &str {
        &self.config.run_id
    }

    /// Get pipeline ahead count.
    pub fn pipeline_ahead(&self) -> u64 {
        self.config.pipeline_ahead
    }
}
