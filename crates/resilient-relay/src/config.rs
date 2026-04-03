//! Configuration file parsing for the relay node.
//!
//! Configuration is loaded from a YAML file, typically mounted from a ConfigMap.
//!
//! # Example Configuration
//!
//! ```yaml
//! node_id: 1
//!
//! raft:
//!   addr: "0.0.0.0:9000"
//!   advertise: "http://relay-0.relay:9000"
//!   peers:
//!     - id: 2
//!       addr: "http://relay-1.relay:9000"
//!
//! local_buffer:
//!   max_messages: 10000000
//!   buffer_type: disk
//!   drain_interval_ms: 5
//!   drain_batch_size: 500
//!   drain_batch_bytes: 1048576
//!
//! raft_queue:
//!   max_pending_bytes: 536870912
//!   max_retries: 3
//!   dedup_window_secs: 3600
//!   max_dedup_entries: 1000000
//!
//! sink:
//!   target: "http://upstream-service:8080"
//!   adaptive_batching: true
//!   target_batch_bytes: 1048576
//!   max_batch_count: 1000
//!
//! source:
//!   environment: "prod-east-1"
//!
//! health:
//!   addr: "0.0.0.0:8081"
//!
//! metrics:
//!   enabled: true
//!   addr: "0.0.0.0:9090"
//!
//! data_dir: "/var/lib/relay"
//! log_level: "info"
//! ```

use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Root configuration structure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// This node's unique ID in the cluster.
    /// If not specified, a unique ID will be derived from hostname.
    pub node_id: Option<u64>,

    /// Raft consensus configuration.
    #[serde(default)]
    pub raft: RaftConfig,

    /// Local buffer configuration (before RAFT).
    #[serde(default)]
    pub local_buffer: LocalBufferConfig,

    /// RAFT queue configuration.
    #[serde(default)]
    pub raft_queue: RaftQueueConfig,

    /// Sink configuration (relay to downstream).
    #[serde(default)]
    pub sink: SinkConfig,

    /// Message source configuration.
    #[serde(default)]
    pub source: SourceConfig,

    /// Health check server configuration.
    #[serde(default)]
    pub health: HealthConfig,

    /// Prometheus metrics configuration.
    #[serde(default)]
    pub metrics: MetricsConfig,

    /// Path to the data directory for persistent storage.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,

    /// Log level (trace, debug, info, warn, error).
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            node_id: None,
            raft: RaftConfig::default(),
            local_buffer: LocalBufferConfig::default(),
            raft_queue: RaftQueueConfig::default(),
            sink: SinkConfig::default(),
            source: SourceConfig::default(),
            health: HealthConfig::default(),
            metrics: MetricsConfig::default(),
            data_dir: default_data_dir(),
            log_level: default_log_level(),
        }
    }
}

/// Raft consensus configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftConfig {
    /// Address to bind the Raft RPC server.
    #[serde(default = "default_raft_addr")]
    pub addr: SocketAddr,

    /// Address to advertise for Raft RPCs.
    /// If not set, defaults to `http://{addr}`.
    pub advertise: Option<String>,

    /// Peer nodes in the cluster.
    #[serde(default)]
    pub peers: Vec<PeerConfig>,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            addr: default_raft_addr(),
            advertise: None,
            peers: Vec::new(),
        }
    }
}

/// Configuration for a peer node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    /// Peer's node ID.
    pub id: u64,

    /// Peer's Raft RPC address.
    pub addr: String,
}

/// Local buffer configuration (before RAFT).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalBufferConfig {
    /// Maximum messages to buffer locally per node (ring buffer).
    #[serde(default = "default_local_buffer_max_messages")]
    pub max_messages: usize,

    /// Buffer type: "memory" or "disk".
    #[serde(default = "default_buffer_type")]
    pub buffer_type: String,

    /// Path for disk buffer storage (only used when buffer_type is "disk").
    pub buffer_path: Option<PathBuf>,

    /// Interval for draining local buffer to RAFT (milliseconds).
    #[serde(default = "default_drain_interval_ms")]
    pub drain_interval_ms: u64,

    /// Maximum messages to drain per batch.
    #[serde(default = "default_drain_batch_size")]
    pub drain_batch_size: usize,

    /// Target batch size in bytes for drain batches.
    #[serde(default = "default_drain_batch_bytes")]
    pub drain_batch_bytes: usize,
}

impl Default for LocalBufferConfig {
    fn default() -> Self {
        Self {
            max_messages: default_local_buffer_max_messages(),
            buffer_type: default_buffer_type(),
            buffer_path: None,
            drain_interval_ms: default_drain_interval_ms(),
            drain_batch_size: default_drain_batch_size(),
            drain_batch_bytes: default_drain_batch_bytes(),
        }
    }
}

fn default_local_buffer_max_messages() -> usize {
    10_000_000
}

fn default_buffer_type() -> String {
    "disk".to_string()
}

fn default_drain_interval_ms() -> u64 {
    5
}

fn default_drain_batch_size() -> usize {
    500
}

fn default_drain_batch_bytes() -> usize {
    1024 * 1024 // 1 MB
}

/// RAFT queue configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftQueueConfig {
    /// Maximum bytes of pending messages (deterministic memory bound).
    #[serde(default = "default_max_pending_bytes")]
    pub max_pending_bytes: usize,

    /// Maximum retry attempts before dead-lettering.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,

    /// How long to keep dedup hashes (seconds).
    #[serde(default = "default_dedup_window_secs")]
    pub dedup_window_secs: u64,

    /// Maximum size of the dedup set.
    #[serde(default = "default_max_dedup_entries")]
    pub max_dedup_entries: usize,

    /// How long to wait for a partitioned leader to rejoin (seconds).
    #[serde(default = "default_in_doubt_timeout_secs")]
    pub in_doubt_timeout_secs: u64,
}

impl Default for RaftQueueConfig {
    fn default() -> Self {
        Self {
            max_pending_bytes: default_max_pending_bytes(),
            max_retries: default_max_retries(),
            dedup_window_secs: default_dedup_window_secs(),
            max_dedup_entries: default_max_dedup_entries(),
            in_doubt_timeout_secs: default_in_doubt_timeout_secs(),
        }
    }
}

fn default_max_pending_bytes() -> usize {
    512 * 1024 * 1024 // 512 MB
}

fn default_max_retries() -> u32 {
    3
}

fn default_dedup_window_secs() -> u64 {
    3600 // 1 hour
}

fn default_max_dedup_entries() -> usize {
    1_000_000
}

fn default_in_doubt_timeout_secs() -> u64 {
    30
}

/// Sink configuration (relay to downstream).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    /// Target service endpoint URL.
    #[serde(default = "default_sink_target")]
    pub target: String,

    /// Path to file containing bearer token for authentication.
    pub token_file: Option<PathBuf>,

    /// Interval for consuming messages from RAFT queue (milliseconds).
    #[serde(default = "default_consume_interval_ms")]
    pub consume_interval_ms: u64,

    /// Maximum messages to relay per batch (count-based fallback).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,

    /// Target batch size in bytes for relay-to-sink batches.
    #[serde(default = "default_target_batch_bytes")]
    pub target_batch_bytes: usize,

    /// Minimum batch size in bytes (floor for adaptive sizing).
    #[serde(default = "default_min_batch_bytes")]
    pub min_batch_bytes: usize,

    /// Maximum batch size in bytes (ceiling for adaptive sizing).
    #[serde(default = "default_max_batch_bytes")]
    pub max_batch_bytes: usize,

    /// Maximum messages per batch (safety cap).
    #[serde(default = "default_max_batch_count")]
    pub max_batch_count: usize,

    /// Enable adaptive batch sizing.
    #[serde(default)]
    pub adaptive_batching: bool,
}

impl Default for SinkConfig {
    fn default() -> Self {
        Self {
            target: default_sink_target(),
            token_file: None,
            consume_interval_ms: default_consume_interval_ms(),
            batch_size: default_batch_size(),
            target_batch_bytes: default_target_batch_bytes(),
            min_batch_bytes: default_min_batch_bytes(),
            max_batch_bytes: default_max_batch_bytes(),
            max_batch_count: default_max_batch_count(),
            adaptive_batching: false,
        }
    }
}

fn default_sink_target() -> String {
    "http://localhost:8080".to_string()
}

fn default_consume_interval_ms() -> u64 {
    10
}

fn default_batch_size() -> usize {
    100
}

fn default_target_batch_bytes() -> usize {
    1024 * 1024 // 1 MB
}

fn default_min_batch_bytes() -> usize {
    64 * 1024 // 64 KB
}

fn default_max_batch_bytes() -> usize {
    16 * 1024 * 1024 // 16 MB
}

fn default_max_batch_count() -> usize {
    1000
}

/// Message source configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Source environment identifier.
    #[serde(default = "default_source_environment")]
    pub environment: String,

    /// How messages are produced.
    #[serde(default, flatten)]
    pub producer: SourceProducer,
}

/// Source producer: where messages come from.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "source_type", rename_all = "snake_case")]
pub enum SourceProducer {
    /// Generate messages internally using TestSource.
    Test {
        #[serde(default = "default_mean_rps")]
        mean_rps: f64,
        #[serde(default)]
        mode: RateModeConfig,
        #[serde(default)]
        size_distribution: Option<SizeDistributionConfig>,
        #[serde(default = "default_deterministic_rate")]
        deterministic_rate: f64,
        #[serde(default = "default_shared_seed")]
        shared_seed: u64,
    },
    /// Receive messages only from external injection.
    Injection,
}

impl Default for SourceProducer {
    fn default() -> Self {
        SourceProducer::Test {
            mean_rps: default_mean_rps(),
            mode: RateModeConfig::default(),
            size_distribution: None,
            deterministic_rate: default_deterministic_rate(),
            shared_seed: default_shared_seed(),
        }
    }
}

impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            environment: default_source_environment(),
            producer: SourceProducer::default(),
        }
    }
}

fn default_deterministic_rate() -> f64 {
    0.99
}

fn default_shared_seed() -> u64 {
    0xDEADBEEF
}

/// Rate mode for message generation.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RateModeConfig {
    #[default]
    Constant,
    Periodic {
        #[serde(default = "default_period_secs")]
        period_secs: f64,
        #[serde(default = "default_amplitude_rps")]
        amplitude_rps: f64,
    },
}

fn default_period_secs() -> f64 {
    60.0
}

fn default_amplitude_rps() -> f64 {
    0.0
}

fn default_mean_rps() -> f64 {
    10000.0
}

/// Configuration for message size distribution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SizeDistributionConfig {
    #[serde(default = "default_min_bytes")]
    pub min_bytes: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
    #[serde(default = "default_pareto_alpha")]
    pub pareto_alpha: f64,
}

impl Default for SizeDistributionConfig {
    fn default() -> Self {
        Self {
            min_bytes: default_min_bytes(),
            max_bytes: default_max_bytes(),
            pareto_alpha: default_pareto_alpha(),
        }
    }
}

fn default_min_bytes() -> usize {
    1024
}

fn default_max_bytes() -> usize {
    3 * 1024 * 1024
}

fn default_pareto_alpha() -> f64 {
    1.5
}

fn default_source_environment() -> String {
    "default".to_string()
}

/// Health check server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthConfig {
    #[serde(default = "default_health_addr")]
    pub addr: SocketAddr,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            addr: default_health_addr(),
        }
    }
}

/// Prometheus metrics configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,
    #[serde(default = "default_metrics_addr")]
    pub addr: SocketAddr,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            addr: default_metrics_addr(),
        }
    }
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("./data")
}

fn default_log_level() -> String {
    "info".to_string()
}

fn default_raft_addr() -> SocketAddr {
    "0.0.0.0:9000".parse().unwrap()
}

fn default_health_addr() -> SocketAddr {
    "0.0.0.0:8081".parse().unwrap()
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_addr() -> SocketAddr {
    "0.0.0.0:9090".parse().unwrap()
}

impl Config {
    /// Load configuration from a file.
    pub fn load_from(path: &Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::ReadError(path.to_path_buf(), e))?;

        let config: Config = serde_yaml::from_str(&content)
            .map_err(|e| ConfigError::ParseError(path.to_path_buf(), e))?;

        config.validate()?;
        Ok(config)
    }

    /// Get the Raft advertise address.
    pub fn raft_advertise(&self) -> String {
        self.raft
            .advertise
            .clone()
            .unwrap_or_else(|| format!("http://{}", self.raft.addr))
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if let Some(node_id) = self.node_id {
            if node_id == 0 {
                return Err(ConfigError::ValidationError(
                    "node_id must be greater than 0".to_string(),
                ));
            }
            for peer in &self.raft.peers {
                if peer.id == node_id {
                    return Err(ConfigError::ValidationError(format!(
                        "peer id {} conflicts with this node's id",
                        peer.id
                    )));
                }
            }
        }

        let mut seen_ids = std::collections::HashSet::new();
        for peer in &self.raft.peers {
            if !seen_ids.insert(peer.id) {
                return Err(ConfigError::ValidationError(format!(
                    "duplicate peer id: {}",
                    peer.id
                )));
            }
        }

        Ok(())
    }

    pub fn to_local_buffer_config(&self) -> resilient_relay_core::config::LocalBufferConfig {
        resilient_relay_core::config::LocalBufferConfig {
            max_messages: self.local_buffer.max_messages,
            buffer_type: self.local_buffer.buffer_type.clone(),
            buffer_path: self.local_buffer.buffer_path.clone(),
            drain_interval_ms: self.local_buffer.drain_interval_ms,
            drain_batch_size: self.local_buffer.drain_batch_size,
            drain_batch_bytes: self.local_buffer.drain_batch_bytes,
        }
    }

    pub fn to_raft_queue_config(&self) -> resilient_relay_core::config::RaftQueueConfig {
        resilient_relay_core::config::RaftQueueConfig {
            max_pending_bytes: self.raft_queue.max_pending_bytes,
            max_retries: self.raft_queue.max_retries,
            dedup_window_secs: self.raft_queue.dedup_window_secs,
            max_dedup_entries: self.raft_queue.max_dedup_entries,
            in_doubt_timeout_secs: self.raft_queue.in_doubt_timeout_secs,
        }
    }

    pub fn to_sink_config(&self) -> resilient_relay_core::config::SinkConfig {
        resilient_relay_core::config::SinkConfig {
            target: self.sink.target.clone(),
            token_file: self.sink.token_file.clone(),
            consume_interval_ms: self.sink.consume_interval_ms,
            batch_size: self.sink.batch_size,
            target_batch_bytes: self.sink.target_batch_bytes,
            min_batch_bytes: self.sink.min_batch_bytes,
            max_batch_bytes: self.sink.max_batch_bytes,
            max_batch_count: self.sink.max_batch_count,
            adaptive_batching: self.sink.adaptive_batching,
        }
    }

    pub fn to_relay_service_config(&self) -> resilient_relay_core::config::RelayServiceConfig {
        resilient_relay_core::config::RelayServiceConfig::new(
            self.source.environment.clone(),
            &self.to_local_buffer_config(),
            &self.to_sink_config(),
        )
    }
}

/// Configuration errors.
#[derive(Debug)]
#[allow(dead_code, clippy::enum_variant_names)]
pub enum ConfigError {
    ReadError(PathBuf, std::io::Error),
    ParseError(PathBuf, serde_yaml::Error),
    ValidationError(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::ReadError(path, e) => {
                write!(f, "failed to read config file {:?}: {}", path, e)
            }
            ConfigError::ParseError(path, e) => {
                write!(f, "failed to parse config file {:?}: {}", path, e)
            }
            ConfigError::ValidationError(msg) => {
                write!(f, "config validation error: {}", msg)
            }
        }
    }
}

impl std::error::Error for ConfigError {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_minimal_config() {
        let yaml = r#"
node_id: 1
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        assert_eq!(config.node_id, Some(1));
        assert_eq!(config.local_buffer.max_messages, 10_000_000);
        assert_eq!(config.raft_queue.max_pending_bytes, 512 * 1024 * 1024);
        assert_eq!(config.sink.target, "http://localhost:8080");
    }

    #[test]
    fn test_config_without_node_id() {
        let yaml = r#"
raft:
  addr: "0.0.0.0:9000"
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        assert_eq!(config.node_id, None);
    }

    #[test]
    fn test_full_config() {
        let yaml = r#"
node_id: 2

raft:
  addr: "0.0.0.0:9001"
  advertise: "http://relay-1.relay:9001"
  peers:
    - id: 1
      addr: "http://relay-0.relay:9000"

local_buffer:
  max_messages: 50000
  drain_interval_ms: 10
  drain_batch_size: 1000

raft_queue:
  max_pending_bytes: 1073741824
  max_retries: 5

sink:
  target: "http://upstream:8080"
  adaptive_batching: true
  max_batch_count: 500

source:
  environment: "prod-east-1"
  source_type: injection

data_dir: "/var/lib/relay"
log_level: "debug"
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();

        assert_eq!(config.node_id, Some(2));
        assert_eq!(config.local_buffer.max_messages, 50000);
        assert_eq!(config.local_buffer.drain_interval_ms, 10);
        assert_eq!(config.raft_queue.max_pending_bytes, 1073741824);
        assert_eq!(config.raft_queue.max_retries, 5);
        assert_eq!(config.sink.target, "http://upstream:8080");
        assert!(config.sink.adaptive_batching);
        assert_eq!(config.sink.max_batch_count, 500);
        assert!(matches!(config.source.producer, SourceProducer::Injection));
    }

    #[test]
    fn test_to_relay_service_config() {
        let yaml = r#"
node_id: 1

local_buffer:
  max_messages: 20000
  drain_interval_ms: 10

sink:
  adaptive_batching: true
  max_batch_count: 500

source:
  environment: "test"
  source_type: injection
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        let relay_config = config.to_relay_service_config();

        assert_eq!(relay_config.source_environment, "test");
        assert_eq!(relay_config.local_buffer_max_messages, 20000);
        assert!(relay_config.adaptive_batching);
        assert_eq!(relay_config.max_batch_count, 500);
    }

    #[test]
    fn test_source_injection_mode() {
        let yaml = r#"
node_id: 1

source:
  source_type: injection
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        assert!(matches!(config.source.producer, SourceProducer::Injection));
    }

    #[test]
    fn test_source_rate_mode_constant() {
        let yaml = r#"
node_id: 1

source:
  source_type: test
  mean_rps: 5000.0
  mode:
    type: constant
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        match &config.source.producer {
            SourceProducer::Test { mean_rps, mode, .. } => {
                assert_eq!(*mean_rps, 5000.0);
                assert!(matches!(mode, RateModeConfig::Constant));
            }
            _ => panic!("Expected Test producer"),
        }
    }

    #[test]
    fn test_source_rate_mode_periodic() {
        let yaml = r#"
node_id: 1

source:
  source_type: test
  mean_rps: 10000.0
  mode:
    type: periodic
    period_secs: 120.0
    amplitude_rps: 3000.0
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        match &config.source.producer {
            SourceProducer::Test { mean_rps, mode, .. } => {
                assert_eq!(*mean_rps, 10000.0);
                match mode {
                    RateModeConfig::Periodic { period_secs, amplitude_rps } => {
                        assert_eq!(*period_secs, 120.0);
                        assert_eq!(*amplitude_rps, 3000.0);
                    }
                    _ => panic!("Expected Periodic mode"),
                }
            }
            _ => panic!("Expected Test producer"),
        }
    }

    #[test]
    fn test_source_rate_mode_defaults() {
        let yaml = r#"
node_id: 1

source:
  source_type: test
  mean_rps: 8000.0
"#;
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        let config = Config::load_from(file.path()).unwrap();
        match &config.source.producer {
            SourceProducer::Test { mean_rps, mode, .. } => {
                assert_eq!(*mean_rps, 8000.0);
                assert!(matches!(mode, RateModeConfig::Constant));
            }
            _ => panic!("Expected Test producer"),
        }
    }
}
