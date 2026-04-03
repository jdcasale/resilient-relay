//! Configuration for the verification sink.
//!
//! Note: This configuration module is prepared for future file-based config
//! loading. Currently the service uses environment-based configuration.

#![allow(dead_code)]

use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;

/// Configuration for the verification sink service.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Path to RocksDB storage directory.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,

    /// gRPC server address (receives relay messages).
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: SocketAddr,

    /// HTTP API server address.
    #[serde(default = "default_http_addr")]
    pub http_addr: SocketAddr,

    /// Prometheus metrics server address.
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: SocketAddr,

    /// Shared seed for deterministic message generation.
    /// Must match the seed used by all TestSource instances.
    #[serde(default = "default_shared_seed")]
    pub shared_seed: u64,

    /// Fraction of messages that are deterministic (same across all hosts).
    /// Must match the deterministic_rate used by TestSource.
    #[serde(default = "default_deterministic_rate")]
    pub deterministic_rate: f64,

    /// Log level.
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
            grpc_addr: default_grpc_addr(),
            http_addr: default_http_addr(),
            metrics_addr: default_metrics_addr(),
            shared_seed: default_shared_seed(),
            deterministic_rate: default_deterministic_rate(),
            log_level: default_log_level(),
        }
    }
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("/var/lib/verification")
}

fn default_grpc_addr() -> SocketAddr {
    "0.0.0.0:8080".parse().unwrap()
}

fn default_http_addr() -> SocketAddr {
    "0.0.0.0:8081".parse().unwrap()
}

fn default_metrics_addr() -> SocketAddr {
    "0.0.0.0:9090".parse().unwrap()
}

fn default_shared_seed() -> u64 {
    0xDEADBEEF
}

fn default_deterministic_rate() -> f64 {
    0.99 // 99% deterministic, 1% per-host unique
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Config {
    /// Load configuration from a YAML file.
    pub fn from_file(path: &PathBuf) -> Result<Self, ConfigError> {
        let contents =
            std::fs::read_to_string(path).map_err(|e| ConfigError::ReadError(path.clone(), e))?;

        let config: Config = serde_yaml::from_str(&contents)
            .map_err(|e| ConfigError::ParseError(path.clone(), e))?;

        Ok(config)
    }
}

/// Configuration errors.
#[derive(Debug)]
pub enum ConfigError {
    ReadError(PathBuf, std::io::Error),
    ParseError(PathBuf, serde_yaml::Error),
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
        }
    }
}

impl std::error::Error for ConfigError {}
