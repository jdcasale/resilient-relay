//! Prometheus metrics for the verification sink.

use crate::tracker::TrackerStats;
use metrics::{counter, gauge};

/// Metric names.
pub mod names {
    pub const BATCHES_SENT: &str = "verification_batches_sent";
    pub const BATCHES_VERIFIED: &str = "verification_batches_verified";
    pub const BATCHES_FAILED: &str = "verification_batches_failed";
    pub const BATCHES_IN_FLIGHT: &str = "verification_batches_in_flight";
    pub const MESSAGES_SENT: &str = "verification_messages_sent";
    pub const MESSAGES_RECEIVED: &str = "verification_messages_received";
    pub const MESSAGES_MISSING: &str = "verification_messages_missing";
    pub const DUPLICATES_TOTAL: &str = "verification_duplicates_total";
    pub const UNEXPECTED_TOTAL: &str = "verification_unexpected_total";
    pub const NODE_UNIQUE_SENT: &str = "verification_node_unique_sent";
    pub const NODE_UNIQUE_RECEIVED: &str = "verification_node_unique_received";
    pub const NODE_UNIQUE_MISSING: &str = "verification_node_unique_missing";
    pub const STATUS: &str = "verification_status";
    pub const GRPC_REQUESTS_TOTAL: &str = "verification_grpc_requests_total";
    pub const GRPC_LATENCY_SECONDS: &str = "verification_grpc_latency_seconds";
}

/// Health status values.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum HealthStatus {
    Failed = 0,
    Degraded = 1,
    Healthy = 2,
}

impl HealthStatus {
    #[allow(dead_code)]
    pub fn name(&self) -> &'static str {
        match self {
            HealthStatus::Failed => "failed",
            HealthStatus::Degraded => "degraded",
            HealthStatus::Healthy => "healthy",
        }
    }
}

/// Update all metrics from tracker stats.
pub fn update_tracker_metrics(stats: &TrackerStats) {
    gauge!(names::BATCHES_SENT).set(stats.batches_sent as f64);
    gauge!(names::BATCHES_VERIFIED).set(stats.batches_verified as f64);
    gauge!(names::BATCHES_FAILED).set(stats.batches_failed as f64);
    gauge!(names::BATCHES_IN_FLIGHT).set(stats.batches_in_flight as f64);
    gauge!(names::MESSAGES_SENT).set(stats.messages_sent as f64);
    gauge!(names::MESSAGES_RECEIVED).set(stats.messages_received as f64);
    gauge!(names::MESSAGES_MISSING).set(stats.messages_missing as f64);
    gauge!(names::DUPLICATES_TOTAL).set(stats.duplicates as f64);
    gauge!(names::UNEXPECTED_TOTAL).set(stats.unexpected as f64);
    gauge!(names::NODE_UNIQUE_SENT).set(stats.node_unique_sent as f64);
    gauge!(names::NODE_UNIQUE_RECEIVED).set(stats.node_unique_received as f64);
    gauge!(names::NODE_UNIQUE_MISSING).set(stats.node_unique_missing as f64);

    // Calculate and update status
    let status = calculate_health(stats);
    gauge!(names::STATUS).set(status as i32 as f64);
}

/// Calculate health status from stats.
pub fn calculate_health(stats: &TrackerStats) -> HealthStatus {
    // Failed if we have failed batches, missing messages, or missing node-unique messages
    if stats.batches_failed > 0 || stats.messages_missing > 0 || stats.node_unique_missing > 0 {
        return HealthStatus::Failed;
    }

    // Degraded if we have duplicates or unexpected messages
    if stats.duplicates > 0 || stats.unexpected > 0 {
        return HealthStatus::Degraded;
    }

    HealthStatus::Healthy
}

/// Record a gRPC request.
pub fn record_grpc_request(method: &str) {
    counter!(names::GRPC_REQUESTS_TOTAL, "method" => method.to_string()).increment(1);
}

/// Record gRPC latency.
pub fn record_grpc_latency(method: &str, duration_secs: f64) {
    metrics::histogram!(names::GRPC_LATENCY_SECONDS, "method" => method.to_string())
        .record(duration_secs);
}
