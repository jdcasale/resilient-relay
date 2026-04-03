//! HTTP API endpoints for verification sink.
//!
//! Control Endpoints:
//! - POST /api/start        - Start a single test run
//! - POST /api/continuous   - Start continuous testing
//! - POST /api/stop         - Stop the current run
//! - GET  /api/status       - Get current run state and stats
//! - GET  /api/runs         - List all runs in database
//! - GET  /api/history      - Get history of completed runs
//! - POST /api/cleanup      - Clean up a specific run's data
//!
//! Health Endpoints:
//! - GET /healthz - Kubernetes liveness probe
//! - GET /readyz  - Kubernetes readiness probe

use crate::controller::{RunController, RunParams, RunState};
use actix_web::{web, HttpResponse, Responder};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Application state shared across HTTP handlers.
pub struct AppState {
    pub controller: Arc<RunController>,
}

/// Status response combining run state and tracker stats.
#[derive(Debug, Serialize)]
pub struct StatusResponse {
    pub state: RunState,
    pub stats: Option<StatsSnapshot>,
}

#[derive(Debug, Serialize)]
pub struct StatsSnapshot {
    pub messages_received: u64,
    pub batches_sent: u64,
    pub batches_verified: u64,
    pub batches_failed: u64,
    pub batches_in_flight: u64,
    pub duplicates: u64,
    pub node_unique_sent: u64,
    pub node_unique_received: u64,
}

/// POST /api/start - Start a single test run.
pub async fn start_run(
    data: web::Data<AppState>,
    params: web::Json<Option<RunParams>>,
) -> impl Responder {
    let params = params.into_inner().unwrap_or_default();

    match data.controller.start(params).await {
        Ok(run_id) => HttpResponse::Ok().json(serde_json::json!({
            "status": "started",
            "run_id": run_id,
        })),
        Err(e) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": e,
        })),
    }
}

/// POST /api/continuous - Start continuous testing.
pub async fn start_continuous(
    data: web::Data<AppState>,
    params: web::Json<Option<RunParams>>,
) -> impl Responder {
    let params = params.into_inner().unwrap_or_default();

    match data.controller.start_continuous(params).await {
        Ok(()) => HttpResponse::Ok().json(serde_json::json!({
            "status": "continuous_started",
        })),
        Err(e) => HttpResponse::BadRequest().json(serde_json::json!({
            "error": e,
        })),
    }
}

/// POST /api/stop - Stop the current run.
pub async fn stop_run(data: web::Data<AppState>) -> impl Responder {
    match data.controller.stop().await {
        Ok(()) => HttpResponse::Ok().json(serde_json::json!({
            "status": "stop_requested",
        })),
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e,
        })),
    }
}

/// GET /api/status - Get current run state and stats.
pub async fn status(data: web::Data<AppState>) -> impl Responder {
    let state = data.controller.state();
    let stats = data.controller.current_stats().map(|s| StatsSnapshot {
        messages_received: s.messages_received,
        batches_sent: s.batches_sent,
        batches_verified: s.batches_verified,
        batches_failed: s.batches_failed,
        batches_in_flight: s.batches_in_flight,
        duplicates: s.duplicates,
        node_unique_sent: s.node_unique_sent,
        node_unique_received: s.node_unique_received,
    });

    HttpResponse::Ok().json(StatusResponse { state, stats })
}

/// GET /api/runs - List all runs in database.
pub async fn list_runs(data: web::Data<AppState>) -> impl Responder {
    match data.controller.list_runs() {
        Ok(runs) => HttpResponse::Ok().json(serde_json::json!({
            "runs": runs,
        })),
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e,
        })),
    }
}

/// GET /api/history - Get history of completed runs.
pub async fn history(data: web::Data<AppState>) -> impl Responder {
    let history = data.controller.history();
    HttpResponse::Ok().json(serde_json::json!({
        "runs": history.iter().map(|(id, report)| {
            serde_json::json!({
                "run_id": id,
                "report": report,
            })
        }).collect::<Vec<_>>(),
    }))
}

/// Request body for cleanup.
#[derive(Debug, Deserialize)]
pub struct CleanupRequest {
    pub run_id: String,
}

/// POST /api/cleanup - Clean up a specific run's data.
pub async fn cleanup_run(
    data: web::Data<AppState>,
    body: web::Json<CleanupRequest>,
) -> impl Responder {
    match data.controller.cleanup_run(&body.run_id) {
        Ok(()) => HttpResponse::Ok().json(serde_json::json!({
            "status": "cleaned",
            "run_id": body.run_id,
        })),
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e,
        })),
    }
}

/// GET /healthz - Kubernetes liveness probe.
pub async fn healthz() -> impl Responder {
    tracing::debug!("Liveness probe hit");
    HttpResponse::Ok().json(serde_json::json!({
        "status": "alive",
    }))
}

/// GET /readyz - Kubernetes readiness probe.
pub async fn readyz() -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({
        "status": "ready",
    }))
}

/// Configure HTTP routes.
pub fn configure(cfg: &mut web::ServiceConfig) {
    cfg
        // Control API
        .route("/api/start", web::post().to(start_run))
        .route("/api/continuous", web::post().to(start_continuous))
        .route("/api/stop", web::post().to(stop_run))
        .route("/api/status", web::get().to(status))
        .route("/api/runs", web::get().to(list_runs))
        .route("/api/history", web::get().to(history))
        .route("/api/cleanup", web::post().to(cleanup_run))
        // Health endpoints
        .route("/healthz", web::get().to(healthz))
        .route("/readyz", web::get().to(readyz))
        // Legacy endpoints (redirect to new API)
        .route("/status", web::get().to(status));
}
