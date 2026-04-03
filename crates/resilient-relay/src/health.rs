//! Health and readiness check endpoints for the relay node.
//!
//! Provides HTTP endpoints for Kubernetes liveness and readiness probes:
//!
//! - `GET /healthz` - Liveness probe: Is the process alive?
//! - `GET /readyz` - Readiness probe: Is the node ready to handle traffic?
//! - `GET /status` - Detailed node status for debugging
//!
//! # Kubernetes Integration
//!
//! ```yaml
//! livenessProbe:
//!   httpGet:
//!     path: /healthz
//!     port: 8081
//!   initialDelaySeconds: 5
//!   periodSeconds: 10
//!
//! readinessProbe:
//!   httpGet:
//!     path: /readyz
//!     port: 8081
//!   initialDelaySeconds: 10
//!   periodSeconds: 5
//! ```

use actix_web::{get, post, web, App, HttpResponse, HttpServer};
use resilient_relay_core::{LeadershipEligibility, RaftNode, SNAPSHOT_VERSION};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

/// Health check status.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    /// Service is healthy.
    Healthy,
    /// Service is unhealthy (reserved for future use).
    #[allow(dead_code)]
    Unhealthy,
}

/// Readiness check status.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReadinessStatus {
    /// Service is ready to handle traffic.
    Ready,
    /// Service is not ready (e.g., no leader elected).
    NotReady,
}

/// Response for the health check endpoint.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: HealthStatus,
    pub node_id: u64,
}

/// Response for the readiness check endpoint.
#[derive(Debug, Serialize)]
pub struct ReadinessResponse {
    pub status: ReadinessStatus,
    pub node_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leader_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Detailed status response for debugging.
#[derive(Debug, Serialize, serde::Deserialize)]
pub struct StatusResponse {
    pub node_id: u64,
    pub is_leader: bool,
    pub leader_id: Option<u64>,
    pub pending_messages: usize,
    pub dead_letters: usize,
    pub snapshot_version: u32,
    pub capabilities_reported: bool,
    /// Whether the node is eligible for leadership (for safe rolling restarts).
    pub leadership_eligible: bool,
    /// Milliseconds until leadership eligibility (0 if already eligible).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eligibility_delay_remaining_ms: Option<u64>,
}

/// Response for admin operations.
#[derive(Debug, Serialize)]
pub struct AdminResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Shared state for health check handlers.
pub struct HealthState {
    node: Arc<RaftNode>,
    eligibility: Option<Arc<LeadershipEligibility>>,
}

impl HealthState {
    /// Create a new health state.
    pub fn new(node: Arc<RaftNode>) -> Self {
        Self {
            node,
            eligibility: None,
        }
    }

    /// Create a new health state with eligibility tracking.
    pub fn with_eligibility(node: Arc<RaftNode>, eligibility: Arc<LeadershipEligibility>) -> Self {
        Self {
            node,
            eligibility: Some(eligibility),
        }
    }
}

/// Liveness probe handler.
///
/// Returns 200 OK if the process is alive and the RAFT core is running.
/// Returns 503 if the RAFT core has crashed (triggering pod restart).
#[get("/healthz")]
async fn health_handler(state: web::Data<HealthState>) -> HttpResponse {
    let node_id = state.node.node_id();

    // Check if RAFT core is still running
    let is_raft_running = state.node.is_raft_running().await;

    let (status, http_status) = if is_raft_running {
        (HealthStatus::Healthy, actix_web::http::StatusCode::OK)
    } else {
        (
            HealthStatus::Unhealthy,
            actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
        )
    };

    let response = HealthResponse { status, node_id };

    HttpResponse::build(http_status).json(response)
}

/// Readiness probe handler.
///
/// Returns 200 OK if the node is ready to handle traffic:
/// - A leader is elected (either this node or another)
/// - The node has reported its capabilities
/// - The node is eligible for leadership (ensures safe rolling restarts)
///
/// Returns 503 Service Unavailable if not ready.
#[get("/readyz")]
async fn readiness_handler(state: web::Data<HealthState>) -> HttpResponse {
    let node_id = state.node.node_id();
    let leader_id = state.node.current_leader();

    // Check if capabilities are reported for this node
    let capabilities_reported = {
        let queue = state.node.queue_state();
        let guard = queue.read();
        guard.node_capabilities().contains_key(&node_id)
    };

    // Check leadership eligibility (if tracking is enabled)
    let is_leadership_eligible = state
        .eligibility
        .as_ref()
        .map(|e| e.is_eligible())
        .unwrap_or(true); // If not tracking, assume eligible

    // Ready if we have a leader, have reported capabilities, and are leadership-eligible
    let (status, reason) = if !is_leadership_eligible {
        // Not eligible for leadership yet - during recovery period
        let remaining_ms = state
            .eligibility
            .as_ref()
            .map(|e| e.time_until_eligible_ms())
            .unwrap_or(0);
        (
            ReadinessStatus::NotReady,
            Some(format!(
                "Not eligible for leadership ({}ms remaining)",
                remaining_ms
            )),
        )
    } else {
        match leader_id {
            Some(_) if capabilities_reported => (ReadinessStatus::Ready, None),
            Some(_) => (
                ReadinessStatus::NotReady,
                Some("Capabilities not yet reported".to_string()),
            ),
            None => (
                ReadinessStatus::NotReady,
                Some("No leader elected".to_string()),
            ),
        }
    };

    let response = ReadinessResponse {
        status: status.clone(),
        node_id,
        leader_id,
        reason,
    };

    match status {
        ReadinessStatus::Ready => HttpResponse::Ok().json(response),
        ReadinessStatus::NotReady => HttpResponse::ServiceUnavailable().json(response),
    }
}

/// Query parameters for CPU profile endpoint.
#[derive(Debug, Deserialize)]
pub struct ProfileQuery {
    /// Duration in seconds to profile (default: 30)
    #[serde(default = "default_profile_seconds")]
    pub seconds: u64,
    /// Output format: "flamegraph" (SVG) or "proto" (pprof protobuf)
    #[serde(default = "default_profile_format")]
    #[allow(dead_code)]
    pub format: String,
}

fn default_profile_seconds() -> u64 {
    30
}

fn default_profile_format() -> String {
    "flamegraph".to_string()
}

/// CPU profile handler - generates flamegraph SVG using perf + inferno.
///
/// Usage:
/// - `GET /debug/pprof/profile` - 30 second flamegraph SVG
/// - `GET /debug/pprof/profile?seconds=10` - 10 second flamegraph SVG
#[get("/debug/pprof/profile")]
async fn profile_handler(query: web::Query<ProfileQuery>) -> HttpResponse {
    let seconds = query.seconds.min(300); // Cap at 5 minutes
    let pid = std::process::id();

    info!("Starting CPU profile for {} seconds on pid {}", seconds, pid);

    // Use perf record to profile (works in Docker Desktop unlike pprof-rs)
    let result = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, String> {
        use std::process::Command;

        // Ensure /tmp exists (may not in minimal containers)
        let _ = std::fs::create_dir_all("/tmp");

        // Enable perf events if running as root in privileged container
        let _ = std::fs::write("/proc/sys/kernel/perf_event_paranoid", "-1");

        let perf_data = "/tmp/perf.data";

        // Run perf record on our process
        let status = Command::new("perf")
            .args([
                "record",
                "-F", "99",
                "-g",
                "--call-graph", "dwarf,16384",
                "-p", &pid.to_string(),
                "-o", perf_data,
                "--", "sleep", &seconds.to_string(),
            ])
            .status()
            .map_err(|e| format!("Failed to run perf record: {}", e))?;

        if !status.success() {
            return Err(format!("perf record failed with status: {}", status));
        }

        // Convert to folded stacks
        let output = Command::new("perf")
            .args(["script", "-i", perf_data])
            .output()
            .map_err(|e| format!("Failed to run perf script: {}", e))?;

        if !output.status.success() {
            return Err(format!("perf script failed: {}", String::from_utf8_lossy(&output.stderr)));
        }

        // Fold stacks using inferno
        let mut fold_process = Command::new("inferno-collapse-perf")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("Failed to spawn inferno-collapse-perf: {}", e))?;

        use std::io::Write;
        if let Some(mut stdin) = fold_process.stdin.take() {
            stdin.write_all(&output.stdout)
                .map_err(|e| format!("Failed to write to inferno-collapse-perf: {}", e))?;
        }

        let folded = fold_process.wait_with_output()
            .map_err(|e| format!("Failed to get inferno-collapse-perf output: {}", e))?;

        // Generate flamegraph
        let mut flamegraph_process = Command::new("inferno-flamegraph")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("Failed to spawn inferno-flamegraph: {}", e))?;

        if let Some(mut stdin) = flamegraph_process.stdin.take() {
            stdin.write_all(&folded.stdout)
                .map_err(|e| format!("Failed to write to inferno-flamegraph: {}", e))?;
        }

        let svg = flamegraph_process.wait_with_output()
            .map_err(|e| format!("Failed to get flamegraph output: {}", e))?;

        // Cleanup
        let _ = std::fs::remove_file(perf_data);

        Ok(svg.stdout)
    })
    .await;

    match result {
        Ok(Ok(svg)) => HttpResponse::Ok()
            .content_type("image/svg+xml")
            .body(svg),
        Ok(Err(e)) => HttpResponse::InternalServerError().body(e),
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Task error: {}", e)),
    }
}

/// Heap profile handler - dumps jemalloc heap profile.
///
/// Usage:
/// - `GET /debug/heap` - dump heap profile to /tmp/heap_profile.heap
/// - The profile can be analyzed with `jeprof` or converted with `jemalloc-jeprof`
///
/// Requires `MALLOC_CONF="prof:true,prof_active:true"` environment variable.
#[cfg(target_os = "linux")]
#[get("/debug/heap")]
async fn heap_handler() -> HttpResponse {
    use tikv_jemalloc_ctl::{epoch, stats};

    info!("Starting heap profile dump");

    // Advance jemalloc epoch to get fresh stats
    if let Err(e) = epoch::advance() {
        return HttpResponse::InternalServerError()
            .body(format!("Failed to advance jemalloc epoch: {}", e));
    }

    // Get current memory stats
    let allocated = stats::allocated::read().unwrap_or(0);
    let active = stats::active::read().unwrap_or(0);
    let resident = stats::resident::read().unwrap_or(0);
    let mapped = stats::mapped::read().unwrap_or(0);

    // Dump heap profile using mallctl
    let result = tokio::task::spawn_blocking(move || -> Result<String, String> {
        use std::ffi::CString;

        let output_path = "/tmp/heap_profile.heap";
        let c_path = CString::new(output_path).map_err(|e| format!("Invalid path: {}", e))?;

        // Use raw mallctl to dump the heap profile
        // prof.dump takes a pointer to a const char* (the filename)
        let path_ptr = c_path.as_ptr();
        let result = unsafe {
            let name = CString::new("prof.dump").unwrap();
            tikv_jemalloc_sys::mallctl(
                name.as_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &path_ptr as *const _ as *mut _,
                std::mem::size_of::<*const i8>(),
            )
        };

        if result != 0 {
            return Err(format!(
                "Failed to dump heap profile (error {}). \
                Make sure MALLOC_CONF=\"prof:true,prof_active:true\" is set.",
                result
            ));
        }

        Ok(output_path.to_string())
    })
    .await;

    match result {
        Ok(Ok(path)) => {
            // Read the heap profile file and return it
            match std::fs::read(&path) {
                Ok(data) => {
                    let stats_header = format!(
                        "# jemalloc stats:\n\
                        # allocated: {} bytes ({:.2} MB)\n\
                        # active: {} bytes ({:.2} MB)\n\
                        # resident: {} bytes ({:.2} MB)\n\
                        # mapped: {} bytes ({:.2} MB)\n",
                        allocated, allocated as f64 / 1024.0 / 1024.0,
                        active, active as f64 / 1024.0 / 1024.0,
                        resident, resident as f64 / 1024.0 / 1024.0,
                        mapped, mapped as f64 / 1024.0 / 1024.0,
                    );

                    let mut response = stats_header.into_bytes();
                    response.extend(data);

                    HttpResponse::Ok()
                        .content_type("application/octet-stream")
                        .insert_header(("Content-Disposition", "attachment; filename=\"heap_profile.heap\""))
                        .body(response)
                }
                Err(e) => HttpResponse::InternalServerError()
                    .body(format!("Failed to read heap profile: {}", e)),
            }
        }
        Ok(Err(e)) => HttpResponse::InternalServerError().body(e),
        Err(e) => HttpResponse::InternalServerError()
            .body(format!("Task error: {}", e)),
    }
}

/// Heap stats handler - returns current memory statistics without dumping profile.
#[cfg(target_os = "linux")]
#[get("/debug/heap/stats")]
async fn heap_stats_handler() -> HttpResponse {
    use tikv_jemalloc_ctl::{epoch, stats};

    // Advance jemalloc epoch to get fresh stats
    if let Err(e) = epoch::advance() {
        return HttpResponse::InternalServerError()
            .body(format!("Failed to advance jemalloc epoch: {}", e));
    }

    let allocated = stats::allocated::read().unwrap_or(0);
    let active = stats::active::read().unwrap_or(0);
    let resident = stats::resident::read().unwrap_or(0);
    let mapped = stats::mapped::read().unwrap_or(0);
    let retained = stats::retained::read().unwrap_or(0);

    let stats = serde_json::json!({
        "allocated_bytes": allocated,
        "allocated_mb": allocated as f64 / 1024.0 / 1024.0,
        "active_bytes": active,
        "active_mb": active as f64 / 1024.0 / 1024.0,
        "resident_bytes": resident,
        "resident_mb": resident as f64 / 1024.0 / 1024.0,
        "mapped_bytes": mapped,
        "mapped_mb": mapped as f64 / 1024.0 / 1024.0,
        "retained_bytes": retained,
        "retained_mb": retained as f64 / 1024.0 / 1024.0,
        "fragmentation_ratio": if allocated > 0 { active as f64 / allocated as f64 } else { 0.0 },
    });

    HttpResponse::Ok().json(stats)
}

/// Detailed status handler for debugging.
///
/// Always returns 200 OK with detailed node status.
#[get("/status")]
async fn status_handler(state: web::Data<HealthState>) -> HttpResponse {
    let node_id = state.node.node_id();
    let leader_id = state.node.current_leader();
    let is_leader = state.node.is_leader();

    let (pending_messages, dead_letters, capabilities_reported) = {
        let queue = state.node.queue_state();
        let guard = queue.read();
        (
            guard.pending_count(),
            guard.dead_letter_count(),
            guard.node_capabilities().contains_key(&node_id),
        )
    };

    // Get eligibility status
    let (leadership_eligible, eligibility_delay_remaining_ms) =
        if let Some(ref eligibility) = state.eligibility {
            let remaining = eligibility.time_until_eligible_ms();
            (eligibility.is_eligible(), if remaining > 0 { Some(remaining) } else { None })
        } else {
            (true, None) // If not tracking, assume eligible
        };

    let response = StatusResponse {
        node_id,
        is_leader,
        leader_id,
        pending_messages,
        dead_letters,
        snapshot_version: SNAPSHOT_VERSION,
        capabilities_reported,
        leadership_eligible,
        eligibility_delay_remaining_ms,
    };

    HttpResponse::Ok().json(response)
}

/// Clear the deduplication cache.
///
/// This is an admin endpoint to reset dedup state after rolling restarts
/// when the source resets its sequence numbers but the dedup cache still
/// has old hashes, causing messages to be incorrectly deduplicated.
///
/// If called on a follower, automatically forwards to the leader.
#[post("/admin/clear-dedup-cache")]
async fn clear_dedup_cache_handler(state: web::Data<HealthState>) -> HttpResponse {
    info!("Received request to clear dedup cache");

    match state.node.clear_dedup_cache().await {
        Ok(_) => {
            info!("Successfully cleared dedup cache");
            HttpResponse::Ok().json(AdminResponse {
                success: true,
                message: Some("Dedup cache cleared".to_string()),
                error: None,
            })
        }
        Err(e) => {
            let error_str = e.to_string();
            // Check if this is a "forward to leader" error
            if error_str.contains("ForwardToLeader") {
                // Get leader's RPC address and convert to HTTP port
                if let Some(rpc_addr) = state.node.leader_rpc_addr() {
                    // Convert RPC address (port 9000) to HTTP address (port 8081)
                    let http_addr = rpc_addr.replace(":9000", ":8081");
                    let url = format!("{}/admin/clear-dedup-cache", http_addr);

                    info!("Forwarding clear-dedup-cache request to leader at {}", url);

                    // Forward to leader
                    let client = reqwest::Client::new();
                    match client.post(&url).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            info!("Successfully forwarded clear-dedup-cache to leader");
                            return HttpResponse::Ok().json(AdminResponse {
                                success: true,
                                message: Some("Dedup cache cleared (forwarded to leader)".to_string()),
                                error: None,
                            });
                        }
                        Ok(resp) => {
                            let error_msg = format!("Leader returned error: {}", resp.status());
                            tracing::error!("{}", error_msg);
                            return HttpResponse::InternalServerError().json(AdminResponse {
                                success: false,
                                message: None,
                                error: Some(error_msg),
                            });
                        }
                        Err(e) => {
                            let error_msg = format!("Failed to forward to leader: {}", e);
                            tracing::error!("{}", error_msg);
                            return HttpResponse::InternalServerError().json(AdminResponse {
                                success: false,
                                message: None,
                                error: Some(error_msg),
                            });
                        }
                    }
                }
            }

            let error_msg = format!("Failed to clear dedup cache: {}", e);
            tracing::error!("{}", error_msg);
            HttpResponse::InternalServerError().json(AdminResponse {
                success: false,
                message: None,
                error: Some(error_msg),
            })
        }
    }
}

/// Start the health check HTTP server.
///
/// This runs in the background and serves health check endpoints.
#[allow(dead_code)]
pub async fn serve_health(addr: SocketAddr, node: Arc<RaftNode>) -> Result<(), std::io::Error> {
    serve_health_with_eligibility(addr, node, None).await
}

/// Start the health check HTTP server with eligibility tracking.
///
/// When eligibility is provided, the readiness probe will require the node
/// to be leadership-eligible before reporting ready. This ensures safe
/// rolling restarts by preventing traffic from being routed to nodes that
/// might cause data loss if they become leader too quickly.
pub async fn serve_health_with_eligibility(
    addr: SocketAddr,
    node: Arc<RaftNode>,
    eligibility: Option<Arc<LeadershipEligibility>>,
) -> Result<(), std::io::Error> {
    let state = web::Data::new(match eligibility {
        Some(e) => HealthState::with_eligibility(node, e),
        None => HealthState::new(node),
    });

    info!("Starting health check server on {}", addr);

    HttpServer::new(move || {
        let app = App::new()
            .app_data(state.clone())
            .service(health_handler)
            .service(readiness_handler)
            .service(status_handler)
            .service(profile_handler)
            .service(clear_dedup_cache_handler);

        // Add heap profiling endpoints on Linux
        #[cfg(target_os = "linux")]
        let app = app.service(heap_handler).service(heap_stats_handler);

        app
    })
    .bind(addr)?
    .run()
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{test, App};
    use resilient_relay_core::RaftNodeConfig;
    use tempfile::TempDir;

    async fn create_test_node() -> (Arc<RaftNode>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let config =
            RaftNodeConfig::single_node(1, "http://localhost:9000".to_string(), temp_dir.path());
        let node = Arc::new(RaftNode::new(config).await.unwrap());
        node.initialize_cluster().await.ok();
        (node, temp_dir)
    }

    #[actix_rt::test]
    async fn test_health_endpoint() {
        let (node, _temp_dir) = create_test_node().await;
        let state = web::Data::new(HealthState::new(node));

        let app = test::init_service(App::new().app_data(state).service(health_handler)).await;

        let req = test::TestRequest::get().uri("/healthz").to_request();
        let resp = test::call_service(&app, req).await;

        assert!(resp.status().is_success());
    }

    #[actix_rt::test]
    async fn test_readiness_endpoint() {
        let (node, _temp_dir) = create_test_node().await;
        let state = web::Data::new(HealthState::new(node));

        let app = test::init_service(App::new().app_data(state).service(readiness_handler)).await;

        let req = test::TestRequest::get().uri("/readyz").to_request();
        let resp = test::call_service(&app, req).await;

        // Either OK (leader elected and capabilities reported) or SERVICE_UNAVAILABLE
        assert!(
            resp.status().is_success()
                || resp.status() == actix_web::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[actix_rt::test]
    async fn test_status_endpoint() {
        let (node, _temp_dir) = create_test_node().await;
        let state = web::Data::new(HealthState::new(node));

        let app = test::init_service(App::new().app_data(state).service(status_handler)).await;

        let req = test::TestRequest::get().uri("/status").to_request();
        let resp = test::call_service(&app, req).await;

        assert!(resp.status().is_success());
    }

    #[actix_rt::test]
    async fn test_status_response_fields() {
        let (node, _temp_dir) = create_test_node().await;
        let state = web::Data::new(HealthState::new(node));

        let app = test::init_service(App::new().app_data(state).service(status_handler)).await;

        let req = test::TestRequest::get().uri("/status").to_request();
        let resp: StatusResponse = test::call_and_read_body_json(&app, req).await;

        assert_eq!(resp.node_id, 1);
        assert_eq!(resp.snapshot_version, SNAPSHOT_VERSION);
        // Without eligibility tracking, node should be considered eligible
        assert!(resp.leadership_eligible);
    }

    #[actix_rt::test]
    async fn test_readiness_with_eligibility_tracking() {
        let (node, _temp_dir) = create_test_node().await;
        let eligibility = Arc::new(LeadershipEligibility::with_grace_period(1000)); // 1 second grace period

        // Check eligibility with empty buffer - should be eligible immediately
        eligibility.check_eligibility(None, |_| false);

        let state = web::Data::new(HealthState::with_eligibility(node, eligibility));
        let app = test::init_service(App::new().app_data(state).service(readiness_handler)).await;

        let req = test::TestRequest::get().uri("/readyz").to_request();
        let resp = test::call_service(&app, req).await;

        // With empty buffer, should be eligible (though might still be not ready for other reasons)
        assert!(
            resp.status().is_success()
                || resp.status() == actix_web::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
