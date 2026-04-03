//! Verification Sink Binary
//!
//! A service that validates exactly-once delivery by:
//! 1. Generating test messages on demand (per run_id)
//! 2. Sending batches to all sources
//! 3. Receiving relayed messages and verifying against expectations
//!
//! Control via HTTP API:
//! - POST /api/start        - Start a single test run
//! - POST /api/continuous   - Start continuous testing
//! - POST /api/stop         - Stop the current run
//! - GET  /api/status       - Get current run state and stats
//! - GET  /api/runs         - List all runs in database
//! - POST /api/cleanup      - Clean up a specific run's data

mod config;
mod controller;
mod generator;
mod grpc;
mod http;
mod metrics;
mod sender;
mod tracker;

use clap::Parser;
use controller::RunController;
use resilient_relay_proto::relay::relay_target_server::RelayTargetServer;
use grpc::VerificationGrpcService;
use metrics_exporter_prometheus::PrometheusBuilder;
use sender::SenderConfig;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tonic_health::server::health_reporter;
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "verification-sink")]
#[command(about = "Verification sink for exactly-once delivery validation")]
struct Args {
    /// Path to RocksDB data directory.
    #[arg(long, default_value = "/var/lib/verification")]
    data_dir: PathBuf,

    /// gRPC server address (for receiving relayed messages).
    #[arg(long, default_value = "0.0.0.0:8080")]
    grpc_addr: SocketAddr,

    /// HTTP API server address.
    #[arg(long, default_value = "0.0.0.0:8081")]
    http_addr: SocketAddr,

    /// Prometheus metrics server address.
    #[arg(long, default_value = "0.0.0.0:9090")]
    metrics_addr: SocketAddr,

    /// Base seed for message generation (combined with run_id for uniqueness).
    #[arg(long, default_value = "3735928559")] // 0xDEADBEEF
    base_seed: u64,

    /// Source endpoints (comma-separated).
    /// These are direct connections to sources, not through toxiproxy.
    /// Can also be set via SOURCE_ENDPOINTS environment variable.
    #[arg(long, value_delimiter = ',', env = "SOURCE_ENDPOINTS")]
    source_endpoints: Option<Vec<String>>,

    /// Log level (trace, debug, info, warn, error).
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Auto-start continuous testing on startup.
    #[arg(long)]
    auto_continuous: bool,

    /// Default total messages per run (for auto-start).
    #[arg(long, default_value = "1000000")]
    default_total_messages: u64,

    /// Default batch size (for auto-start).
    #[arg(long, default_value = "10000")]
    default_batch_size: usize,
}

fn parse_log_level(s: &str) -> Level {
    match s.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" | "warning" => Level::WARN,
        "error" => Level::ERROR,
        _ => {
            eprintln!("Unknown log level '{}', defaulting to 'info'", s);
            Level::INFO
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Set panic hook to ensure panics are logged
    std::panic::set_hook(Box::new(|panic_info| {
        let backtrace = std::backtrace::Backtrace::force_capture();
        eprintln!("PANIC: {}", panic_info);
        eprintln!("Backtrace:\n{}", backtrace);
    }));

    let args = Args::parse();

    // Initialize logging
    let log_level = parse_log_level(&args.log_level);
    let subscriber = FmtSubscriber::builder()
        .with_max_level(log_level)
        .with_target(true)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    info!("Starting verification sink (build: {})", env!("CARGO_PKG_VERSION"));
    info!("Build timestamp: {} (if you see this, the new code is deployed)",
          option_env!("BUILD_TIMESTAMP").unwrap_or("dev"));
    info!("Data directory: {:?}", args.data_dir);
    info!("HTTP API: http://{}", args.http_addr);
    info!("gRPC: {}", args.grpc_addr);

    // Create data directory if it doesn't exist
    std::fs::create_dir_all(&args.data_dir)?;

    // Start Prometheus metrics server
    PrometheusBuilder::new()
        .with_http_listener(args.metrics_addr)
        .install()
        .map_err(|e| anyhow::anyhow!("Failed to install Prometheus exporter: {}", e))?;
    info!("Prometheus metrics server started on {}", args.metrics_addr);

    // Get source endpoints
    let source_endpoints = args.source_endpoints.unwrap_or_else(|| {
        SenderConfig::default().source_endpoints
    });

    // Create the run controller (no disk I/O needed for message generation)
    let controller = RunController::new(
        source_endpoints,
        args.base_seed,
    );

    // Create gRPC service that routes to current run's tracker
    let grpc_service = VerificationGrpcService::new(controller.clone());

    // Create gRPC health service
    let (mut health_reporter, health_service) = health_reporter();
    health_reporter
        .set_serving::<RelayTargetServer<VerificationGrpcService>>()
        .await;

    // Start gRPC server in background
    let grpc_addr = args.grpc_addr;
    let grpc_handle = tokio::spawn(async move {
        info!("Starting gRPC server on {}", grpc_addr);

        const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024; // 256MB

        let result = tonic::transport::Server::builder()
            .add_service(health_service)
            .add_service(
                RelayTargetServer::new(grpc_service)
                    .max_decoding_message_size(MAX_MESSAGE_SIZE)
                    .max_encoding_message_size(MAX_MESSAGE_SIZE),
            )
            .serve(grpc_addr)
            .await;

        if let Err(ref e) = result {
            tracing::error!("gRPC server failed: {}", e);
        }
        result
    });

    // Give gRPC server time to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Start HTTP API server in background thread with proper error handling
    let http_addr = args.http_addr;
    let controller_clone = controller.clone();
    let (http_ready_tx, http_ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();

    std::thread::spawn(move || {
        // Catch panics in HTTP thread
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let rt = actix_rt::Runtime::new().expect("Failed to create actix runtime");
            rt.block_on(async move {
                let app_state = actix_web::web::Data::new(http::AppState {
                    controller: controller_clone,
                });

                let server = actix_web::HttpServer::new(move || {
                    actix_web::App::new()
                        .app_data(app_state.clone())
                        .configure(http::configure)
                })
                .bind(http_addr);

                match server {
                    Ok(server) => {
                        // Signal that we've bound successfully
                        let _ = http_ready_tx.send(Ok(()));
                        server.run().await.expect("HTTP server error");
                    }
                    Err(e) => {
                        let _ = http_ready_tx.send(Err(format!("Failed to bind HTTP server: {}", e)));
                    }
                }
            });
        }));

        if let Err(e) = result {
            eprintln!("HTTP server thread panicked: {:?}", e);
        }
    });

    // Wait for HTTP server to be ready (with timeout)
    match http_ready_rx.recv_timeout(Duration::from_secs(5)) {
        Ok(Ok(())) => info!("HTTP API server started on {}", args.http_addr),
        Ok(Err(e)) => {
            tracing::error!("HTTP server failed to start: {}", e);
            return Err(anyhow::anyhow!("HTTP server failed: {}", e));
        }
        Err(_) => {
            tracing::error!("HTTP server startup timed out");
            return Err(anyhow::anyhow!("HTTP server startup timed out"));
        }
    }
    info!("");
    info!("=== API Endpoints ===");
    info!("POST /api/start        - Start a single test run");
    info!("POST /api/continuous   - Start continuous testing");
    info!("POST /api/stop         - Stop the current run");
    info!("GET  /api/status       - Get current run state and stats");
    info!("GET  /api/runs         - List all runs in database");
    info!("GET  /api/history      - Get history of completed runs");
    info!("POST /api/cleanup      - Clean up a specific run's data");
    info!("");

    // Spawn heartbeat task to prove the process is alive
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        loop {
            interval.tick().await;
            info!("Heartbeat: verification-sink is alive");
        }
    });

    // Auto-start continuous mode if requested
    if args.auto_continuous {
        info!("Auto-starting continuous testing...");
        tokio::time::sleep(Duration::from_secs(2)).await;

        let params = controller::RunParams {
            total_messages: args.default_total_messages,
            batch_size: args.default_batch_size,
            ..Default::default()
        };

        if let Err(e) = controller.start_continuous(params).await {
            tracing::error!("Failed to auto-start continuous: {}", e);
        }
    }

    // Wait for gRPC server (runs forever unless error)
    match grpc_handle.await {
        Ok(Ok(())) => {
            tracing::error!("gRPC server exited normally - THIS SHOULD NOT HAPPEN");
        }
        Ok(Err(e)) => {
            tracing::error!("gRPC server error: {}", e);
        }
        Err(e) => {
            tracing::error!("gRPC server task panicked: {}", e);
        }
    }

    tracing::error!("Main exiting");
    Ok(())
}
