//! Resilient Relay Node Binary
//!
//! A RAFT-replicated message relay service that:
//! - Reads messages from a network producer
//! - Deduplicates using content-hash
//! - Relays to a remote gRPC service
//!
//! ## Configuration
//!
//! Configuration is loaded from a YAML file (typically mounted from a ConfigMap):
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
//! sink:
//!   target: "http://upstream-service:8080"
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
//!
//! ## Health Endpoints
//!
//! The node exposes health check endpoints for Kubernetes integration:
//! - `GET /healthz` - Liveness probe
//! - `GET /readyz` - Readiness probe
//! - `GET /status` - Detailed status

mod config;
mod health;
mod injection;

use clap::Parser;
use config::Config;
use resilient_relay_core::metrics::{self, DURATION_BUCKETS, MESSAGE_SIZE_BUCKETS};
use resilient_relay_core::raft::eligibility::run_eligibility_monitor;
use resilient_relay_core::raft::network::request_join_cluster;
use resilient_relay_core::raft::server::RaftServer;
use resilient_relay_core::{
    ConfiguredSource, GrpcSink, GrpcSinkConfig, InjectionSource, LeadershipEligibility,
    MessageSizeDistribution, QueueConfig, RaftNode, RaftNodeConfig, RateMode, RelayService,
    TestSource, TestSourceConfig,
};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn, Level};
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "resilient-relay")]
#[command(about = "RAFT-replicated message relay service")]
struct Args {
    /// Path to the configuration file.
    #[arg(long, env = "CONFIG_FILE", default_value = "/etc/relay/config.yaml")]
    config: PathBuf,

    /// Initialize the cluster (only run on one node, once).
    #[arg(long)]
    init_cluster: bool,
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
    let args = Args::parse();

    // Load configuration from file
    let config = Config::load_from(&args.config)
        .map_err(|e| anyhow::anyhow!("{}", e))?;

    // Initialize logging
    let log_level = parse_log_level(&config.log_level);
    let subscriber = FmtSubscriber::builder()
        .with_max_level(log_level)
        .with_target(true)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;

    // Get node ID from config or derive from hostname
    let node_id = config.node_id.unwrap_or_else(|| {
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "node-0".to_string());
        let ordinal: u64 = hostname
            .rsplit('-')
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let id = ordinal + 1; // Avoid node_id=0
        info!("Derived node ID {} from hostname '{}' (ordinal={})", id, hostname, ordinal);
        id
    });

    // Clear any existing Raft state on startup (ephemeral storage mode)
    if config.data_dir.exists() {
        if let Ok(entries) = std::fs::read_dir(&config.data_dir) {
            if entries.count() > 0 {
                info!("Clearing previous Raft state from {:?}", config.data_dir);
                if let Ok(entries) = std::fs::read_dir(&config.data_dir) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if path.is_dir() {
                            if let Err(e) = std::fs::remove_dir_all(&path) {
                                warn!("Failed to remove {:?}: {}", path, e);
                            }
                        } else if let Err(e) = std::fs::remove_file(&path) {
                            warn!("Failed to remove {:?}: {}", path, e);
                        }
                    }
                }
            }
        }
    }

    // Create data directory
    std::fs::create_dir_all(&config.data_dir)?;

    info!("Starting resilient-relay node {}", node_id);
    info!("Loaded configuration from {:?}", args.config);

    // Set up Prometheus metrics exporter
    if config.metrics.enabled {
        PrometheusBuilder::new()
            .set_buckets_for_metric(
                Matcher::Suffix("_duration_seconds".to_string()),
                DURATION_BUCKETS,
            )
            .map_err(|e| anyhow::anyhow!("Failed to set duration buckets: {}", e))?
            .set_buckets_for_metric(
                Matcher::Suffix("_size_bytes".to_string()),
                MESSAGE_SIZE_BUCKETS,
            )
            .map_err(|e| anyhow::anyhow!("Failed to set size buckets: {}", e))?
            .with_http_listener(config.metrics.addr)
            .install()
            .map_err(|e| anyhow::anyhow!("Failed to install Prometheus exporter: {}", e))?;

        // Register process metrics
        let process_collector = metrics_process::Collector::default();
        process_collector.describe();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                interval.tick().await;
                process_collector.collect();
            }
        });

        metrics::register_build_info(env!("CARGO_PKG_VERSION"), env!("GIT_COMMIT"));

        info!(
            "Prometheus metrics server started on {} (version={}, commit={})",
            config.metrics.addr,
            env!("CARGO_PKG_VERSION"),
            env!("GIT_COMMIT")
        );
    }

    // Get the Raft advertise address
    let raft_advertise = config.raft_advertise();

    // Build node configuration
    let queue_config: QueueConfig = config.to_raft_queue_config().into();
    let mut node_config =
        RaftNodeConfig::single_node(node_id, raft_advertise.clone(), &config.data_dir)
            .with_queue_config(queue_config);

    for peer in &config.raft.peers {
        node_config = node_config.with_peer(peer.id, peer.addr.clone());
    }

    // Create the RAFT node
    info!("Creating RAFT node at {}", raft_advertise);
    let node = Arc::new(
        RaftNode::new(node_config)
            .await
            .map_err(|e| anyhow::anyhow!("{}", e))?,
    );

    // Start the RAFT RPC server
    let raft_server = RaftServer::new(node.raft(), node.node_id());

    let raft_addr = config.raft.addr;
    info!("Starting RAFT RPC server on {}", raft_addr);
    const MAX_MESSAGE_SIZE: usize = 256 * 1024 * 1024;
    let raft_server_handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(
                resilient_relay_proto::raft::raft_service_server::RaftServiceServer::new(raft_server)
                    .max_decoding_message_size(MAX_MESSAGE_SIZE)
                    .max_encoding_message_size(MAX_MESSAGE_SIZE),
            )
            .serve(raft_addr)
            .await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Create leadership eligibility tracker
    let eligibility = Arc::new(LeadershipEligibility::new());
    info!(
        "Leadership eligibility tracking enabled (delay: {}ms)",
        eligibility.eligibility_delay_ms()
    );

    // Start the health check HTTP server
    let health_node = node.clone();
    let health_eligibility = eligibility.clone();
    let health_addr = config.health.addr;
    let health_server_handle = std::thread::spawn(move || {
        let rt = actix_rt::Runtime::new().expect("Failed to create actix runtime");
        rt.block_on(async move {
            if let Err(e) = health::serve_health_with_eligibility(
                health_addr,
                health_node,
                Some(health_eligibility),
            )
            .await
            {
                warn!("Health server error: {}", e);
            }
        });
    });

    // Handle cluster joining/initialization
    let has_peers = !config.raft.peers.is_empty();

    if has_peers {
        info!("Attempting to join existing cluster as learner...");
        let mut joined = false;

        const MAX_JOIN_DURATION_SECS: u64 = 30;
        const RETRY_INTERVAL_SECS: u64 = 2;
        let join_deadline = std::time::Instant::now() + Duration::from_secs(MAX_JOIN_DURATION_SECS);
        let mut attempt = 0;

        while std::time::Instant::now() < join_deadline && !joined {
            attempt += 1;
            if attempt > 1 {
                info!("Join attempt {}, waiting {}s before retry...", attempt, RETRY_INTERVAL_SECS);
                tokio::time::sleep(Duration::from_secs(RETRY_INTERVAL_SECS)).await;
            }

            for peer in &config.raft.peers {
                info!("Trying to join via peer {} at {}", peer.id, peer.addr);
                if let Some(result) = request_join_cluster(&peer.addr, node_id, &raft_advertise).await {
                    if result.success {
                        info!("Successfully joined cluster via peer {}", peer.id);
                        joined = true;
                        break;
                    } else if let Some(leader_addr) = result.leader_addr {
                        info!("Redirected to leader at {}", leader_addr);
                        if let Some(leader_result) =
                            request_join_cluster(&leader_addr, node_id, &raft_advertise).await
                        {
                            if leader_result.success {
                                info!("Successfully joined cluster via leader");
                                joined = true;
                                break;
                            } else {
                                warn!("Failed to join via leader: {:?}", leader_result.error);
                            }
                        }
                    } else {
                        warn!("Failed to join via peer {}: {:?}", peer.id, result.error);
                    }
                } else {
                    warn!("Peer {} unreachable", peer.id);
                }
            }
        }

        if !joined {
            info!("Could not join existing cluster, attempting to initialize...");
            node.initialize_cluster()
                .await
                .map_err(|e| anyhow::anyhow!("{}", e))?;
        }
    } else if args.init_cluster {
        info!("Initializing cluster...");
        node.initialize_cluster()
            .await
            .map_err(|e| anyhow::anyhow!("{}", e))?;
    }

    // Wait for leader election
    info!("Waiting for leader election...");
    if let Some(leader) = node.wait_for_leader(Duration::from_secs(30)).await {
        info!("Leader elected: node {}", leader);

        match node.report_capabilities().await {
            Ok(_) => info!("Reported node capabilities"),
            Err(e) => warn!("Failed to report capabilities: {}", e),
        }
    } else {
        info!("No leader yet, will report capabilities when leader is available");
    }

    // Create the message source based on config
    let (source, injection_sender) = match &config.source.producer {
        crate::config::SourceProducer::Test {
            mean_rps,
            mode,
            size_distribution,
            deterministic_rate,
            shared_seed,
        } => {
            let rate_mode = match mode {
                crate::config::RateModeConfig::Constant => RateMode::Constant,
                crate::config::RateModeConfig::Periodic {
                    period_secs,
                    amplitude_rps,
                } => RateMode::Periodic {
                    period_secs: *period_secs,
                    amplitude_rps: *amplitude_rps,
                },
            };

            info!(
                "Message source: test (mean_rps={}, mode={:?})",
                mean_rps, rate_mode
            );

            let size_dist = size_distribution.as_ref().map(|sd| {
                info!(
                    "Message size distribution: {} - {} bytes, pareto_alpha={}",
                    sd.min_bytes, sd.max_bytes, sd.pareto_alpha
                );
                MessageSizeDistribution {
                    min_bytes: sd.min_bytes,
                    max_bytes: sd.max_bytes,
                    pareto_alpha: sd.pareto_alpha,
                }
            });

            info!(
                "Message generation: deterministic_rate={:.1}%, shared_seed={:#x}",
                deterministic_rate * 100.0,
                shared_seed
            );

            let source_config = TestSourceConfig {
                mean_rps: *mean_rps,
                mode: rate_mode,
                host_id: format!("node-{}", node_id),
                size_distribution: size_dist,
                deterministic_rate: *deterministic_rate,
                shared_seed: *shared_seed,
                ..Default::default()
            };
            (ConfiguredSource::Test(TestSource::new(source_config)), None)
        }
        crate::config::SourceProducer::Injection => {
            info!("Message source: injection (messages received via gRPC on port 8082)");
            let injection_source = InjectionSource::new("injection");
            let sender = injection_source.sender();
            (ConfiguredSource::Injection(injection_source), Some(sender))
        }
    };

    // Load relay auth token from file if specified
    let relay_auth_token = if let Some(ref token_file) = config.sink.token_file {
        let token = std::fs::read_to_string(token_file).map_err(|e| {
            anyhow::anyhow!("Failed to read relay token file {:?}: {}", token_file, e)
        })?;
        let token = token.trim().to_string();
        if token.is_empty() {
            return Err(anyhow::anyhow!(
                "Relay token file {:?} is empty",
                token_file
            ));
        }
        info!("Loaded relay authentication token from {:?}", token_file);
        Some(token)
    } else {
        None
    };

    // Create the relay sink
    let sink_config = GrpcSinkConfig {
        endpoint: config.sink.target.clone(),
        auth_token: relay_auth_token,
        ..Default::default()
    };
    let sink = GrpcSink::new(sink_config);

    // Create and run the relay service
    let mut service_config = config.to_relay_service_config();
    if service_config.buffer_type == "disk" && service_config.buffer_path.is_none() {
        service_config.buffer_path = Some(config.data_dir.join("buffer"));
    }

    let service = Arc::new(RelayService::new(
        service_config,
        node.clone(),
        source,
        sink,
    ));

    // Start the leadership eligibility monitor
    let monitor_eligibility = eligibility.clone();
    let monitor_buffer = service.local_buffer();
    let monitor_raft = node.raft();
    let monitor_node = node.clone();
    let leader_check_node = node.clone();
    tokio::spawn(async move {
        run_eligibility_monitor(
            monitor_eligibility,
            monitor_buffer,
            move |hash| {
                let queue_state = monitor_node.queue_state();
                let guard = queue_state.read();
                guard.would_be_duplicate(&hash.to_vec())
            },
            move |enabled| {
                monitor_raft.runtime_config().elect(enabled);
            },
            move || leader_check_node.current_leader().is_some(),
            Duration::from_secs(1),
        )
        .await;
    });

    // Start the message injection service (only when in injection mode)
    if let Some(sender) = injection_sender {
        let injection_host_id = format!("node-{}", node_id);
        let injection_addr = std::net::SocketAddr::from(([0, 0, 0, 0], 8082));
        tokio::spawn(async move {
            if let Err(e) = injection::serve_injection(injection_addr, sender, injection_host_id).await {
                warn!("Injection service error: {}", e);
            }
        });
    }

    info!("Starting relay service...");

    // Handle shutdown signals
    let service_for_shutdown = service.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        info!("Received shutdown signal");
        service_for_shutdown.shutdown();
    });

    // Run the service
    service
        .run()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e))?;

    // Cleanup
    node.shutdown()
        .await
        .map_err(|e| anyhow::anyhow!("{}", e))?;
    raft_server_handle.abort();
    drop(health_server_handle);

    info!("Shutdown complete");
    Ok(())
}
