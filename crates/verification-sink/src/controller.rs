//! Run controller for managing verification test runs.
//!
//! Provides an async state machine that can:
//! - Start single test runs with fresh inputs
//! - Run continuous tests (loop forever with fresh inputs each iteration)
//! - Stop running tests gracefully
//! - Clean up old run data

use crate::generator::{Generator, GeneratorConfig};
use crate::metrics;
use crate::sender::{Sender, SenderConfig};
use crate::tracker::{Orchestrator, Tracker, TrackerConfig, VerificationReport};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

/// State of the run controller.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// No test running, ready to start.
    Idle,
    /// Generating batches for a run.
    Generating { run_id: String, progress: u64, total: u64 },
    /// Running a test.
    Running { run_id: String, batches_sent: u64, batches_verified: u64, total: u64 },
    /// Test completed successfully.
    Completed { run_id: String, report: RunReport },
    /// Test failed.
    Failed { run_id: String, error: String },
    /// Continuous mode active.
    Continuous { current_run_id: String, runs_completed: u64, runs_failed: u64 },
}

/// Summary report of a completed run.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RunReport {
    pub batches_total: u64,
    pub batches_verified: u64,
    pub batches_failed: u64,
    pub send_failures: u64,
    pub total_duplicates: u64,
    pub node_unique_sent: u64,
    pub node_unique_received: u64,
    pub node_unique_missing: u64,
    pub duration_secs: f64,
    pub success: bool,
}

impl From<&VerificationReport> for RunReport {
    fn from(r: &VerificationReport) -> Self {
        Self {
            batches_total: r.batches_total,
            batches_verified: r.batches_verified,
            batches_failed: r.batches_failed,
            send_failures: r.send_failures,
            total_duplicates: r.total_duplicates,
            node_unique_sent: r.node_unique_sent,
            node_unique_received: r.node_unique_received,
            node_unique_missing: r.node_unique_missing,
            duration_secs: r.duration.as_secs_f64(),
            success: r.success(),
        }
    }
}

/// Parameters for starting a test run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunParams {
    /// Total messages to generate (default: 1_000_000).
    #[serde(default = "default_total_messages")]
    pub total_messages: u64,
    /// Messages per batch (default: 10_000).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Batches to generate ahead (default: 5).
    #[serde(default = "default_pipeline_ahead")]
    pub pipeline_ahead: u64,
    /// Batch timeout in seconds (default: 300).
    #[serde(default = "default_batch_timeout")]
    pub batch_timeout_secs: u64,
    /// Clean up after completion (default: true).
    #[serde(default = "default_cleanup")]
    pub cleanup: bool,
}

fn default_total_messages() -> u64 { 1_000_000 }
fn default_batch_size() -> usize { 10_000 }
fn default_pipeline_ahead() -> u64 { 5 }
fn default_batch_timeout() -> u64 { 300 }
fn default_cleanup() -> bool { true }

impl Default for RunParams {
    fn default() -> Self {
        Self {
            total_messages: default_total_messages(),
            batch_size: default_batch_size(),
            pipeline_ahead: default_pipeline_ahead(),
            batch_timeout_secs: default_batch_timeout(),
            cleanup: default_cleanup(),
        }
    }
}

/// Run controller that manages verification test runs.
pub struct RunController {
    /// Source endpoints for sending messages.
    source_endpoints: Vec<String>,
    /// Base seed for message generation.
    base_seed: u64,
    /// Current state.
    state: RwLock<RunState>,
    /// Flag to signal stop.
    stop_flag: AtomicBool,
    /// Current tracker (if running).
    current_tracker: RwLock<Option<Arc<Tracker>>>,
    /// Channel to send commands to the run loop.
    command_tx: mpsc::Sender<RunCommand>,
    /// History of completed runs.
    run_history: RwLock<Vec<(String, RunReport)>>,
}

/// Maximum number of completed runs to keep in history.
const MAX_HISTORY: usize = 100;

enum RunCommand {
    StartSingle(RunParams),
    StartContinuous(RunParams),
    Stop,
}

impl RunController {
    /// Create a new run controller.
    pub fn new(
        source_endpoints: Vec<String>,
        base_seed: u64,
    ) -> Arc<Self> {
        let (command_tx, command_rx) = mpsc::channel(16);

        let controller = Arc::new(Self {
            source_endpoints,
            base_seed,
            state: RwLock::new(RunState::Idle),
            stop_flag: AtomicBool::new(false),
            current_tracker: RwLock::new(None),
            command_tx,
            run_history: RwLock::new(Vec::new()),
        });

        // Spawn the run loop
        let controller_clone = controller.clone();
        tokio::spawn(async move {
            controller_clone.run_loop(command_rx).await;
        });

        // Spawn metrics update loop
        let controller_metrics = controller.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                if let Some(stats) = controller_metrics.current_stats() {
                    metrics::update_tracker_metrics(&stats);
                }
            }
        });

        controller
    }

    /// Get current state.
    pub fn state(&self) -> RunState {
        self.state.read().clone()
    }

    /// Get current tracker stats (if running).
    pub fn current_stats(&self) -> Option<crate::tracker::TrackerStats> {
        self.current_tracker.read().as_ref().map(|t| t.stats())
    }

    /// Record a received message (routes to current tracker).
    /// Called from the gRPC handler.
    pub fn record_received(&self, content_hash: resilient_relay_core::ContentHash) {
        if let Some(tracker) = self.current_tracker.read().as_ref() {
            tracker.record_received(content_hash);
        }
    }

    /// Get run history.
    pub fn history(&self) -> Vec<(String, RunReport)> {
        self.run_history.read().clone()
    }

    /// Record a run in history, pruning old entries if needed.
    fn record_history(&self, run_id: String, report: RunReport) {
        let mut history = self.run_history.write();
        history.push((run_id, report));
        if history.len() > MAX_HISTORY {
            let drain_count = history.len() - MAX_HISTORY;
            history.drain(..drain_count);
        }
    }

    /// Start a single test run.
    pub async fn start(&self, params: RunParams) -> Result<String, String> {
        let state = self.state.read().clone();
        match state {
            RunState::Idle | RunState::Completed { .. } | RunState::Failed { .. } => {}
            _ => return Err(format!("Cannot start: currently {:?}", state)),
        }

        let run_id = generate_run_id();
        self.command_tx
            .send(RunCommand::StartSingle(params))
            .await
            .map_err(|e| format!("Failed to send command: {}", e))?;

        Ok(run_id)
    }

    /// Start continuous testing.
    pub async fn start_continuous(&self, params: RunParams) -> Result<(), String> {
        let state = self.state.read().clone();
        match state {
            RunState::Idle | RunState::Completed { .. } | RunState::Failed { .. } => {}
            _ => return Err(format!("Cannot start: currently {:?}", state)),
        }

        self.command_tx
            .send(RunCommand::StartContinuous(params))
            .await
            .map_err(|e| format!("Failed to send command: {}", e))?;

        Ok(())
    }

    /// Stop the current run.
    pub async fn stop(&self) -> Result<(), String> {
        self.stop_flag.store(true, Ordering::SeqCst);
        self.command_tx
            .send(RunCommand::Stop)
            .await
            .map_err(|e| format!("Failed to send stop command: {}", e))?;
        Ok(())
    }

    /// List all runs (returns history of completed runs since we don't persist).
    pub fn list_runs(&self) -> Result<Vec<String>, String> {
        Ok(self.run_history.read().iter().map(|(id, _)| id.clone()).collect())
    }

    /// Cleanup is now a no-op since we don't persist anything.
    pub fn cleanup_run(&self, run_id: &str) -> Result<(), String> {
        info!("Cleanup called for run_id={} (no-op, nothing to clean)", run_id);
        Ok(())
    }

    /// The main run loop that processes commands.
    async fn run_loop(self: Arc<Self>, mut command_rx: mpsc::Receiver<RunCommand>) {
        while let Some(cmd) = command_rx.recv().await {
            match cmd {
                RunCommand::StartSingle(params) => {
                    self.stop_flag.store(false, Ordering::SeqCst);
                    self.execute_single_run(params).await;
                }
                RunCommand::StartContinuous(params) => {
                    self.stop_flag.store(false, Ordering::SeqCst);
                    self.execute_continuous(params).await;
                }
                RunCommand::Stop => {
                    // Stop flag already set, just update state
                    let state = self.state.read().clone();
                    if !matches!(state, RunState::Idle) {
                        info!("Stop requested, will halt after current batch");
                    }
                }
            }
        }
    }

    /// Execute a single test run.
    async fn execute_single_run(&self, params: RunParams) {
        let run_id = generate_run_id();
        info!("Starting single run: {}", run_id);

        match self.run_test(&run_id, &params).await {
            Ok(report) => {
                let run_report = RunReport::from(&report);
                let success = run_report.success;

                self.record_history(run_id.clone(), run_report.clone());

                if success {
                    info!("Run {} completed successfully", run_id);
                    *self.state.write() = RunState::Completed {
                        run_id: run_id.clone(),
                        report: run_report,
                    };
                } else {
                    warn!("Run {} completed with failures", run_id);
                    *self.state.write() = RunState::Completed {
                        run_id: run_id.clone(),
                        report: run_report,
                    };
                }

                // Drop tracker before cleanup to release RocksDB lock
                *self.current_tracker.write() = None;

                // Cleanup if requested
                if params.cleanup {
                    if let Err(e) = self.cleanup_run(&run_id) {
                        warn!("Failed to cleanup run {}: {}", run_id, e);
                    }
                }
            }
            Err(e) => {
                error!("Run {} failed: {}", run_id, e);
                *self.current_tracker.write() = None;
                *self.state.write() = RunState::Failed {
                    run_id,
                    error: e,
                };
            }
        }
    }

    /// Execute continuous testing.
    async fn execute_continuous(&self, params: RunParams) {
        info!("Starting continuous testing");
        let mut runs_completed = 0u64;
        let mut runs_failed = 0u64;

        while !self.stop_flag.load(Ordering::SeqCst) {
            let run_id = generate_run_id();

            *self.state.write() = RunState::Continuous {
                current_run_id: run_id.clone(),
                runs_completed,
                runs_failed,
            };

            info!("Continuous mode: starting run {} (completed={}, failed={})",
                  run_id, runs_completed, runs_failed);

            match self.run_test(&run_id, &params).await {
                Ok(report) => {
                    let run_report = RunReport::from(&report);
                    self.record_history(run_id.clone(), run_report.clone());

                    if run_report.success {
                        runs_completed += 1;
                        info!("Continuous mode: run {} passed", run_id);
                    } else {
                        runs_failed += 1;
                        warn!("Continuous mode: run {} had failures", run_id);
                    }
                }
                Err(e) => {
                    runs_failed += 1;
                    error!("Continuous mode: run {} error: {}", run_id, e);
                }
            }

            // Drop tracker before cleanup to release RocksDB lock
            *self.current_tracker.write() = None;

            // Always cleanup in continuous mode to avoid filling disk
            if let Err(e) = self.cleanup_run(&run_id) {
                warn!("Failed to cleanup run {}: {}", run_id, e);
            }

            // Brief pause between runs
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        info!("Continuous testing stopped: {} completed, {} failed", runs_completed, runs_failed);
        *self.state.write() = RunState::Idle;
    }

    /// Execute a single test run and return the report.
    async fn run_test(&self, run_id: &str, params: &RunParams) -> Result<VerificationReport, String> {
        // Create generator (purely in-memory, no disk I/O)
        let generator_config = GeneratorConfig {
            total_messages: params.total_messages,
            batch_size: params.batch_size,
            base_seed: self.base_seed,
            run_id: run_id.to_string(),
            pipeline_ahead: params.pipeline_ahead,
        };

        let generator = Arc::new(Generator::new(generator_config));

        // Create tracker
        let tracker_config = TrackerConfig {
            batch_timeout: Duration::from_secs(params.batch_timeout_secs),
            ..Default::default()
        };
        let tracker = Arc::new(Tracker::new(tracker_config, generator.clone()));

        // Store for status queries
        *self.current_tracker.write() = Some(tracker.clone());

        // Update state
        *self.state.write() = RunState::Running {
            run_id: run_id.to_string(),
            batches_sent: 0,
            batches_verified: 0,
            total: generator.total_batches(),
        };

        // Create sender
        let sender_config = SenderConfig {
            source_endpoints: self.source_endpoints.clone(),
            ..Default::default()
        };
        let sender = Sender::new(sender_config);

        // Run orchestrator
        let mut orchestrator = Orchestrator::new(tracker, sender);
        orchestrator.run().await
    }
}

/// Generate a unique run ID based on timestamp.
fn generate_run_id() -> String {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("{:x}", timestamp)
}
