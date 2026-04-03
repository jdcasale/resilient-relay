# Resilient Relay

A RAFT-replicated message relay for high-availability message forwarding with exactly-once(ish*) delivery semantics.

## Problem Statement

You have:
- **Message source(s) with no replay capability** (e.g., network traffic taps, hardware sensors, event streams)
- **A downstream service** that needs these messages (e.g., Kafka, cloud storage, analytics pipeline)
- **High availability requirements** — no message loss during upgrades or node failures
- **Exactly-once (ish\*) delivery needs** — duplicates are costly or dangerous.
  - **NB:** None of this is formally verified (including the underlying RAFT library). Don't use this for like, financial
    transactions or safety-critical stuff. This is a project written and maintained by one guy.

Traditional approaches fail because:
- Single relay = single point of failure
- Active-passive = message loss during failover
- Active-active without coordination = duplicates

Resilient Relay solves this with RAFT consensus: all nodes receive messages, but only committed messages are forwarded downstream exactly once.

## Architecture

```
     ┌──────────────┐
     │ Message      │
     │ Source       │──────────────────────────────────────┐
     │ (tap, sensor)│                                      │
     └──────┬───────┘                                      │
            │ (listened by all nodes)                      │
            ▼                                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                         RAFT Cluster                                │
│  ┌─────────────┐      ┌─────────────┐      ┌─────────────┐        │
│  │   Node 0    │◄────►│   Node 1    │◄────►│   Node 2    │        │
│  │  (Leader)   │      │ (Follower)  │      │ (Follower)  │        │
│  │             │      │             │      │             │        │
│  │ ┌─────────┐ │      │ ┌─────────┐ │      │ ┌─────────┐ │        │
│  │ │ Local   │ │      │ │ Local   │ │      │ │ Local   │ │        │
│  │ │ Buffer  │ │      │ │ Buffer  │ │      │ │ Buffer  │ │        │
│  │ └────┬────┘ │      │ └────┬────┘ │      │ └────┬────┘ │        │
│  │      │      │      │      │      │      │      │      │        │
│  │      ▼      │      │      │      │      │      │      │        │
│  │ ┌─────────┐ │      │      │      │      │      │      │        │
│  │ │ RAFT    │◄├──────┼──────┴──────┼──────┼──────┘      │        │
│  │ │ Log     │ │      │ (forwarded  │      │             │        │
│  │ └────┬────┘ │      │  to leader) │      │             │        │
│  │      │      │      │             │      │             │        │
│  └──────┼──────┘      └─────────────┘      └─────────────┘        │
│         │                                                          │
│         │ (only leader relays)                                     │
└─────────┼──────────────────────────────────────────────────────────┘
          │
          ▼
┌──────────────────┐
│  Downstream Sink │
│  (Kafka, S3,     │
│   HTTP, etc.)    │
└──────────────────┘
```

### How It Works

1. **All nodes** listen to the message source and buffer messages locally
2. **Followers** if they get messages that, after a timeout, have not been seen by the leader, forward those messages to the leader
3. **Leader** deduplicates, sequences, and commits messages through RAFT
4. **Only the leader** relays committed messages to the downstream sink
5. **Transactional commits** ensure exactly-once delivery to the sink

## Quick Start

### Prerequisites

- Nix with flakes enabled

### Build

```bash
# With Cargo
cargo build --release

# With Nix
nix build

# Container image (built with Nix, loaded to Docker daemon)
nix run .#packages.x86_64-linux.docker
```

## Configuration

Configuration via YAML file or environment variables:

```yaml
node_id: 0

raft:
  addr: "0.0.0.0:9000"
  advertise: "http://relay-0.relay:9000"
  peers:
    - id: 1
      addr: "http://relay-1.relay:9000"
    - id: 2
      addr: "http://relay-2.relay:9000"

local_buffer:
  max_messages: 10_000_000
  drain_interval_ms: 100
  drain_batch_size: 1000

sink:
  target: "http://downstream:8080"
  timeout_ms: 30000
  adaptive_batching: true

source:
  source_type: injection  # or: tap, file
  environment: "prod"

data_dir: "/var/lib/resilient-relay"
log_level: "info"
```

### Environment Overrides

```bash
RELAY_NODE_ID=0
RELAY_RAFT_ADDR=0.0.0.0:9000
RELAY_SINK_TARGET=http://kafka-proxy:8080
RELAY_DATA_DIR=/data
```

## Deployment

### Kubernetes

```bash
kubectl create namespace resilient-relay
kubectl apply -f deploy/k8s/

# Watch cluster formation
kubectl get pods -n resilient-relay -w

# Check logs
kubectl logs -l app.kubernetes.io/name=resilient-relay -n resilient-relay -f
```

The StatefulSet provides:
- Stable network identities (`relay-0`, `relay-1`, `relay-2`)
- Persistent volumes for RAFT log and local buffer

### Ports

| Port | Purpose |
|------|---------|
| 8081 | Health checks (`/healthz`, `/readyz`) |
| 8082 | Message injection (gRPC) |
| 9000 | RAFT consensus (gRPC) |
| 9090 | Prometheus metrics |

## Observability

### Prometheus Metrics

Key metrics exported:
- `relay_messages_received_total` — Messages received from source
- `relay_messages_relayed_total` — Messages delivered to sink
- `relay_messages_deduplicated_total` — Duplicate messages filtered
- `relay_raft_commits_total` — RAFT log commits
- `relay_leader_changes_total` — Leader elections
- `relay_buffer_size` — Local buffer depth

### Grafana Dashboards

Pre-built dashboards in `deploy/grafana/`:
- **Resilient Relay Dashboard** — Cluster health, throughput, latency
- **Sink Dashboard** — Downstream delivery metrics

## Testing

```bash
# Unit and integration tests
cargo test

# Simulation tests (deterministic network simulation with turmoil)
cargo test -p resilient-relay-simulation

# Specific test suites
cargo test -p resilient-relay-simulation chaos      # Chaos/failure injection
cargo test -p resilient-relay-simulation exactly    # Exactly-once verification
cargo test -p resilient-relay-simulation partition  # Network partition handling
```

Simulation tests use [turmoil](https://github.com/tokio-rs/turmoil) for deterministic
network simulation - no real containers needed, failures are reproducible.

## Project Structure

```
crates/
├── proto/              # Protocol buffer definitions
├── relay-core/         # Core library
│   ├── src/
│   │   ├── raft/       # RAFT consensus implementation
│   │   ├── buffer.rs   # Local disk buffer
│   │   ├── sink.rs     # Downstream sink abstractions
│   │   ├── source.rs   # Message source abstractions
│   │   ├── relay.rs    # Service orchestration
│   │   └── sink_txn.rs # Transactional exactly-once
├── resilient-relay/    # CLI binary
├── simulation/         # Deterministic test framework
├── test-sink/          # Simple test sink
└── verification-sink/  # Exactly-once verification
```

## Design Documents

- [In-Flight Message Handling](docs/in-flight-message-handling.md) — Exactly-once delivery design
- [Operations Runbook](OPERATIONS.md) — Operational procedures

## License

MIT
