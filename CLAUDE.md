# CLAUDE.md

## Project: Resilient Relay

A RAFT-replicated message relay service.

## What It Does

The problem this is designed to solve is roughly that you have:
- You have (a) message source(s) with no memory/replay capacity that can be listened to from multiple hosts.
  - e.g. a network traffic tap
- You want to forward messages from that source to some other service
  - e.g. a kafka queue 
- You want this relay to be highly-available
  - upgrades do not interrupt service/drop messages
  - individual node failures do not interrupt service/drop messages
- You want to be absolutely sure that you don't drop any messages ever
- You want to be pretty sure* that you deliver all messages at most once
  - *But not (yet) like financial-transaction sure. For this, the remote consumer needs to either be idempotent
    or needs to implement two-phase commit. I haven't gotten around to those yet.


## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    RAFT Cluster                         │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐            │
│  │ Node 0  │◄──►│ Node 1  │◄──►│ Node 2  │            │
│  │(Leader) │    │(Follower)│    │(Follower)│            │
│  └────┬────┘    └────┬────┘    └────┬────┘            │
│       │              │              │                   │
│       ▼              ▼              ▼                   │
│  ┌─────────────────────────────────────────────────┐  │
│  │              Consensus Layer                     │  │
│  └─────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
              ┌───────────────────────┐
              │   Downstream Sink     │
              │  (Kafka, Cloud, etc)  │
              └───────────────────────┘
```

## Key Files

- `flake.nix` — Nix build configuration
- `crates/relay-core/` — Core relay logic and RAFT implementation
- `deploy/k8s/` — Kubernetes manifests
- `deploy/grafana/` — Grafana dashboards for observability

## Building

### Prerequisites

- Nix with flakes enabled
- Docker (for container builds)
- Git (all files must be committed/staged for Nix builds)

### Build Docker Image

```bash
# Build and load Docker image (Linux)
nix run .#packages.x86_64-linux.docker

# For ARM (e.g., Apple Silicon building for ARM k8s)
nix run .#packages.aarch64-linux.docker

# Cross-compile from macOS to Linux (requires Docker)
docker run --rm -v "$(pwd)":/workspace -w /workspace \
  -v /var/run/docker.sock:/var/run/docker.sock \
  nixos/nix \
  sh -c 'nix run .#packages.x86_64-linux.docker \
    --extra-experimental-features "nix-command flakes"'
```

### Important: Nix Builds from Git Index

Nix builds from the git index, **not** the working directory. If you add new source files, you must stage or commit them before building:

```bash
# If you see "file not found for module X" errors:
git add -A  # Stage new files
# Then try building again
```

## Deploying to Kubernetes

```bash
# Create namespace and apply manifests
kubectl create namespace resilient-relay
kubectl apply -f deploy/k8s/

# Check status
kubectl get pods -n resilient-relay -w

# View logs
kubectl logs -l app.kubernetes.io/name=resilient-relay -n resilient-relay -f
```

### Deployment Configuration

The service deploys as a 3-replica StatefulSet:

- **StatefulSet** provides stable network identities required for RAFT
- Node 0 initializes the cluster if data directory is empty
- Other nodes join the existing cluster
- Pods start in parallel for faster cluster formation

### Ports

| Port | Purpose |
|------|---------|
| 8081 | Health checks (`/healthz`) |
| 8082 | Message injection |
| 9000 | RAFT consensus |
| 9090 | Prometheus metrics |

## Code Style

- Rust for all components
- Use structured logging (`tracing` crate)
- All async functions should be instrumented for tracing
- Errors must capture context (use `anyhow` or similar)
- Health endpoints required (`/healthz`)
- Graceful shutdown required (handle SIGTERM)

## Testing

```bash
# Run tests
cargo test

# With toxiproxy for chaos testing (requires k8s deployment)
# See deploy/k8s/toxiproxy.yaml
```
