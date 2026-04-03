# Resilient Relay Deployment

This directory contains deployment configurations for Resilient Relay.

## Directory Structure

```
deploy/
├── docker/           # Docker Compose setup for local development
│   ├── config.yaml       # Sample relay configuration
│   ├── docker-compose.yaml
│   └── prometheus.yaml   # Prometheus scrape config
├── grafana/          # Grafana dashboard
│   ├── resilient-relay-dashboard.json
│   └── README.md
└── k8s/              # Kubernetes manifests
    ├── namespace.yaml
    ├── configmap.yaml
    ├── statefulset.yaml
    ├── service.yaml
    ├── servicemonitor.yaml
    └── poddisruptionbudget.yaml
```

## Building the Docker Image

### Using Nix (Recommended)

```bash
# Build the Docker image
nix build .#docker

# Load into Docker
docker load < result

# Or use the just command
just docker
```

### Using Docker directly

If you don't have Nix, you can use a multi-stage Dockerfile:

```bash
docker build -t resilient-relay:latest .
```

## Local Development with Docker Compose

```bash
cd deploy/docker

# Start the stack
docker compose up -d

# View logs
docker compose logs -f resilient-relay

# Access services:
# - Health: http://localhost:8081/healthz
# - Metrics: http://localhost:9090/metrics
# - Prometheus: http://localhost:9091
# - Grafana: http://localhost:3000 (admin/admin)

# Stop the stack
docker compose down
```

## Kubernetes Deployment

### Prerequisites

- Kubernetes cluster (1.24+)
- kubectl configured
- (Optional) Prometheus Operator for ServiceMonitor

### Deploy

```bash
# Apply all manifests
kubectl apply -f deploy/k8s/

# Or use just
just k8s-deploy

# Check status
kubectl -n resilient-relay get pods

# View logs
kubectl -n resilient-relay logs -f resilient-relay-0
```

### Architecture

The Kubernetes deployment uses a StatefulSet with 3 replicas:

```
┌─────────────────────────────────────────────────────────────┐
│                  resilient-relay namespace                   │
├─────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │resilient-relay-0│  │resilient-relay-1│  │resilient-relay-2│ │
│  │    (Leader)     │◄─┤   (Follower)    │◄─┤   (Follower)    │ │
│  │                 │  │                 │  │                 │ │
│  │  :8081 health   │  │  :8081 health   │  │  :8081 health   │ │
│  │  :9000 raft     │  │  :9000 raft     │  │  :9000 raft     │ │
│  │  :9090 metrics  │  │  :9090 metrics  │  │  :9090 metrics  │ │
│  └───────┬─────────┘  └───────┬─────────┘  └───────┬─────────┘ │
│          │                    │                    │           │
│          └────────────────────┴────────────────────┘           │
│                               │                                │
│                         ┌─────┴─────┐                         │
│                         │  Service  │                         │
│                         │ (headless)│                         │
│                         └───────────┘                         │
└─────────────────────────────────────────────────────────────┘
```

### Scaling

The default deployment runs 3 replicas. To change:

```bash
kubectl -n resilient-relay scale statefulset resilient-relay --replicas=5
```

Note: RAFT requires a majority for consensus, so use odd numbers (3, 5, 7).

### Rolling Updates

The StatefulSet uses `Parallel` pod management for faster updates:

```bash
# Update the image
kubectl -n resilient-relay set image statefulset/resilient-relay \
  resilient-relay=resilient-relay:new-tag

# Watch the rollout
kubectl -n resilient-relay rollout status statefulset/resilient-relay
```

### Monitoring

If you have Prometheus Operator installed, the ServiceMonitor will automatically configure scraping:

```bash
# Check ServiceMonitor
kubectl -n resilient-relay get servicemonitor

# Port-forward Prometheus
kubectl -n monitoring port-forward svc/prometheus 9090:9090
```

Import the Grafana dashboard from `deploy/grafana/resilient-relay-dashboard.json`.

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `CONFIG_FILE` | Path to config file | `/etc/relay/config.yaml` |
| `RUST_LOG` | Log level | `info` |
| `RUST_BACKTRACE` | Enable backtraces | `0` |

### Config File

See `deploy/docker/config.yaml` for a complete example.

Key settings:

| Setting | Description |
|---------|-------------|
| `node_id` | Unique node identifier (1, 2, 3, ...) |
| `raft.addr` | Address to bind RAFT RPC |
| `raft.advertise` | Address advertised to peers |
| `raft.peers` | List of peer nodes |
| `relay.target` | Upstream service URL |
| `data_dir` | Directory for RAFT state |

## Health Checks

| Endpoint | Purpose | Success |
|----------|---------|---------|
| `GET /healthz` | Liveness | `200 OK` |
| `GET /readyz` | Readiness | `200 OK` when ready |
| `GET /status` | Detailed status | JSON response |

## Troubleshooting

### Pod not starting

```bash
# Check events
kubectl -n resilient-relay describe pod resilient-relay-0

# Check init container logs
kubectl -n resilient-relay logs resilient-relay-0 -c config-init
```

### RAFT not forming cluster

```bash
# Check connectivity between pods
kubectl -n resilient-relay exec resilient-relay-0 -- \
  wget -qO- http://resilient-relay-1.resilient-relay:9000/

# Check config
kubectl -n resilient-relay exec resilient-relay-0 -- cat /etc/relay/config.yaml
```

### High memory usage

RocksDB can use significant memory. Adjust limits:

```yaml
resources:
  limits:
    memory: 2Gi
```

### Slow leader election

Check network latency between pods and ensure the RAFT port (9000) is accessible.
