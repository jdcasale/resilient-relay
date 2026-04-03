# Resilient Relay Operations Guide

This document contains commands for building, deploying, and debugging the resilient-relay service.

## Building

### Using Nix (Recommended)

```bash
# Build and load Docker image (Linux x86_64)
nix run .#packages.x86_64-linux.docker

# For ARM (Apple Silicon or ARM k8s)
nix run .#packages.aarch64-linux.docker
```

### Cross-Compile from macOS

If you're on macOS and need to build for Linux:

```bash
# Build inside a Nix container
docker run --rm -v "$(pwd)":/workspace -w /workspace \
  -v /var/run/docker.sock:/var/run/docker.sock \
  nixos/nix \
  sh -c 'nix run .#packages.x86_64-linux.docker \
    --extra-experimental-features "nix-command flakes"'
```

### Tagging the Image

```bash
# Tag it for easier reference (use the git commit hash)
COMMIT=$(git rev-parse --short HEAD)
docker tag resilient-relay:latest resilient-relay:$COMMIT
```

## Deploying to Kubernetes

### Prerequisites

- Kubernetes cluster (Docker Desktop, k3d, EKS, etc.)
- `kubectl` configured to use your cluster

### Initial Setup

```bash
# Create the namespace
kubectl create namespace resilient-relay

# Apply all manifests
kubectl apply -f deploy/k8s/
```

### Deploying a New Image

```bash
# After building and loading a new image, update the StatefulSet
COMMIT=$(git rev-parse --short HEAD)
kubectl set image statefulset/resilient-relay resilient-relay=resilient-relay:$COMMIT -n resilient-relay

# Or trigger a rolling restart with the same image
kubectl rollout restart statefulset/resilient-relay -n resilient-relay
```

### Checking Deployment Status

```bash
# Watch pods
kubectl get pods -n resilient-relay -w

# Check rollout status
kubectl rollout status statefulset/resilient-relay -n resilient-relay

# View logs for a specific pod
kubectl logs resilient-relay-0 -n resilient-relay -f

# View logs for all pods
kubectl logs -l app.kubernetes.io/name=resilient-relay -n resilient-relay -f
```

## Managing Kubernetes Lifecycle

### Scaling

```bash
# Scale up/down
kubectl scale statefulset/resilient-relay --replicas=5 -n resilient-relay
```

### Rolling Restart

```bash
# Restart all pods one by one
kubectl rollout restart statefulset/resilient-relay -n resilient-relay
```

### Force Delete Pods (for stuck pods or OOM recovery)

```bash
# Delete all pods (they will be recreated)
kubectl delete pods -l app.kubernetes.io/name=resilient-relay -n resilient-relay

# Force delete (if pods are stuck in Terminating)
kubectl delete pods -l app.kubernetes.io/name=resilient-relay -n resilient-relay --force --grace-period=0
```

### Updating ConfigMap

```bash
# After editing deploy/k8s/configmap.yaml
kubectl apply -f deploy/k8s/configmap.yaml

# Pods need to be restarted to pick up config changes
kubectl rollout restart statefulset/resilient-relay -n resilient-relay
```

## Debugging & Profiling

### Health Endpoints

Each pod exposes health endpoints on port 8081:

```bash
# Port forward to a specific pod
kubectl port-forward resilient-relay-0 8081:8081 -n resilient-relay

# In another terminal:
curl http://localhost:8081/healthz   # Liveness
curl http://localhost:8081/readyz    # Readiness
curl http://localhost:8081/status    # Detailed status
```

### Collecting Flamegraphs (CPU Profile)

The service exposes a CPU profiling endpoint that uses `perf` and `inferno` to generate flamegraph SVGs.

```bash
# Port forward to the leader pod (or any pod you want to profile)
kubectl port-forward resilient-relay-0 8081:8081 -n resilient-relay

# Collect a 30-second CPU profile (default)
curl -o flamegraph.svg http://localhost:8081/debug/pprof/profile

# Collect a custom duration (e.g., 10 seconds)
curl -o flamegraph.svg "http://localhost:8081/debug/pprof/profile?seconds=10"

# Open in browser
open flamegraph.svg
```

**Note:** Requires privileged container with `perf` and `inferno` tools installed (the Nix-built image includes these).

### Collecting Heap Dumps (Memory Profile)

The service uses jemalloc with profiling support. Heap profiling requires the `MALLOC_CONF` environment variable to be set (configured in the StatefulSet).

```bash
# Port forward to a pod
kubectl port-forward resilient-relay-0 8081:8081 -n resilient-relay

# Get current memory statistics (quick, no profile dump)
curl http://localhost:8081/debug/heap/stats | jq

# Dump full heap profile (downloads a .heap file)
curl -o heap_profile.heap http://localhost:8081/debug/heap

# Analyze with jeprof (if installed)
jeprof --web /path/to/resilient-relay heap_profile.heap
```

### Metrics

Prometheus metrics are exposed on port 9090:

```bash
# Port forward
kubectl port-forward resilient-relay-0 9090:9090 -n resilient-relay

# Scrape metrics
curl http://localhost:9090/metrics
```

Key metrics to watch:
- `relay_messages_received_total` - Messages received from source
- `relay_messages_relayed_total` - Messages successfully relayed to sink
- `relay_buffer_depth` - Current local buffer size
- `relay_buffer_dropped_overflow_total` - Messages dropped due to buffer overflow
- `relay_drain_batch_size` - Current RAFT drain batch size (adaptive)
- `raft_drain_commit_duration_seconds` - RAFT commit latency histogram

### Grafana Dashboard

```bash
# Port forward Grafana
kubectl port-forward svc/grafana 3000:3000 -n resilient-relay

# Open http://localhost:3000 (admin/admin)
```

## Troubleshooting

### OOM Killed Pods

If pods are being OOMKilled, likely causes:
1. RAFT log replay on restart (too many uncommitted entries)
2. Message backlog in buffer

Solutions:
```bash
# Force delete pods to clear ephemeral storage
kubectl delete pods -l app.kubernetes.io/name=resilient-relay -n resilient-relay --force --grace-period=0

# Check snapshot policy in raft/types.rs - lower LogsSinceLast value for more frequent snapshots
```

### Throughput Issues

Check the metrics:
```bash
# Get metrics from leader
LEADER=$(kubectl get pods -n resilient-relay -o jsonpath='{.items[?(@.metadata.labels.is-leader=="true")].metadata.name}')
kubectl port-forward $LEADER 9090:9090 -n resilient-relay &
curl -s http://localhost:9090/metrics | grep -E "(relay_messages|relay_buffer|raft_drain)"
```

### Pod Stuck in Terminating

```bash
kubectl delete pod <pod-name> -n resilient-relay --force --grace-period=0
```

### Check RAFT Leader

```bash
for i in 0 1 2 3 4; do
  echo "=== resilient-relay-$i ==="
  kubectl exec resilient-relay-$i -n resilient-relay -- curl -s http://localhost:8081/status | jq '{node_id, is_leader, leader_id}'
done
```
