#!/usr/bin/env bash
# Deploy Prometheus and Grafana monitoring stack for resilient-relay
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MONITORING_DIR="$REPO_ROOT/deploy/k8s/monitoring"
GRAFANA_DIR="$REPO_ROOT/deploy/grafana"

echo "=== Resilient Relay Monitoring Stack Deployment ==="

# Check prerequisites
if ! command -v helm &> /dev/null; then
    echo "Error: helm is not installed"
    echo "Install with: brew install helm"
    exit 1
fi

if ! command -v kubectl &> /dev/null; then
    echo "Error: kubectl is not installed"
    exit 1
fi

# Check kubectl context
CONTEXT=$(kubectl config current-context)
echo "Using kubectl context: $CONTEXT"
echo ""

# Step 1: Add Prometheus community Helm repo
echo "Step 1: Adding prometheus-community Helm repository..."
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts 2>/dev/null || true
helm repo update

# Step 2: Create monitoring namespace
echo ""
echo "Step 2: Creating monitoring namespace..."
kubectl create namespace monitoring 2>/dev/null || echo "Namespace 'monitoring' already exists"

# Step 3: Install kube-prometheus-stack
echo ""
echo "Step 3: Installing kube-prometheus-stack..."
helm upgrade --install monitoring prometheus-community/kube-prometheus-stack \
    --namespace monitoring \
    --values "$MONITORING_DIR/values.yaml" \
    --wait \
    --timeout 5m

# Step 4: Create dashboard ConfigMap from JSON file
echo ""
echo "Step 4: Creating Grafana dashboard ConfigMap..."
kubectl create configmap resilient-relay-dashboard \
    --from-file=resilient-relay.json="$GRAFANA_DIR/resilient-relay-dashboard.json" \
    --namespace monitoring \
    --dry-run=client -o yaml | \
    kubectl label --local -f - grafana_dashboard=1 -o yaml | \
    kubectl annotate --local -f - grafana_folder="Resilient Relay" -o yaml | \
    kubectl apply -f -

# Step 5: Apply ServiceMonitor for resilient-relay
echo ""
echo "Step 5: Applying ServiceMonitor for resilient-relay..."
kubectl apply -f "$REPO_ROOT/deploy/k8s/servicemonitor.yaml"

# Step 6: Wait for pods to be ready
echo ""
echo "Step 6: Waiting for monitoring pods..."
kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=grafana -n monitoring --timeout=120s
kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=prometheus -n monitoring --timeout=120s

# Step 7: Get access info
echo ""
echo "=== Deployment Complete ==="
echo ""
echo "Grafana:"
echo "  URL: http://localhost:30080"
echo "  Username: admin"
echo "  Password: admin"
echo ""
echo "To port-forward if NodePort doesn't work:"
echo "  kubectl port-forward svc/monitoring-grafana -n monitoring 3000:80"
echo "  Then access: http://localhost:3000"
echo ""
echo "Prometheus:"
echo "  kubectl port-forward svc/monitoring-kube-prometheus-prometheus -n monitoring 9090:9090"
echo "  Then access: http://localhost:9090"
echo ""
echo "Dashboard: Resilient Relay -> Resilient Relay - Production Monitoring"
