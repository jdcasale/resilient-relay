#!/bin/bash
# Latency testing script for resilient-relay
#
# This script helps test resilient-relay throughput under various latency conditions
# using toxiproxy.
#
# Prerequisites:
#   - kubectl configured for your cluster
#   - toxiproxy deployed: kubectl apply -f deploy/k8s/toxiproxy.yaml
#
# Usage:
#   ./latency-test.sh setup          # Deploy toxiproxy and switch relay to use it
#   ./latency-test.sh direct         # Switch relay to connect directly to test-sink
#   ./latency-test.sh latency <ms>   # Add latency (e.g., ./latency-test.sh latency 50)
#   ./latency-test.sh clear          # Remove all toxics
#   ./latency-test.sh status         # Show current toxiproxy configuration
#   ./latency-test.sh measure        # Measure current throughput

set -e

NAMESPACE="resilient-relay"
TOXIPROXY_TARGET="http://toxiproxy.resilient-relay.svc.cluster.local:8080"
DIRECT_TARGET="http://test-sink.resilient-relay.svc.cluster.local:8080"

case "$1" in
  setup)
    echo "=== Setting up toxiproxy ==="
    kubectl apply -f deploy/k8s/toxiproxy.yaml

    echo "Waiting for toxiproxy to be ready..."
    kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=toxiproxy -n $NAMESPACE --timeout=60s

    echo "Verifying proxy is configured..."
    sleep 3
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- toxiproxy-cli list

    echo ""
    echo "=== Updating resilient-relay to use toxiproxy ==="
    # Patch the statefulset to use toxiproxy
    kubectl set env statefulset/resilient-relay -n $NAMESPACE RELAY_TARGET=$TOXIPROXY_TARGET

    echo "Rolling restart to apply changes..."
    kubectl rollout restart statefulset/resilient-relay -n $NAMESPACE
    kubectl rollout status statefulset/resilient-relay -n $NAMESPACE --timeout=180s

    echo ""
    echo "Setup complete! Use './latency-test.sh latency <ms>' to add latency."
    ;;

  direct)
    echo "=== Switching to direct connection ==="
    kubectl set env statefulset/resilient-relay -n $NAMESPACE RELAY_TARGET=$DIRECT_TARGET
    kubectl rollout restart statefulset/resilient-relay -n $NAMESPACE
    kubectl rollout status statefulset/resilient-relay -n $NAMESPACE --timeout=180s
    echo "Now connecting directly to test-sink (no proxy)."
    ;;

  latency)
    LATENCY_MS="${2:-50}"
    JITTER_MS="${3:-5}"

    echo "=== Adding ${LATENCY_MS}ms latency (jitter: ${JITTER_MS}ms) ==="
    # Remove existing latency toxic if present
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- \
      toxiproxy-cli toxic remove -n latency sink 2>/dev/null || true

    # Add new latency toxic
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- \
      toxiproxy-cli toxic add -n latency -t latency \
      -a latency=$LATENCY_MS -a jitter=$JITTER_MS sink

    echo "Latency added. Current toxics:"
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- toxiproxy-cli inspect sink
    ;;

  clear)
    echo "=== Removing all toxics ==="
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- \
      toxiproxy-cli toxic remove -n latency sink 2>/dev/null || true
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- \
      toxiproxy-cli toxic remove -n bandwidth sink 2>/dev/null || true
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- \
      toxiproxy-cli toxic remove -n timeout sink 2>/dev/null || true
    echo "All toxics removed."
    ;;

  status)
    echo "=== Toxiproxy Status ==="
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- toxiproxy-cli list
    echo ""
    echo "=== Sink Proxy Details ==="
    kubectl exec -n $NAMESPACE deploy/toxiproxy -- toxiproxy-cli inspect sink
    echo ""
    echo "=== Current Relay Target ==="
    kubectl get statefulset resilient-relay -n $NAMESPACE -o jsonpath='{.spec.template.spec.containers[0].env}' | jq -r '.[] | select(.name=="RELAY_TARGET") | .value' 2>/dev/null || echo "(using default from config)"
    ;;

  measure)
    echo "=== Measuring Throughput ==="
    echo "Sampling test-sink metrics over 10 seconds..."

    # Get initial count
    COUNT1=$(kubectl logs -n $NAMESPACE deploy/test-sink --tail=1 2>/dev/null | sed 's/\x1b\[[0-9;]*m//g' | grep -o 'count=[0-9]*' | cut -d= -f2)

    sleep 10

    # Get final count
    COUNT2=$(kubectl logs -n $NAMESPACE deploy/test-sink --tail=1 2>/dev/null | sed 's/\x1b\[[0-9;]*m//g' | grep -o 'count=[0-9]*' | cut -d= -f2)

    if [ -n "$COUNT1" ] && [ -n "$COUNT2" ]; then
      DIFF=$((COUNT2 - COUNT1))
      RATE=$((DIFF / 10))
      echo "Messages in 10 seconds: $DIFF"
      echo "Throughput: $RATE msg/sec"
    else
      echo "Could not measure throughput. Check if test-sink is receiving messages."
    fi
    ;;

  *)
    echo "Usage: $0 {setup|direct|latency <ms>|clear|status|measure}"
    echo ""
    echo "Commands:"
    echo "  setup           Deploy toxiproxy and configure resilient-relay to use it"
    echo "  direct          Switch resilient-relay to connect directly to test-sink"
    echo "  latency <ms>    Add latency to the proxy (default: 50ms)"
    echo "  clear           Remove all toxics from the proxy"
    echo "  status          Show current toxiproxy configuration"
    echo "  measure         Measure current throughput over 10 seconds"
    exit 1
    ;;
esac
