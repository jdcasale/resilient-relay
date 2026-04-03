#!/bin/bash
# Toxiproxy setup script for resilient-relay network simulation
#
# Profiles:
#   inter-region: 15ms +/- 5ms latency, 7Gbps bandwidth, 0.3% failure
#   intra-region: 6ms +/- 4ms latency, 7Gbps bandwidth, 0.3% failure
#   intra-dc:     1ms latency, 7Gbps bandwidth, 0.3% failure

set -e

TOXIPROXY_HOST="${TOXIPROXY_HOST:-localhost:8474}"
PROFILE="${1:-inter-region}"

# Network profile settings
case "$PROFILE" in
  inter-region)
    LATENCY_MS=15
    JITTER_MS=5
    ;;
  intra-region)
    LATENCY_MS=6
    JITTER_MS=4
    ;;
  intra-dc)
    LATENCY_MS=1
    JITTER_MS=0
    ;;
  *)
    echo "Unknown profile: $PROFILE"
    echo "Usage: $0 [inter-region|intra-region|intra-dc]"
    exit 1
    ;;
esac

# Common settings for all profiles
BANDWIDTH_KB=875000  # 7 Gbps = 875 MB/s = 875000 KB/s
FAILURE_TOXICITY=0.003  # 0.3% failure rate

echo "Setting up toxiproxy with profile: $PROFILE"
echo "  Latency: ${LATENCY_MS}ms +/- ${JITTER_MS}ms"
echo "  Bandwidth: ${BANDWIDTH_KB} KB/s (7 Gbps)"
echo "  Failure rate: $(echo "$FAILURE_TOXICITY * 100" | bc)%"
echo ""

# List of proxies to configure
PROXIES=(
  "sink"
  "raft-0"
  "raft-1"
  "raft-2"
  "raft-3"
  "raft-4"
)

# Helper function to add or update a toxic
add_toxic() {
  local proxy=$1
  local toxic_name=$2
  local toxic_type=$3
  local attributes=$4

  # Try to delete existing toxic first (ignore errors)
  curl -s -X DELETE "http://${TOXIPROXY_HOST}/proxies/${proxy}/toxics/${toxic_name}" 2>/dev/null || true

  # Add the toxic
  curl -s -X POST "http://${TOXIPROXY_HOST}/proxies/${proxy}/toxics" \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"${toxic_name}\", \"type\": \"${toxic_type}\", \"attributes\": ${attributes}}" \
    > /dev/null
}

echo "Configuring toxics..."

for proxy in "${PROXIES[@]}"; do
  echo "  Configuring ${proxy}..."

  # Latency toxic
  add_toxic "$proxy" "latency" "latency" "{\"latency\": ${LATENCY_MS}, \"jitter\": ${JITTER_MS}}"

  # Bandwidth toxic
  add_toxic "$proxy" "bandwidth" "bandwidth" "{\"rate\": ${BANDWIDTH_KB}}"

  # Failure toxic (reset_peer simulates connection failures)
  add_toxic "$proxy" "failure" "reset_peer" "{\"toxicity\": ${FAILURE_TOXICITY}}"
done

echo ""
echo "Verifying configuration..."
echo ""

# Show configured toxics
for proxy in "${PROXIES[@]}"; do
  echo "=== ${proxy} ==="
  curl -s "http://${TOXIPROXY_HOST}/proxies/${proxy}/toxics" | jq -c '.[] | {name, type, toxicity: .toxicity, attributes}'
  echo ""
done

echo "Done! Profile '${PROFILE}' applied to all proxies."
