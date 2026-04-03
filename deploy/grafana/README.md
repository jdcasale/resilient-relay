# Resilient Relay Grafana Dashboard

Production monitoring dashboard for the Resilient Relay RAFT-replicated message relay service.

## Features

### Executive Summary Row
- **Messages Relayed** - Total messages successfully delivered to upstream
- **Throughput** - Current messages per second (rate over 5m)
- **Success Rate** - Gauge showing percentage of successful relays (green > 99%, yellow > 95%)
- **Deduplicated** - Messages prevented from duplicate delivery
- **Dead Letters** - Failed messages requiring attention (alerts on threshold)
- **Queue Depth** - Current pending message backlog
- **Cluster Size** - Number of healthy nodes

### Message Flow Row
- Message pipeline visualization (Received → Enqueued → Relayed)
- Error rate breakdown (Failures, Ambiguous Failures, Dead Lettered)
- Queue depth trends per instance with threshold indicators
- Dead letter accumulation tracking

### RAFT Consensus Row
- Command operation rates by type (enqueue, ack, nack)
- RPC operations between nodes (vote, append_entries, install_snapshot)
- Command latency percentiles (p50, p95, p99)
- RPC latency percentiles for cluster communication

### Storage & Snapshots Row
- State machine apply latency distribution
- Snapshot build and install operations

### Sink Performance Row
- Relay to upstream sink success/error rates
- Sink relay latency percentiles with SLA thresholds

### Source & Partitioning Row
- Message generation rate by source host
- Partition filter results (consumed vs filtered messages)

### System Resources Row
- CPU usage per process
- Memory (RSS) usage per process
- Open file descriptors per process

### Build Information Row
- Table showing version and git commit for each instance
- Useful for verifying rolling upgrades

## Installation

### Import via Grafana UI

1. Open Grafana and navigate to **Dashboards** → **Import**
2. Click **Upload JSON file** and select `resilient-relay-dashboard.json`
3. Select your Prometheus data source
4. Click **Import**

### Import via Grafana API

```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -d @resilient-relay-dashboard.json \
  http://localhost:3000/api/dashboards/db
```

### Provisioning

Place the dashboard in your Grafana provisioning directory:

```yaml
# /etc/grafana/provisioning/dashboards/resilient-relay.yaml
apiVersion: 1
providers:
  - name: 'Resilient Relay'
    orgId: 1
    folder: 'Infrastructure'
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /var/lib/grafana/dashboards/resilient-relay
```

Then copy the JSON file:
```bash
cp resilient-relay-dashboard.json /var/lib/grafana/dashboards/resilient-relay/
```

## Variables

The dashboard supports the following template variables:

| Variable | Description |
|----------|-------------|
| `DS_PROMETHEUS` | Prometheus data source selector |
| `job` | Filter by Prometheus job label |
| `instance` | Filter by specific instance(s) |

## Alerting Recommendations

Consider adding alerts for:

1. **Dead Letters > 0** - Immediate attention required
   ```promql
   sum(relay_dead_letter_depth) > 0
   ```

2. **Success Rate < 99%** - Delivery issues
   ```promql
   100 * sum(rate(relay_messages_relayed_total[5m])) / sum(rate(relay_messages_enqueued_total[5m])) < 99
   ```

3. **Queue Depth > 500** - Backpressure building
   ```promql
   sum(relay_queue_depth) > 500
   ```

4. **Cluster Size < 3** - Node failure
   ```promql
   count(up{job="resilient-relay"} == 1) < 3
   ```

5. **Sink Latency p99 > 1s** - Upstream performance issues
   ```promql
   histogram_quantile(0.99, sum(rate(sink_relay_duration_seconds_bucket[5m])) by (le)) > 1
   ```

## Prometheus Scrape Configuration

Example scrape config for your Prometheus:

```yaml
scrape_configs:
  - job_name: 'resilient-relay'
    static_configs:
      - targets:
        - 'relay-0:9090'
        - 'relay-1:9090'
        - 'relay-2:9090'
    scrape_interval: 15s
    metrics_path: /metrics
```

## Dashboard Panels Reference

| Panel | Metric(s) Used |
|-------|----------------|
| Messages Relayed | `relay_messages_relayed_total` |
| Throughput | `rate(relay_messages_relayed_total[5m])` |
| Success Rate | `relay_messages_relayed_total / relay_messages_enqueued_total` |
| Deduplicated | `relay_messages_deduplicated_total` |
| Dead Letters | `relay_dead_letter_depth` |
| Queue Depth | `relay_queue_depth` |
| Cluster Size | `count(up == 1)` |
| RAFT Commands | `raft_command_total`, `raft_command_duration_seconds` |
| RAFT RPC | `raft_rpc_total`, `raft_rpc_duration_seconds` |
| Storage Apply | `storage_apply_duration_seconds` |
| Snapshots | `snapshot_operation_total`, `snapshot_operation_duration_seconds` |
| Sink Relay | `sink_relay_total`, `sink_relay_errors_total`, `sink_relay_duration_seconds` |
| Source Messages | `source_messages_generated_total` |
| Partition Filter | `source_messages_consumed_total`, `source_messages_filtered_total` |
| CPU | `process_cpu_seconds_total` |
| Memory | `process_resident_memory_bytes` |
| File Descriptors | `process_open_fds` |
| Build Info | `relay_build_info` |

## Customization

The dashboard uses a dark theme by default. Key visual features:

- Gradient fills on time series for visual appeal
- Smooth line interpolation
- Table legends showing mean, max, and current values
- Threshold markers on gauges and key metrics
- Stacked area charts for error breakdown
- Heatmap coloring for latency distribution

To customize colors or thresholds, edit the panel JSON or use the Grafana UI.
