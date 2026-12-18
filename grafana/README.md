# LaminarDB Grafana dashboards

Two dashboards read the metrics that the server serves at `/metrics`:

1. **Overview dashboard** ([laminardb.json](laminardb.json)): one server, or one node of a
   cluster. It has the connector panels.
2. **Cluster dashboard** ([laminardb-cluster.json](laminardb-cluster.json)): cluster-wide
   aggregates, per-node breakdowns, distributed checkpoints and failure-domain placement.

Import either one in Grafana under Dashboards, Import, Upload JSON file, and choose your
Prometheus data source.

## Setup

1. Make sure Prometheus can reach the server. `/metrics` needs no token, but it is served on the
   HTTP bind address, so a server bound to `127.0.0.1` can only be scraped from the same host or
   container.
2. Configure Prometheus to scrape `http://<laminardb-host>:8080/metrics`.
3. Add a Prometheus data source in Grafana and import the dashboards.

Example `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: laminardb
    scrape_interval: 10s
    static_configs:
      - targets: ['localhost:8080']
```

With the root `docker-compose.yml` (`--profile monitoring`), Prometheus already scrapes
`laminardb:8080` through [`deploy/prometheus.yml`](../deploy/prometheus.yml). The example
configuration that compose mounts binds `127.0.0.1`, so change it first as described in the
[deployment guide](../deploy/README.md#docker-compose). Grafana in compose starts empty: add a
Prometheus data source at `http://prometheus:9090`, then import the dashboards.

On Kubernetes, the Helm chart's `serviceMonitor.enabled` creates the scrape target, and
`grafanaDashboard.enabled` installs the cluster dashboard as a ConfigMap for the Grafana sidecar.
That copy has no failure-domain placement row. Import `laminardb-cluster.json` from this folder
if you need it, and import `laminardb.json` for the connector panels.

## Layout

Overview dashboard:

- **Pipeline Overview**: ingested, emitted and dropped totals, uptime, backpressure, WebSocket
  connections
- **Throughput**: events per second, cycle duration percentiles (p50 and p99)
- **Checkpoints**: epoch, completed and failed counts, recent successful completions, size,
  duration percentiles
- **Sink Errors**: write failures, timeouts, closed-channel rates, checkpoint sink preparation
  latency
- **Kafka Source** (collapsed): reader offset lag, sample availability and age, source delivery
  age, poll rate, advisory commits, rebalances
- **Kafka Sink** (collapsed): write rate, produce latency
- **PostgreSQL CDC** (collapsed): replication lag, insert, update and delete rates
- **Delta Lake Sink** (collapsed): commits, table version, rows flushed
- **MongoDB** (collapsed): CDC event rates, sink write rates, and on-demand lookup cache hits,
  misses, errors and in-flight rows
- **Materialized Views** (collapsed): update rate, storage bytes
- **Data Quality & Dropped Rows** (collapsed): late and null-timestamp drops, shed records, sink
  filter rejections

Cluster dashboard:

- **Cluster Status**, **Performance & Throughput**, **Latency, Congestion & Backpressure** and
  **Distributed Checkpoints**
- **Materialized Views**, **Data Quality & Dropped Rows** and **Failure-Domain Placement**
  (collapsed). The placement row shows vnodes per failure domain and the blast radius, the share
  of vnodes in the largest domain. Nodes report their domain through `[discovery].failure_domain`.

Collapsed sections stay closed until you expand them; open the ones your pipeline uses.

## Kafka progress

The overview dashboard also works for individual cluster nodes. Kafka progress metrics use a
`source` label; partition metrics also use `topic` and `partition`. Series for revoked partitions
are removed. The server adds the `laminardb_` prefix and the `instance` and `pipeline` labels.
Database startup supplies the source name automatically. Direct `KafkaSource` callers must provide
`laminar.source.name` in the `SourceStart` configuration and a Prometheus registry to expose these
named metrics. Leaving either out does not change how the connector runs.

| Metric (before the server prefix) | Meaning |
|---|---|
| `kafka_source_reader_lag_offsets` | Broker high watermark minus the next offset delivered to the Kafka reader. An offset distance, not processed rows or committed recovery lag; may include uncommitted transactions. |
| `kafka_source_lag_sample_available` | `1` for a usable sample, `0` when unavailable. Availability alone does not establish freshness. |
| `kafka_source_lag_sample_timestamp_seconds` | Time of the last successful lag sample; the series is absent before the first success. |
| `kafka_source_last_batch_timestamp_seconds` | Time of the last successful connector poll that returned rows; `0` before the first batch. This measures connector delivery, not event-time freshness or sink visibility. |

Collection runs every 10 seconds, each round is bounded to 10 seconds, and rounds do not overlap.
The lag panel hides unavailable samples and samples older than 30 seconds instead of showing them
as zero. Separate availability and age panels show those conditions. Timestamp age queries need
synchronised clocks; no sample means unknown, not a healthy zero lag. An idle producer legitimately
increases source delivery age, so alert on that age only when continued input is expected.

For selected, assigned partitions, this condition finds unavailable or stale telemetry:

```promql
(laminardb_kafka_source_lag_sample_available == 0)
or (time() - laminardb_kafka_source_lag_sample_timestamp_seconds > 30)
```

Scope alerts to the intended deployment and allow time for startup and the first collection.
Missing series and failed scrapes need separate no-data handling. Broker commit acknowledgements
are advisory; LaminarDB recovery uses committed engine checkpoints. These panels do not show
settled SQL progress, and they do not affect `/ready`.

## Checkpoint progress alerts

The successful-completion counter can detect a lack of recent checkpoint progress; it does not
report the exact age of the last checkpoint. Keep instances separate so that one healthy node
cannot hide a stalled participant. For example:

```yaml
- alert: LaminarDBCheckpointProgressStalled
  expr: increase(laminardb_checkpoints_completed_total{job="laminardb",pipeline="orders-prod"}[5m]) == 0
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "No recent successful LaminarDB checkpoint completion"
```

Replace the selectors, and enable this only for pipelines that should be running with periodic
checkpoints. Manual or disabled checkpoint schedules are not covered. Choose the window and
pending duration from the checkpoint interval, the attempt and recovery budget and the scrape
interval; five minutes is an example, not a service level objective. Use readiness probes and
maintenance inhibition for planned lifecycle changes: `up == 1` proves the scrape succeeded, not
that the pipeline is `Running`. Missing series or too few samples are not zero completions and
need separate monitoring. `increase` handles counter resets; its result is an estimate over the
observed samples.

With the Helm chart, put rules like this in `prometheusRule.rules`.
