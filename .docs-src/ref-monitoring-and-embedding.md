## Monitoring {#prometheus}

`GET /metrics` serves Prometheus text format without authentication, so expose it only to your
Prometheus servers. Every name starts with `laminardb_`, and every series carries two constant
labels: `instance`, the host name, and `pipeline`, the name of the first `[[pipeline]]` in the
file or `default`. A Prometheus scrape renames the server's `instance` label to
`exported_instance` and keeps the target address as `instance`. Labelled families appear once
their first label value is used; plain counters and gauges appear at zero. Process metrics
(`laminardb_process_*`: CPU, resident memory, file descriptors, threads) are exported on Linux only.

```yaml title="prometheus.yml"
scrape_configs:
  - job_name: laminardb
    scrape_interval: 15s
    static_configs:
      - targets: ["laminardb:8080"]
```

On Kubernetes the chart can create a `ServiceMonitor`, a `PrometheusRule` from rules you supply
and a Grafana dashboard. The repository's
[Grafana folder](https://github.com/laminardb/laminardb/tree/main/grafana) holds single-node and
cluster dashboards.

### Metrics to watch {#metrics}

| Area | Metrics |
|---|---|
| Throughput | `events_ingested_total`, `events_emitted_total`, `batches_total`, `cycles_total`, `cycle_duration_seconds` |
| Late and dropped rows | `events_dropped_total` (behind the watermark), `events_null_timestamp_total`, `window_late_dropped_total`, `shed_records_total{stream}` |
| Event time | `source_watermark_ms{source}`, `source_idle{source}`, `stream_watermark_ms{stream}` |
| Backpressure | `cycles_backpressured_total`, `intake_paused_seconds_total{reason}`, `source_queue_reserved_bytes`, `source_queue_wait_seconds_total{source}`, `input_buf_bytes{stream}`, `sink_command_queue_depth{sink}`, `sink_epoch_gate_wait_seconds{sink}` |
| Memory | `memory_budget_bytes{area}`, `cgroup_memory_max_bytes`, `managed_state_accounted_bytes{operator,phase}`, `managed_state_budget_ratio`, `subscription_log_bytes`, `process_resident_memory_bytes` |
| Checkpoints | `checkpoints_completed_total`, `checkpoints_failed_total`, `checkpoint_epoch`, `checkpoint_size_bytes`, `checkpoint_duration_seconds`, `checkpoint_pipeline_stall_duration_seconds` |
| Faults | `pipeline_faults_total`, `pipeline_cycle_errors_total`, `pipeline_restarts_total`, `sink_write_failures_total`, `sink_write_timeouts_total` |
| Views and reads | `mv_committed_staleness_ms`, `mv_freshness_breaches_total{view}`, `mv_reads_total{level}`, `mv_recent_read_wait_seconds` |
| Lookups | `lookup_cache_hits_total{table}`, `lookup_cache_misses_total{table}`, `lookup_source_errors_total{table}` |
| Cluster | `placement_owned_vnodes`, `placement_blast_radius_ratio`, `coordinated_recoveries_total`, `coordinated_recovery_failures_total`, `shuffle_send_wait_seconds_total{peer}`, `shuffle_budget_used_bytes{direction}`, `vnode_state_bytes_max{operator}`, `vnode_state_bytes_mean{operator}` |

Connectors add their own families, for example Kafka consumer lag, PostgreSQL replication lag in
bytes and orphaned slots, and per-sink commit counts and latencies; each connector section below
names the ones worth watching. No metric reports the cluster leader or membership: read those from
`GET /api/v1/cluster/nodes` and `GET /api/v1/cluster/leader`.

### Suggested alerts {#alerts}

The chart's `PrometheusRule` is empty until you add rules. These are a starting point; tune the
thresholds to your own checkpoint interval and traffic.

| Alert | Expression | For |
|---|---|---|
| Scrape down | `up{job="laminardb"} == 0` | 5m |
| Pipeline fault | `increase(laminardb_pipeline_faults_total[10m]) > 0` | |
| Restart loop | `increase(laminardb_pipeline_restarts_total[30m]) > 2` | |
| Checkpoint failures | `increase(laminardb_checkpoints_failed_total[15m]) > 0` | |
| Checkpoints stalled | `increase(laminardb_checkpoints_completed_total[5m]) == 0` | 5m |
| Slow checkpoints | `histogram_quantile(0.99, rate(laminardb_checkpoint_duration_seconds_bucket[15m])) > 60` (half of a 120 s timeout) | |
| Sink errors | `increase(laminardb_sink_write_failures_total[10m]) > 0` | |
| Sustained backpressure | `rate(laminardb_cycles_backpressured_total[5m]) / rate(laminardb_cycles_total[5m]) > 0.5` | 15m |
| Managed state near its budget | `laminardb_managed_state_budget_ratio > 0.8` | 10m |
| Memory near the container limit | `laminardb_process_resident_memory_bytes / laminardb_cgroup_memory_max_bytes > 0.9` | 10m |
| Event time stuck | `(time() * 1000 - laminardb_source_watermark_ms) / 1000 > 300 and on(source, instance) laminardb_source_idle == 0` | 10m |
| Committed views stale | `laminardb_mv_committed_staleness_ms > 30000` (three 10 s intervals) | 5m |
| Cluster recovery failed | `increase(laminardb_coordinated_recovery_failures_total[15m]) > 0` | |

## Embedding in Rust {#embedded}

An embedded database runs in your process with no server. `LaminarDB::open()` gives an in-memory
database with best-effort delivery and no checkpoints; `LaminarDB::builder()` sets the rest. The
checkpoint settings type lives in `laminar-core`, so add that crate too
(`cargo add laminar-core`).

```rust title="An embedded database with checkpoints"
use laminar_db::{DeliveryGuarantee, LaminarDB};
use laminar_core::streaming::StreamCheckpointConfig;
use std::time::Duration;

let db = LaminarDB::builder()
    .object_store_url("file:///var/lib/myapp/checkpoints")
    .checkpoint(StreamCheckpointConfig {
        interval_ms: Some(10_000),
        ..Default::default()
    })
    .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
    .source_idle_timeout(Duration::from_secs(30))
    .build()
    .await?;
db.execute(include_str!("pipeline.sql")).await?;
db.start().await?;
```

| Builder method | Default | Description |
|---|---|---|
| `object_store_url` | none | Checkpoint location. Embedded at-least-once and exactly-once need a local `file://` URL; an object store is refused unless delivery is best effort. |
| `object_store_options` | none | Credentials and settings for the store, added to those read from the environment. |
| `checkpoint` | off | `StreamCheckpointConfig`: `interval_ms` (`None` for manual checkpoints only), `timeout_ms` (120,000), `max_node_data_bytes` (512 MiB), `recent_read_interval_ms`, `sink_epoch_gate_stall_timeout_ms`. |
| `delivery_guarantee` | `BestEffort` | `BestEffort`, `AtLeastOnce` or `ExactlyOnce`. The stronger two need checkpoints and replayable sources. |
| `config_var` | none | A value for `${NAME}` in SQL, checked before the process environment. |
| `source_queue_max_bytes` | 64 MiB | Bytes queued from all connector sources to the engine. |
| `push_source_max_bytes` | 64 MiB | Bytes queued per in-process push source. |
| `pipeline_max_managed_state_bytes` | 256 MiB | State held by all operators of the pipeline. |
| `pipeline_max_input_buf_batches` / `_bytes` | 256 / no limit | Batches or bytes waiting at each operator input. |
| `pipeline_backpressure_policy` | `Backpressure` | `Backpressure` (wait), `ShedOldest` (drop the oldest; best effort only) or `Fail`. |
| `pipeline_batch_window` | 5 ms with connectors, else 0 | How long the engine collects input before a cycle. |
| `pipeline_drain_budget_ns` / `pipeline_query_budget_ns` | 1 ms / 8 ms | Time per cycle for taking input and for running queries. |
| `datafusion_memory_limit_bytes` | 256 MiB | Memory for query execution. |
| `materialized_view_max_rows` / `_bytes` | 1,000,000 / 256 MiB | Size limits per view. |
| `materialized_view_read_cache_bytes` | 256 MiB | Cache for committed view reads; 0 turns it off. |
| `reference_table_max_rows` / `_bytes` | 1,000,000 / 256 MiB | Size limits per reference table. |
| `source_idle_timeout` | none | Marks a quiet source idle so that it stops holding the watermark. |
| `event_time_max_future_skew` | 5 minutes | How far ahead of the clock an event may move a watermark; 0 turns the check off. |
| `temporal_join_idle_history_retention` | none | Required for temporal joins. |
| `restart_policy` | 5 restarts in 60 s, backoff 500 ms to 30 s | Used after `enable_supervision()`. |
| `register_udf` / `register_udaf` | none | Your own scalar and aggregate functions. |
| `register_connector` | none | Your own source or sink connector. |
| `ai` | none | The model runtime for the `ai_*` functions. |

Other calls on the database: `source::<T>(name)` returns a handle to push rows into a source
declared with columns and no connector; `subscribe::<T>(name)` follows a stream; `read(sql, ReadLevel)` reads views at
a read level; `checkpoint()` takes a checkpoint now; `migrate_topology` changes a checkpointed
database's topology. The [API reference](../api/laminar_db/) documents every type.

## Full example {#full-example}

Trades arrive on a Kafka topic as JSON. LaminarDB sums each symbol's volume per minute and writes
each closed minute to another Kafka topic and to a Delta table, with at-least-once delivery and
checkpoints every ten seconds. Start it with `KAFKA_BROKERS` and `LAMINAR_CONSOLE_TOKEN` set and
persistent storage mounted at `/var/lib/laminardb`.

```toml title="laminardb.toml"
# Trades from Kafka, one-minute volume per symbol, written to Kafka and to a Delta table.

# Top-level keys such as sql come before the first [table].
sql = """
CREATE SOURCE trades (
    symbol VARCHAR NOT NULL,
    price  DOUBLE NOT NULL,
    volume BIGINT NOT NULL,
    ts     TIMESTAMP NOT NULL,
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) FROM KAFKA (
    'bootstrap.servers' = '${KAFKA_BROKERS}',
    'topic'             = 'trades',
    'group.id'          = 'laminardb-volume',
    'startup.mode'      = 'earliest'
) FORMAT JSON;

CREATE STREAM volume_1m AS
SELECT symbol,
       tumble(ts, INTERVAL '1' MINUTE) AS window_start,
       SUM(volume) AS volume,
       MAX(price)  AS high,
       MIN(price)  AS low
FROM trades
GROUP BY symbol, tumble(ts, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE;

CREATE SINK volume_to_kafka FROM volume_1m INTO KAFKA (
    'bootstrap.servers' = '${KAFKA_BROKERS}',
    'topic'             = 'volume-1m'
) FORMAT JSON;

CREATE SINK volume_to_delta FROM volume_1m INTO "delta-lake" (
    'table.path' = '/var/lib/laminardb/tables/volume_1m',
    'write.mode' = 'append',
    'auto.create' = 'true'
);
"""

[server]
bind = "0.0.0.0:8080"
console_token = "${LAMINAR_CONSOLE_TOKEN}"
delivery = "at_least_once"
source_idle_timeout = "30s"

[checkpoint]
url = "file:///var/lib/laminardb/checkpoints"
interval = "10s"
```

A minute is written once the watermark passes its end plus five seconds. A topic partition that
receives nothing holds the watermark back until `source_idle_timeout` marks it idle; the window
then closes when the next trade arrives on another partition. After a restart, the server restores
the last checkpoint and replays Kafka from the offsets it recorded, so either sink may receive a
minute twice: give downstream readers a key of `symbol` and `window_start`, or move to exactly-once
delivery with the Kafka sink and an append-mode Delta table. Exactly-once also needs a
`commit.topic` on the Kafka sink: an existing topic, separate from `topic`, with
`cleanup.policy=compact` (see the [Kafka sink](#kafka-sink)).
