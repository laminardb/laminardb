# laminar-db

The LaminarDB database for Rust programs. `LaminarDB` is the entry point: it connects the SQL parser, query planner, DataFusion context, streaming runtime and connector registry.

## Key Types

- **`LaminarDB`** -- Main database handle. Manages sources, streams, sinks, and the streaming pipeline lifecycle.
- **`LaminarDbBuilder`** -- Builder for a `LaminarDB` with its configuration, checkpoints, delivery guarantee, connectors, UDFs and deployment profile.
- **`ExecuteResult`** -- Result of executing a SQL statement (DDL, query, rows affected, metadata).
- **`QueryHandle`** -- Handle to a running streaming query with schema and subscription access.
- **`SourceHandle<T>`** / **`UntypedSourceHandle`** -- Typed and untyped handles for pushing data into sources.
- **`TypedSubscription<T>`** -- Subscription to a named stream with automatic RecordBatch-to-struct conversion.
- **`subscription::SubscriptionPortal`** -- Untyped subscription with data, progress and error frames, returned by `LaminarDB::open_subscription`.
- **`CheckpointCoordinator`** -- Seals source/operator state, records the exact durable decision, and hands coordinated external publication to the designated committer.
- **`RecoveryManager`** -- Restores operator state, connector offsets, and watermarks from the latest checkpoint.
- **`Profile`** -- Deployment profile (`BareMetal`, `Embedded`, `Durable`, `Cluster`).
- **`PipelineMetrics`** / **`SourceMetrics`** / **`StreamMetrics`** -- Pipeline, source and stream counters.
- **`DbError`** -- Structured error type with stable `LDB-NNNN` codes.
- **`ReadLevel`** / **`CommittedRead`** -- Read views after the latest cycle or at a committed checkpoint (`LaminarDB::read`, `LaminarDB::query_committed`).

## Open a database with checkpoints

`LaminarDB::open()` gives a database with best-effort delivery and no checkpoints. For
at-least-once delivery, use the builder: the database needs checkpointing and a local checkpoint
directory.

```bash
cargo add laminar-db laminar-core tokio --features tokio/macros,tokio/rt-multi-thread
```

```rust
use laminar_core::streaming::StreamCheckpointConfig;
use laminar_db::{CommittedRead, DeliveryGuarantee, LaminarDB, ReadLevel};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = LaminarDB::builder()
        .storage_dir("./laminar-data")
        .checkpoint(StreamCheckpointConfig {
            interval_ms: Some(10_000),
            ..Default::default()
        })
        .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .build()
        .await?;

    db.execute("CREATE SOURCE ticks FROM GENERATOR ('rows.per.second' = '1000')")
        .await?;
    db.execute("CREATE MATERIALIZED VIEW tick_count AS SELECT COUNT(*) AS n FROM ticks")
        .await?;
    db.start().await?;

    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let checkpoint = db.checkpoint().await?;
    println!("checkpoint {} committed: {}", checkpoint.epoch, checkpoint.success);

    // Read the view at the newest committed checkpoint.
    let read = db
        .read(
            "SELECT n FROM tick_count",
            ReadLevel::Committed(CommittedRead::Latest),
        )
        .await?;
    for batch in read.rows.read_all().await? {
        println!("{batch:?}");
    }

    db.shutdown().await?;
    Ok(())
}
```

- `checkpoint(...)` is what enables checkpointing. At-least-once or exactly-once delivery without
  it fails at `start()` with `[LDB-5032]`; a storage directory alone does not enable it.
  `interval_ms: None` takes checkpoints only when `LaminarDB::checkpoint()` is called.
- Checkpoints are written to `StreamCheckpointConfig::data_dir`, or else to the builder's
  `storage_dir`, or else to `./data`. `object_store_url("file:///absolute/path")` names the
  directory as a URL instead. One process at a time can use a checkpoint directory.
- An embedded database with at-least-once or exactly-once delivery cannot keep its checkpoints in
  a cloud object store: `build()` refuses an `s3://`, `gs://` or `az://` URL (and the other S3,
  GCS and Azure schemes) with `[LDB-0014]`. Best-effort delivery may use one.
- Every source must be able to replay from a checkpoint. A source that rows are pushed into from
  the program (`CREATE SOURCE` with columns and no connector, filled with `INSERT INTO` or a source
  handle) is refused at `start()` under at-least-once delivery; use it with the default
  best-effort delivery.
- `delivery_guarantee` defaults to `DeliveryGuarantee::BestEffort`. Exactly-once also needs
  sources and sinks certified for it; see the
  [delivery guarantees](../../docs/DELIVERY_GUARANTEES.md).

## Architecture

This crate sits at the top of the dependency graph, integrating other LaminarDB crates:

```
laminar-db
  |-- laminar-core        (operators, streaming channels, checkpoint barriers, storage)
  |-- laminar-sql         (SQL parsing + DataFusion)
  |-- laminar-connectors  (external connectors)
```

One `StreamingCoordinator` task executes on the dedicated single-threaded `laminar-compute`
runtime. Connector I/O, checkpoint persistence and sink publication run on the main runtime.
This model applies to embedded, single-node and cluster execution.

See the [cluster SQL boundary](../../docs/SQL_REFERENCE.md#cluster-sql-boundary) for
mode-specific admission. Cluster plans reject reference-table and lookup-table enrichment;
materialised views, managed final windows and certified interval and temporal joins have their
own admitted paths. Feature flags and checkpoints alone do not give exactly-once delivery.

## Stateful process functions

Embedded databases can register a trusted native Rust handler or a connected loopback Rust or
Python worker before `start()`. Each function consumes one append-only event-time source and
uses engine-owned keyed state and timers. Local `AtLeastOnce` delivery admits native and remote
Rust handlers with checkpointing and one append-only connector source declaring
`SourceReplayOrder::SingleChannelFixedBatches` and deterministic row positions. Singleton and
splittable placement are admitted locally, with one global physical input channel. Each fixed
replay batch executes as one input/watermark cut, using its event timestamps and the declared
out-of-orderness. Poll limits cannot change batch membership. The profile disables coalescing,
wall-clock idleness, the wall-clock future-skew guard and external watermark advancement;
inactivity timers therefore need subsequent source input to advance event time.
Per-partition row positions or raw `SingleChannel` order alone do not qualify; built-in
connectors leave replay order unspecified. Kafka preserves native partition order;
FILES discovery order is not retained. Neither qualifies for guaranteed process
replay. Independent-channel merging belongs to the engine and is not supported. Startup checks
require durable checkpoint storage and a durable sink when a sink is configured. Replaying input
after a crash may publish an output again. Supervised Python also admits `AtLeastOnce` in the
Rust library when reviewed code declares `replay_safe` and its complete package belongs to an
unprivileged Linux deployment's read-only root image. A separately connected matching client
does not establish the required lifetime binding. See the
[Python replay profile](../../python/laminardb_process/README.md#replay-safe-linux-deployment).
Undeclared Python remains `BestEffort`. Multiple logical sources remain unsupported.
Single-owner and multi-owner clusters admit native and loopback remote Rust at-least-once with
splittable placement and the same fixed-batch source profile. Register the deployment binding
on every owner, then include `process_function_bootstrap_sql()` after source DDL and before
consumers in the sealed startup catalogue. Qualified supervised Python uses the same state and
ownership lifecycle. The server installs this binding from `[[process_function]]` and fences
serving and intake on worker exit. Cluster timers follow committed watermark cuts; checkpoint
frequency bounds their latency. Package drift, live catalogue changes,
exactly-once process delivery and distributed subscriptions over process output are rejected.
See the [account activity example](../../examples/process_account).

A delivery larger than `max_input_rows` or `max_input_bytes` is applied in several steps. The
function takes no new input until the last step is done, and a checkpoint waits for it. The
output limits hold for one handler call, so size them for `max_batch_rows` activations. One row
above `max_input_bytes`, or a call above an output limit, is an error.

A row older than the function's watermark is dropped and counted in
`process_late_rows_total{operator}`; the manifest field `late_event_policy` still reads `reject`.
Timers fire in event-time order once the watermark reaches them. Those that are due fire before the
next step takes rows and before a checkpoint is taken:

- A row may set a timer at any time. A time behind the watermark becomes the watermark. The timer
  fires after the rows of the same step, so a later one of them can still replace or cancel it.
- A timer callback may set a timer only later than its own time. A periodic timer therefore fires
  once for every period that the watermark passes. After a long gap in event time, sources pause
  until those callbacks have run. Outside a cluster, no checkpoint starts before then. In a
  cluster, or when the checkpoint had already started, it fails if they outlast its timeout. That is
  a pipeline fault, and a supervised pipeline restarts from the checkpoint before it. In a cluster
  the restart can meet the same gap again, so set a checkpoint timeout longer than the catch-up.

Local subscriptions use in-memory replay history. Cluster subscriptions expose committed output
for materialised views and, partition-ordered, for certified non-windowed keyed aggregates.
Neither a separate snapshot query followed by a subscription nor a client cursor establishes an
atomic snapshot-plus-tail or transactional external-consumer guarantee. See the
[subscription boundaries](../../docs/SQL_REFERENCE.md#subscribe-over-the-postgres-wire-protocol)
before designing consumers.

## DataFusion memory limit

Every `LaminarDB` has a shared 256 MiB limit for participating fallible DataFusion reservations.
Set `LaminarConfig::datafusion_memory_limit_bytes` or
`LaminarDB::builder().datafusion_memory_limit_bytes(bytes)` to change it; zero is rejected.
The limit applies in embedded, single-node and cluster modes, per DB instance (per node in
a cluster). Main queries, connector operator graphs, sink-filter contexts and local-table
diagnostics share the budget, including concurrent queries and restarted graph generations.
DB-owned contexts disable disk spilling. Exhaustion returns an allocation/query error;
streaming delivery and recovery handle it as any other failure.

This is a reservation limit, not a process RSS cap. Direct Arrow/expression allocations,
managed operator state, queues, tables/MVs, checkpoint scratch and connector-owned I/O
contexts have separate ownership. Standalone `laminar-sql` factories and its thread-local
lambda evaluation context retain upstream defaults and do not join a DB's pool. The default
is an execution policy, not a qualified production memory envelope; size it for the workload
and leave headroom for allocations outside DataFusion reservations.

## Connector source queue limit

The connector-to-coordinator FIFO has a shared **64 MiB** Arrow-byte limit in all modes,
in addition to its default 64-message capacity. Set `LaminarConfig::source_queue_max_bytes`
or `LaminarDB::builder().source_queue_max_bytes(bytes)` to change it. Direct coordinator
users set `PipelineConfig::source_queue_max_bytes`. Zero and values above
`MAX_SOURCE_QUEUE_BYTES` are rejected before connector startup.

Admission charges retained Arrow array capacity and batch/column descriptors, including
backing buffers of slices, nested arrays and views. Shared buffers are charged independently
for each queued batch/column. A message retains its charge while parked and while staged, until
its graph port admits it or the cycle discards it; the shutdown drain releases it at staging.
A single oversized batch faults the source without settling
its cursor. Full queues backpressure producers; shutdown-tail sends use the same byte limit.
Barriers share the ordered FIFO but do not consume data-byte capacity.

Each source may additionally hold one validated batch while waiting for capacity or a cursor,
up to the queue limit per source. Connector decoding happens before this validation and has
its own memory ownership. Schemas/cursor metadata, embedded push rings, staged cycles, graph
ports, replay buffers, sinks and checkpoints are outside this queue budget. Dequeue/staging
does not prove that the Arrow buffers have been freed. Size these owners separately; this
limit does not establish a whole-process RSS envelope.

## Embedded push source limits

Each registered in-process source has a **64 MiB** Arrow-byte cap for batches queued until
the pipeline receives them. Set `LaminarConfig::push_source_max_bytes` or
`LaminarDB::builder().push_source_max_bytes(bytes)` to change it. Zero and values above
`laminar_core::streaming::MAX_SOURCE_QUEUED_BYTES` fail DB construction. This covers typed
`SourceHandle` pushes after Arrow conversion, raw pushes, SQL inserts and API writers.
Multiple handles for the same source share the cap; separate sources have separate caps.
The setting does not change cluster SQL or delivery admission.

Accepted pushes are never dropped from the queue. They wait there until the running pipeline
reads them, including pushes made before `start()` or while the pipeline is stopped, so a source
that no running pipeline reads fills its queue and then rejects. Rows the pipeline has already
read follow its delivery guarantee: this source is not replayable, so a restart can lose them. Pushes reject immediately on count
or byte saturation (`StreamingError::ChannelFull`),
or reject a batch larger than the entire budget (`BatchTooLarge`). Rejected batches do not
advance the source sequence or change snapshot history. Typed `push_batch` reports the number
of records admitted before its first failed conversion chunk. `is_backpressured` includes
byte saturation. Writer `flush` remains a no-op; it does not drain or release queued input.

Each source's snapshot history has an **independent cap of the same size** plus its
batch-count limit. Successful pushes evict the oldest history until both bounds fit; this
does not discard queued input. Queue reservations last until the pipeline receives the batch.
Snapshot readers take ownership of their returned batch references, which can outlive history
eviction.

The two caps measure retained Arrow storage using the
[core admission contract](../laminar-core/README.md#in-process-source-admission). Each concurrent
caller may additionally hold its input and typed-conversion scratch before admission. Caller-held
batches, active query snapshots, query-result queues, graph/staged state and other downstream
owners are outside these caps. Query-result queues keep their own count bound. The
connector-to-coordinator `source_queue_max_bytes` setting governs a separate owner; neither
setting is a whole-process memory guarantee.


## Graph input limits

Graph ports enforce `pipeline_max_input_buf_batches` (256 by default; zero disables it)
and the optional `pipeline_max_input_buf_bytes` limit. Configure them through `LaminarConfig`
or the same-named builder methods. The byte cap is disabled by default; a configured cap must
be greater than zero. Single-node and cluster servers expose both settings under `[server]`.

Admission includes source priming and checks the complete incoming batch set against current
port ownership before retaining it. Arrow slices, nested arrays and views charge their retained
backing storage, plus fixed batch/column charges. Each fan-out edge charges independently,
including aliases. These conservative per-port charges are not a process-wide memory bound.
Caller/staged inputs, operator execution scratch, result/subscription ownership, schema metadata,
allocator overhead and vector spare capacity remain separate owners.

Source input waits for room: the coordinator stages a source message only when it fits the
ports of that source, counting what the cycle has already staged. The first message that does not
fit waits in the coordinator's single parked slot and every later message waits behind it in the
FIFO, so one full source port holds intake for all sources. A source batch that cannot fit even
an empty port raises `GraphBufferBudgetExceeded`.

`Backpressure` retains input and withholds source progress when a producer can be deferred before
execution. Cached SQL retries read that retained input. Multiple streaming inputs have distinct
ports and provider bindings, with at most 256 dynamic inputs per query; reference/lookup tables
remain separate providers. An operator runs only while each port it feeds is below its limit, and
its output, which exists once it has run, is admitted whole: a port can exceed its limit by one
run's output, and the gate holds the producer until the consumer drains it.

Source intake waits under both `Backpressure` and `Fail`. `Fail` keeps operator ports exact: it
halts at the pre-execution capacity gate, and an already-executed result that cannot fit raises
`GraphBufferBudgetExceeded`. The pipeline halts before publishing the
rejected admission to graph destinations, and its possibly mutated graph cannot run or checkpoint
again. Reduce batch size or raise the configured limit and resolve the terminal fault before
restoring a committed cut. Ordinary retry/stop/start cannot reuse that graph; cluster terminal
fault authority survives process restarts. Best-effort `ShedOldest` evicts the oldest queued and
incoming batches before admitting the retained suffix, including dropping a batch that cannot fit by itself;
`shed_records_total` records discarded rows. Durable delivery still rejects `ShedOldest`.

## Reference-table memory limits

Each embedded or single-node reference table defaults to **1,000,000 live rows** and a
**256 MiB retained-memory charge**. Set `LaminarConfig::reference_table_max_rows` and
`reference_table_max_bytes`, or the corresponding builder methods, before opening the DB.
Both limits must be nonzero. They apply independently to every table; cluster reference-table
enrichment and mutation remain rejected.

An upsert checks its final distinct keys, with the last occurrence winning within a batch.
`DbError::ReferenceTableQuotaExceeded` rejects growth before changing rows or readiness.
Snapshot keys must be unique. Startup reads one snapshot batch at a time into a bounded
candidate and closes all sources on failure. Every candidate is validated before any table
is replaced; recovery applies the current limits to the selected checkpoint without falling
back to an older cut. A rejected multi-table refresh or restore leaves the previous complete
installation intact.

The byte charge includes encoded key bytes, conservative per-row/column/array descriptors,
and the full capacity of retained Arrow allocations. An allocation shared by columns, rows
or successive batches counts once within a table, and independently in other tables.
Nested children, dictionaries, views and validity buffers participate. One surviving row
can retain a large old buffer: replacement releases that charge only when its last live
reference is gone. Complete snapshot replacement removes absent keys; an empty replacement
or `DROP TABLE` releases all live charges. No live keys are evicted to satisfy a quota.
Buffers keep their sharing. For custom/external allocations the charge uses the original
allocation extent reported by Arrow, even for a zero-length slice. Memory retained by an
opaque owner beyond the region exposed to Arrow is outside this charge.

This is a per-table live-state limit. Hash-map spare capacity, allocator and schema overhead,
caller-held inputs, query snapshots and checkpoint scratch are separate. An update may also
hold one incoming batch and its key/delta scratch. Refresh or restore can hold the old live
state plus one quota-checked candidate per table, and one decoded incoming batch; checkpoint
decoding keeps its own 256 MiB encoded-image limit. Captured checkpoints can pin old
buffers after live charges are released and retain their separate capture/encoding budgets.
These owners must be included when sizing process memory; the table quota does not bound RSS.

## Materialized-view memory limits

Embedded and single-node databases default to **1,000,000 live rows / 256 MiB per MV**.
Set `materialized_view_max_rows` and `materialized_view_max_bytes` through `LaminarConfig`
or the builder. Both must be nonzero. A cluster node applies them to its part of each view.

Aggregate snapshots and keyed upserts reject a final state above either limit. Multisets
count distinct stored rows; their charge includes the complete encoded row and count.
Append views count the rows waiting for the next checkpoint (the whole retained log without
checkpointing), and a cycle that would exceed a limit fails instead of dropping rows.
Checkpoint restore rejects over-limit images without dropping committed rows to make them fit.

All affected views pass quota and multiplicity validation before a cycle changes any MV or
publishes MV subscription output. A quota failure halts the pipeline and leaves source cursors
uncommitted: recovery would replay the same rows into the same view and reach the limit again.
Multiset cycle publication also preflights the snapshot expansion guards (1,000,000 expanded
rows and a 256 MiB encoded-row estimate), whether or not a subscriber is attached. Counted checkpoints retain multiplicities without
expanding them; reads continue to enforce those snapshot guards.

Arrow batches charge Arrow-reported backing capacity and batch/column metadata, including nested,
dictionary and view arrays. Upserts charge owned encoded keys, scalar allocation sizes and
row metadata. Shared backing buffers are conservatively counted per stored batch or scalar.
Replacements, deletes and append eviction release the corresponding live charge.

These are per-view live-state limits, not an RSS limit. Hash-map spare capacity,
schema/converter/allocator overhead, unreported external ownership and caller-held inputs are
separate. Keyed cycle staging is bounded to twice the configured row and byte limits, plus
fixed metadata for at most that many staged entries. This permits full replacement and old-row
retractions before final live-state admission. Replaced values and cancelled multiset deltas
release their staging charge. Each input batch must also fit a conservative Arrow row-encoding
estimate under those staging limits before conversion. String/binary views charge their logical
lengths; dictionaries reserve the largest value per row as well as conversion scratch. Large
net-neutral cycles, complex dictionary values or heavily aliased inputs can therefore
be rejected even if their final live state would fit. All modes validate input column names,
types and nullability before staging; keyed input requires exactly one Int64 weight column.

Cycle preflight retains staged deltas for every affected MV at once, plus the output
batches already held, one candidate scalar row and conversion scratch. These separate per-view charges do not
establish a combined process bound; configure source and graph admission and reserve headroom as
well. It does not clone live row maps or old append batches. Recovery may hold old stores, decoded
checkpoint batches and private quota-checked replacement stores together. Query/subscriber
materialisation and pinned checkpoint captures need additional headroom and keep their own
separate guards.

## Flow control and backpressure

Every buffer between a source and a sink or subscriber is bounded, and each one has a single
response when it is full. A slow consumer makes its producer wait. Rows are shed only under
best-effort delivery and are counted. State budgets fail closed, and external readers are
disconnected. Accepted input is never dropped silently. Metric names below are as registered;
the server's `/metrics` endpoint adds the `laminardb_` prefix.

| Boundary | Modes | Bound (default) | When full | Metrics |
|---|---|---|---|---|
| In-process push queue (`insert`, source handles, writers) | embedded, single-node | per source: `default_buffer_size` messages (65,536, or 32,768 under the `Embedded` profile and 131,072 under `Durable`) and `push_source_max_bytes` (64 MiB) | the push returns `ChannelFull` | `SourceMetrics::is_backpressured` |
| Connector-to-coordinator FIFO | all | shared: 64 messages and `source_queue_max_bytes` (64 MiB) | the source task waits | `source_queue_wait_seconds_total{source}`, `source_queue_messages`, `source_queue_reserved_bytes` |
| Coordinator drain | all | 10,000 messages or 1 ms per cycle, and the room left on each source's graph ports | the first message that does not fit waits in a parked slot and the FIFO waits behind it | `intake_paused_seconds_total{reason="port_backpressure"}`, `cycles_backpressured_total` |
| Intake fences (recovery, vnode transition, handoff) | all | — | intake waits | `intake_paused_seconds_total{reason="fence"}` |
| Graph input ports | all | `pipeline_max_input_buf_batches` (256); `pipeline_max_input_buf_bytes` (unset) | the producer waits; under the default `Backpressure` policy one run's output may exceed the limit, and a source batch larger than an empty port halts the pipeline (see [graph input limits](#graph-input-limits)) | `input_buf_bytes{stream}`, `shed_records_total{stream}` |
| Operator state | all | `pipeline_max_managed_state_bytes` (256 MiB, a lower-bound charge) over aggregates, windows, joins, process functions, temporal filters and analytic window frames; 1,000,000 groups per aggregate or window | the budget and the group cap halt the pipeline (LDB-4008) | `managed_state_accounted_bytes`, `managed_state_budget_ratio`, `vnode_state_bytes_max`, `vnode_state_bytes_mean`, `vnode_groups_max`, `vnode_hottest` |
| Shuffle between nodes | cluster | 256 frames, 32 MiB per peer and 128 MiB per node, each direction | the sending operator waits; gRPC flow control pushes back | `shuffle_send_wait_seconds_total{peer}`, `shuffle_sent_bytes_total{peer}`, `shuffle_sent_rows_total{peer}`, `shuffle_budget_used_bytes{direction}`, `aggregate_shuffle_rows_total{operator,form}` |
| Materialised views | all | 1,000,000 rows and 256 MiB per view | the pipeline halts (LDB-8003), leaving source cursors uncommitted (see [materialised-view memory limits](#materialized-view-memory-limits)) | — |
| Sink command queue and epoch gate | all | 32 commands per sink; a checkpoint-committable sink accepts writes only in an open epoch | the coordinator waits; the write timeout starts once the epoch is open | `sink_command_queue_depth{sink}`, `sink_epoch_gate_wait_seconds{sink}` |
| Local subscriptions | embedded, single-node | per-log byte caps; 256 MiB per process | a slow reader gets `Lagged` and is closed | `subscription_log_bytes` |
| Cluster subscription output | cluster | 256 MiB pending per node | at half, a checkpoint is requested; at three quarters, intake pauses | `cluster_subscription_pending_bytes`, `intake_paused_seconds_total{reason="output"}` |

Waits have no default deadline: under load or skew a slow peer or sink is expected to make its
producer wait, and a deadline would turn that wait into a recovery round. Two opt-in limits fail
a wait that stops making progress as a recoverable fault instead, recovering from the last
checkpoint. `StreamCheckpointConfig::sink_epoch_gate_stall_timeout_ms` applies in every mode to a
write waiting for a checkpoint-committable sink's epoch, and fires when the epoch stays in one
state that long. The server's `[server] shuffle_send_stall_timeout` applies to a cluster shuffle
send waiting for a byte budget or a stream queue slot. Each must exceed the checkpoint interval
plus the checkpoint timeout, since a healthy epoch can stay closed for that long.

None of these budgets bounds process memory. On its first `start`, a database logs a warning if
its per-node budgets add up to more than the process's cgroup memory limit. Attached engine
metrics export each budget as `memory_budget_bytes{area}`, and the limit as
`cgroup_memory_max_bytes`. A process without a cgroup memory limit is not checked. An embedded
database's default per-node budgets add up to 1,088 MiB, or 1,600 MiB with checkpointing. The
server README's "Memory limits and production tuning" section lists the areas.

`intake_paused_seconds_total` reasons are exclusive: a fence takes precedence over output
pressure, and both over port pressure. `source_queue_messages` is sampled at each coordinator
wake. `sink_epoch_gate_wait_seconds` observes only waits; a write into an open epoch is not
recorded.

Aggregates and managed windows report the `vnode_*` gauges. Each summarises one operator's
accounted state over the vnodes this node holds state for, refreshed every 32 cycles. `vnode_state_bytes_max` against `vnode_state_bytes_mean`
shows imbalance within a node. Comparing `sum by (instance)` of `managed_state_accounted_bytes`
across nodes shows imbalance between nodes. `vnode_hottest` is the id of the largest vnode, with
ties going to the lowest id. Window operators count a key once per open window or session. In a
cluster, `GET /api/v1/cluster/vnodes/load` lists each vnode's live state, applied rows and
committed frame bytes (see the server README, "Reading skew").
`aggregate_shuffle_rows_total` counts, per aggregate, the rows owned by another node
(`form="input"`) and the rows sent for them (`form="sent"`). They are equal for keyed
aggregates; a global aggregate sends one partial row per batch.

`shuffle_send_wait_seconds_total` is the time sends to a peer waited for byte budget or a queue
slot. Sends to one peer take turns and the turn is not counted, so the series tracks how long the
peer's stream was blocked. The sent series count Arrow IPC data frames queued to the peer;
frontiers and barriers are excluded. `shuffle_budget_used_bytes` reads the node's 128 MiB data
budget in each direction. Inbound bytes stay held until the operator reading the frame has
consumed it, so a value near the cap means this node consumes slower than its peers send.

## Feature Flags

Flags marked "yes" are in the default feature set.

| Flag | Default | Purpose |
|------|---------|---------|
| `kafka` | yes | Kafka source and sink connectors |
| `kafka-zstd` | | Zstandard compression in librdkafka (implies `kafka`) |
| `postgres-cdc` | yes | PostgreSQL CDC source (every mode; in a cluster, both output modes, with or without the initial copy); also builds the `postgres` lookup and reference-table connector |
| `postgres-sink` | yes | PostgreSQL sink |
| `mongodb-cdc` | yes | MongoDB change-stream source (in a cluster only with `snapshot.mode = never`), sink, and `mongodb` on-demand lookup connector |
| `delta-lake` | through `delta-lake-all` | Delta Lake source, change-feed source, sink, and lookup connector |
| `delta-lake-s3` / `delta-lake-azure` / `delta-lake-gcs` | through `delta-lake-all` | Cloud storage backends for Delta Lake (imply `delta-lake`) |
| `delta-lake-unity` / `delta-lake-glue` | through `delta-lake-all` | Databricks Unity / AWS Glue catalogues for Delta Lake (imply `delta-lake`) |
| `delta-lake-all` | yes | All Delta Lake storage backends and catalogues |
| `iceberg` | yes | Apache Iceberg source, sink, and lookup connector |
| `iceberg-gcs` / `iceberg-azure` | | Google Cloud Storage / Azure storage (experimental) for Iceberg through a REST catalogue |
| `websocket` | yes | WebSocket source and sink connectors |
| `files` | yes | File source (AutoLoader) and sink (rolling files) |
| `parquet-lookup` | yes | Parquet schema and codec helpers; no standalone connector |
| `otel` | yes | OpenTelemetry OTLP/gRPC source |
| `nats` | yes | NATS and NATS JetStream source and sink connectors |
| `rabbitmq` | | RabbitMQ source and sink connectors |
| `ibmmq` | | IBM MQ source and sink connectors; the IBM MQ client library is loaded at run time |
| `fix` | | FIX initiator source; builds the QuickFIX C++ engine with CMake |
| `fpml` | | FpML documents on the files, Kafka, RabbitMQ and IBM MQ sources and in FIX fields; builds libxml2 with CMake (implies `files`) |
| `api` | | FFI-friendly API module with `Connection`, `Writer`, `QueryStream` |
| `ffi` | | C FFI layer with `extern "C"` functions and the Arrow C Data Interface (implies `api`) |
| `cluster` | | Distributed mode with gRPC control plane, vnode state, and gossip/static discovery; at-least-once, plus exactly-once where the sources and sinks are certified for it |
| `aws` / `gcs` / `azure` | | Object-store checkpoint backends (forwards to laminar-core); `checkpoint-aws`, `checkpoint-gcs` and `checkpoint-azure` are aliases |
| `remote` | | OpenAI and Anthropic inference backends for the AI functions, with rate limiting |
| `local` | | Local ONNX inference backend for the AI functions |
| `process-remote` | | gRPC transport for remote process-function workers |
| `benchmark-internals` | | Exposes private cluster paths to the Criterion benchmarks; not for applications (implies `cluster`) |

## Related Crates

- [`laminar-core`](../laminar-core) -- Operators, streaming channels, window assigners, checkpoint barriers, storage
- [`laminar-sql`](../laminar-sql) -- SQL parser and DataFusion integration
- [`laminar-connectors`](../laminar-connectors) -- External system connectors
- [`laminar-derive`](../laminar-derive) -- Derive macros for typed data handling

