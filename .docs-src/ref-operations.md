## Production guide {#production}

LaminarDB is pre-1.0. Before you rely on it, run your own workload through normal load, a burst,
a restart and a node failure, and measure what each costs. The settings below are the ones that
decide whether a deployment survives those tests.

### Checklist {#production-checklist}

| Area | Do this | Settings |
|---|---|---|
| Durability | Point checkpoints at persistent storage. The default is the temporary directory, which does not survive a reboot. A single node needs a local `file://` path on a persistent volume for at-least-once and exactly-once; a cluster needs S3, GCS or Azure Blob Storage. | `[checkpoint] url` |
| Delivery | Choose the guarantee and check every source and sink pair against the [admission matrix](#delivery). A pipeline that cannot meet it is refused at startup. | `[server] delivery` |
| Replay | Give replayable sources a start position that survives a restart: a Kafka source under at-least-once starts from `earliest`, a timestamp or explicit offsets. | connector options |
| Authentication | Set a long random console token (`openssl rand -hex 32`). Every cluster node uses the same one. | `console_token` |
| Transport | Put HTTP behind a TLS-terminating proxy. Turn on TLS for pgwire and mutual TLS for cluster control and shuffle. Keep gossip on a private network. | [security](#security) |
| Browser access | Restrict CORS to the origins that need the API, such as the Console. | `console_cors_allowed_origins` |
| Memory | Set the container limit above the measured peak, and keep the sum of the engine budgets below it. | [memory](#production-tuning) |
| Event time | Bound how far ahead of the clock an event may move a watermark, and let idle inputs stop holding watermarks back. | [event time](#event-time) |
| Timeouts | Keep `checkpoint.timeout` above the slowest observed checkpoint. Add stall timeouts only once you know your healthy pauses. | [timeouts](#timeouts) |
| Shutdown | On Kubernetes, set `terminationGracePeriodSeconds` above `drain_timeout` plus shutdown time (the chart refuses less than `drainTimeoutSeconds + 60`). | `drain_timeout` |
| Monitoring | Scrape `/metrics`, alert on checkpoint failures, backpressure and memory, and probe `/ready`. | [monitoring](#prometheus) |
| Logging | Keep pgwire audit events with `RUST_LOG=info,audit=info`. | `RUST_LOG` |
| Allocator | On Linux, start from `MALLOC_CONF=background_thread:true,metadata_thp:auto`. | [allocator](#allocator) |
| Upgrades | Read the changelog for cluster protocol changes before a rolling upgrade. | [upgrades](#upgrades) |

### Memory {#production-tuning}

The engine bounds each owner of memory separately. The budgets are admission limits, not a cap on
process memory: connector decoding, Arrow buffers, query scratch, checkpoint encoding and allocator
overhead come on top. Size the container from measurements.

| Budget | Default | Scope | When it is full |
|---|---|---|---|
| `datafusion_memory_limit_bytes` | 256 MiB | per node | The query fails; nothing spills to disk. |
| `source_queue_max_bytes` | 64 MiB | per node, shared by every source | Sources wait. A single batch larger than the limit faults the source. |
| `pipeline_max_managed_state_bytes` | 256 MiB | per pipeline (per node's vnodes in a cluster) | The pipeline halts with LDB-4008 rather than recover into the same state. |
| `pipeline_max_input_buf_batches` / `_bytes` | 256 batches / no byte limit | per graph input port | The producer waits. |
| `materialized_view_max_rows` / `_bytes` | 1,000,000 rows / 256 MiB | per view | The cycle fails before the view changes. |
| `materialized_view_read_cache_bytes` | 256 MiB | per node | Older decoded state is evicted. |
| `reference_table_max_rows` / `_bytes` | 1,000,000 rows / 256 MiB | per table loaded whole | Loading or refreshing fails before the table changes. |
| `checkpoint.max_node_data_bytes` | 512 MiB | per node | Capture pauses until uploads finish; recovery reads at most this much at once. |

An aggregate or window that would hold more than 1,000,000 groups also halts with LDB-4008.

At startup the server adds up its per-node budgets and compares them with the process's cgroup
memory limit (`memory.max`, or `memory.limit_in_bytes` under cgroup v1). If they exceed it, it logs
a warning naming each budget; it never stops startup. With the defaults the per-node total is
1,600 MiB on a single node and 1,856 MiB on a cluster node (which adds subscription output and
shuffle buffers), before per-view, per-table and per-source limits. `/metrics` reports each budget
as `laminardb_memory_budget_bytes{area}` and the limit as `laminardb_cgroup_memory_max_bytes`.

To size a deployment:

1. Run a representative peak workload with durable checkpoints.
2. Record peak RSS, source lag, `laminardb_cycles_backpressured_total`,
   `laminardb_input_buf_bytes`, `laminardb_managed_state_accounted_bytes`, checkpoint size and
   checkpoint duration during normal load, bursts and recovery. The managed-state figure is a lower
   bound; use RSS for memory.
3. Set the memory limit above the measured peak with room for a restore, when old and new state
   can exist together.
4. If a queue or port saturates, look at batch size and downstream capacity before you raise its
   limit.
5. Set `max_node_data_bytes` above the largest checkpoint a node writes and, in a cluster, above
   what one node reads in a recovery or handoff. Then test a restart and a node failure.

### Checkpoints and timeouts {#timeouts}

- `checkpoint.interval` (default 10 s) trades replay work after a failure against storage traffic.
  At-least-once output repeats at most the input since the last checkpoint.
- `checkpoint.timeout` (default 120 s) must stay above the slowest healthy checkpoint. In a cluster
  it also bounds each recovery phase and is the base of `drain_timeout`.
- Waits have no deadline by default, because under load a slow peer or sink is expected to hold
  its producer back. Two opt-in settings turn a wait that stops making progress into a recoverable
  fault, which recovers from the last checkpoint: `shuffle_send_stall_timeout` (cluster) and
  `checkpoint.sink_epoch_gate_stall_timeout` (exactly-once sinks). Each must exceed
  `checkpoint.interval` + `checkpoint.timeout`, because a healthy epoch can stay closed for one
  interval and one attempt.
- `recent_read_interval` lets a waiting `recent` read bring the next checkpoint forward. Each early
  checkpoint also commits exactly-once sinks, so it adds storage and sink traffic.

### Event time {#event-time}

- `event_time_max_future_skew` (default 5 minutes) stops a clock-skewed or corrupt event from
  pushing a watermark far into the future and closing windows early.
- `source_idle_timeout` marks a quiet source or partition idle so that it stops holding the
  watermark back. Without it, one silent Kafka partition stalls every window downstream.
- `temporal_join_idle_history_retention` is required for temporal joins and bounds the versions
  kept while the input is idle.
- A source's watermark (`WATERMARK FOR ts AS ts - INTERVAL '5' SECOND`) sets how long windows wait
  for late events. With `EMIT ON WINDOW CLOSE`, a row for a closed window is dropped, counted in
  `window_late_dropped_total` and reported by a warning in the log; `ALLOW LATENESS` keeps windows
  open longer on a single node.

### Security {#security}

| Surface | Default | Production setting |
|---|---|---|
| HTTP API and WebSocket | Plain HTTP on `127.0.0.1:8080`; open when no token is set | `console_token`, TLS at a proxy, `console_cors_allowed_origins` |
| `/health`, `/ready`, `/metrics` | Always public | Expose them only to your probes and Prometheus |
| PostgreSQL wire protocol | Off; trust authentication on loopback when on | MD5 users, `pgwire_tls_cert` and `pgwire_tls_key`, `pgwire_tls_client_ca` for mTLS, `pgwire_tls_min_version = "1.3"` |
| Cluster control and shuffle gRPC | Plain, unauthenticated | The four `cluster_tls_*` keys; roll them out to every node at once |
| Gossip, static heartbeats, HTTP forwarding between nodes | Plain | A private network or security group |
| Connector credentials | | `$${NAME}` references resolved from each node's environment, never literals in the file |

Tokens are compared in constant time, and HTTP access logs record the route template, never the
query string, so a `?token=` does not reach the logs. pgwire limits pending handshakes to 64 and
throttles repeated authentication failures per client IP.

### Network and ports {#ports}

| Listener | Address | Protocol | Notes |
|---|---|---|---|
| HTTP API, WebSocket, probes, metrics | `bind` (default `127.0.0.1:8080`) | TCP | Cluster nodes also call each other here. |
| PostgreSQL wire protocol | `pgwire_bind` | TCP, optional TLS | Off by default. |
| Discovery | host of `bind`, port `gossip_port` (7946) | UDP for gossip, TCP for static | Cluster only. |
| Control gRPC | host of `bind`, ephemeral port | TCP, optional mTLS | Cluster only; advertised to peers. |
| Shuffle gRPC (Arrow IPC) | host of `bind`, ephemeral port | TCP, optional mTLS | Cluster only; advertised to peers. |

Because the gRPC ports are ephemeral, a network policy between cluster nodes must allow TCP on any
port, not only the declared ones. The Docker image declares ports 8080, 5432, 7946 and 7947; only
8080 is in use with its built-in configuration.

### Cluster operations {#cluster-operations}

Three layers scale independently. Source partitions or splits bound how input is read. Vnodes
(`key_groups`, fixed per deployment) are the unit of keyed state and ownership. Owners are the
nodes, each with a stable `node_id`; the leader spreads vnodes over them by rendezvous hashing.
Every ownership change uses one protocol: the leader takes a checkpoint, publishes the new
assignment, and the new owners restore the committed state of the vnodes they gain before intake
resumes.

- **Scale out.** Start a node with a new `node_id`. The leader adds it after a short debounce and
  a handoff checkpoint.
- **Scale in.** Send SIGTERM. Within `drain_timeout` the node lets a topology change in flight
  finish, announces that it is draining, and waits for the leader to move its vnodes. If time runs
  out it exits fenced and the survivors recover its vnodes when its lease expires (10 seconds).
- **Node failure.** When a process lease expires, the survivors take its vnodes from the last
  committed checkpoint through a coordinated recovery round. At-least-once output may repeat.
- **Hot keys.** More nodes do not split a hot key, add source partitions or speed up a slow sink.
  `laminardb_vnode_state_bytes_max` against `laminardb_vnode_state_bytes_mean` shows skew, and
  `GET /api/v1/cluster/vnodes/load` lists each vnode's state and input. Spread a hot key with a
  salted two-stage aggregate (see the SQL reference).
- **Restarts.** The first boot seals the file's definitions as the cluster catalogue. Later boots
  accept the file only if it matches the current catalogue or that original bootstrap exactly, so
  after changing topology through the API, keep the original file or update it to the current
  inventory.
- **Fixed timings.** A starting node waits 60 seconds for its peers and 30 seconds for its process
  lease. Leader and process leases last 10 seconds and renew every 2.

### Topology changes {#topology-changes}

A topology migration adds, drops or replaces sources, streams, views and sinks and keeps the state
and source positions of everything else.

- **Single node.** With a committed local checkpoint, send a script of `CREATE` and `DROP`
  statements to `POST /api/v1/sql`, or reload the configuration: the change is applied as one
  migration or not at all. Added streams, views and sinks start empty at the checkpoint, except a
  view over a kept changelog, which starts from its rows. A changed object is refused: drop it in
  one change and add it in the next. A running pipeline checkpoints, stops and starts again, so
  at-least-once sinks can see rows twice; exactly-once sinks publish each row once. Set
  `config_topology = "migrate"` to apply a changed file at startup.
- **Cluster.** Submit a script to `POST /api/v1/sql` or an operation to
  `POST /api/v1/cluster/topology/operations` with an `operation_id` and the
  `expected_parent_version`. The cluster pauses at a checkpoint and returns a receipt;
  `GET /api/v1/cluster/topology/operations/{id}` follows it through `planned`, `preparing`,
  `quiescing`, `cut_prepared`, `committed`, `activating` and `active`. A new Kafka source needs
  `'startup.mode' = 'earliest'` or `'latest'`, and a new sink a target that every node can use: see
  [Adding a sink to a running cluster](#adding-sinks).
- **Checking a change first.** `POST /api/v1/cluster/topology/validate` makes the leader's checks and
  creates no table and registers no schema. For an exactly-once Delta Lake sink with its own S3
  endpoint, the checks write one small object under the table's path and delete it, to learn whether
  the store supports conditional writes.
- **Replacing an exactly-once sink.** Send a `DROP` and a `CREATE` under a new name in one request:
  the output continues without a gap, and the checkpoints are kept. The same name is accepted only in
  a later request.
- **After a cluster migration** the owner map stays frozen until the new topology is active and has
  committed its own checkpoint. Do not scale while `GET /api/v1/cluster/topology` reports
  `live_migration`.
- **History.** The cluster keeps up to 64 operation identities, so a retried request returns its
  original outcome, and trims finished ones in the background from 32 on (sooner on large
  clusters). A retry whose identity was trimmed is judged as new.

#### Adding a sink to a running cluster {#adding-sinks}

A new sink gets the rows after the checkpoint at which the cluster pauses. The leader checks that it
can use its target before it accepts the request, and then every node does before the cluster pauses.

- Every node must run a release later than 0.47.0. Earlier ones do not check the target, and do not
  accept an exactly-once MongoDB sink.
- If the leader's check fails, the request is refused with `LDB-6066` and nothing changes.
- If another node cannot use the target, or cannot plan the change, for example because an environment
  variable is missing there, it tries again for up to 30 seconds and then withdraws the change. It does
  not start a check that would outlast that time, so a slow one gets fewer tries. The operation ends as
  `aborted`, and the pipeline goes on without a restart. No checkpoint commits while the change is
  open. `GET /api/v1/cluster/topology/operations/{id}` names the node and its error in `withdrawal`.
  Correct the cause and send the change again; an operation then needs a new `operation_id`.
- If a node stops before the change commits, the operation ends as `aborted` too, and the cluster
  recovers from its last checkpoint, as it does when a node stops at any other time. There is one
  exception: once every node has prepared the new topology, the change can still commit. The cluster
  then waits for that node: start it again with the same `node_id`.
- Kafka: the output topic must exist, with at least `partition.count` partitions if that is set. For
  exactly-once, the `commit.topic` must exist too, with the `cleanup.policy` exactly `compact`.
- Delta Lake, Iceberg, PostgreSQL and MongoDB: the table or collection must exist, or the sink must
  be allowed to create it with `auto.create` (PostgreSQL: `auto.create.table`; a MongoDB time series
  needs neither).
- The leader creates a missing table, and registers the schema of a sink with
  `schema.registry.auto.register`, once every other check of the request has passed. If the
  operation fails after that, the empty table stays, and the next attempt uses it.
- The check does not write rows, so it does not find a missing right to insert them, or to create
  the `commit.collection` of an exactly-once MongoDB sink. The cluster then recovers again and again
  until the account has that right.

### Upgrades {#upgrades}

- **Cluster, same protocol.** Nodes accept peers that speak the same cluster protocol, whatever
  their release. Replace one node at a time and wait for `/ready` to return 200 before the next.
  A topology request sent while a node rejoins is refused with `LDB-6061` until the handoff
  checkpoint commits, and can be retried.
- **Cluster, protocol change.** 0.46.0 is the first release that checks the protocol, so the
  upgrade to it, and to any release whose changelog says the protocol changed, needs a full stop:
  stop every node, then start them all on the new version. They continue from the last committed
  checkpoint. A node that speaks another protocol waits for peers and never becomes ready.
- **Cluster with a process function.** The upgrade from 0.47.0 needs a full stop too, although the
  protocol is the same.
- **Single node.** Stop, replace the binary and start; the server restores its last checkpoint.
- **Rollback.** Read the changelog first: some releases change stored formats that older releases
  cannot read.

### Allocator {#allocator}

Linux and macOS builds use jemalloc and Windows builds mimalloc. jemalloc reads `MALLOC_CONF` on
Linux (`_RJEM_MALLOC_CONF` on macOS) at process start.

| Goal | `MALLOC_CONF` |
|---|---|
| Baseline for a long-running server | `background_thread:true,metadata_thp:auto` |
| Lower RSS after bursty lakehouse sinks, at the cost of more system calls | `background_thread:true,metadata_thp:auto,dirty_decay_ms:3000,muzzy_decay_ms:0` |
| Print allocator statistics at exit | add `stats_print:true` |

`background_thread` returns freed pages to the operating system without waiting for the next
allocation; Linux builds turn it on by default, and macOS does not support it. Leave `narenas`
unset unless measurements say otherwise, and do not set `tcache:false`.

## REST API {#rest-api}

Every route except `/health`, `/ready` and `/metrics` needs
`Authorization: Bearer <console_token>`. Errors are JSON: `{"error": "..."}`. While a node starts, or while a cluster
completes a recovery round, protected routes answer 503; during recovery, SQL reads keep working.

### Health {#health}

| Route | Returns 200 when | Returns 503 when |
|---|---|---|
| `GET /health` | The pipeline is in any state except `Stopped`, including `Faulted` | The pipeline is `Stopped` |
| `GET /ready` | The node is serving, no recovery round is running, and the pipeline is `Running` or a planned cluster topology change is under way | Starting, fenced, recovering, or the pipeline is not `Running` outside a topology change |

A faulted pipeline is healthy but not ready, so a liveness probe on `/health` does not restart it.
Use `/ready` for readiness and alerting, and `GET /api/v1/pipeline/status` for the fault reason.

### Routes {#routes}

| Method and route | Purpose |
|---|---|
| `POST /api/v1/sql` | Run SQL; see [HTTP SQL](#http-sql). |
| `GET /api/v1/sources`, `/sinks`, `/streams`, `/streams/{name}`, `/mvs` | The catalogue. |
| `GET /api/v1/connectors` | Every connector in this build with its options, defaults and descriptions. |
| `GET /api/v1/graph` | Lineage: nodes and edges between sources, streams, process functions and sinks. |
| `GET /api/v1/process-functions` | The process functions of this node, and whether the pipeline runs them. |
| `POST /api/v1/checkpoint` | Take a checkpoint now. |
| `GET /api/v1/cluster/checkpoints` | Checkpoint status (in both modes, despite the path). |
| `POST /api/v1/reload` | Re-read the configuration file; see [hot reload](#hot-reload). |
| `POST /api/v1/pipeline/stop`, `/start` | Stop or start the pipeline; in a cluster, on every node unless `?local=true`. |
| `GET /api/v1/pipeline/status` | `pipeline_state` and the last fault. |
| `GET /api/v1/cluster` | Cluster only: this node and its subscription output counters. |
| `GET /api/v1/cluster/nodes` | Every member and its state: `Joining`, `Active`, `Suspected`, `Draining` or `Left`. |
| `GET /api/v1/cluster/leader` | The current leader. |
| `GET /api/v1/cluster/vnodes`, `/vnodes/load` | Vnode owners, and per-vnode state and input. |
| `GET /api/v1/cluster/topology` | Catalogue version, live migration and journal use. |
| `POST /api/v1/cluster/topology/validate` | Check a topology change without applying it. |
| `POST /api/v1/cluster/topology/operations` | Submit a topology change; returns 202 and an operation receipt. |
| `GET /api/v1/cluster/topology/operations/{id}` | Follow a topology change. |
| `GET /ws/{name}` | WebSocket subscription; see [WebSocket](#websocket-api). |

Topology responses use 409 for a conflict, 400 for invalid SQL, 422 for an unsupported change, 429
while planning is busy and 504 on a timeout; 429 and 504 carry `Retry-After: 1`. After a timeout,
read the operation's status and retry with the same `operation_id`.

## Hot reload {#hot-reload}

The server watches its configuration file (unless `LAMINAR_DISABLE_FILE_WATCH` is set) and reloads
on `POST /api/v1/reload`. Only `[[source]]`, `[[lookup]]`, `[[pipeline]]`, `[[sink]]` and `sql`
apply without a restart, and on a single node with a committed local checkpoint an added or removed
`[[process_function]]`. A change to `[server]`, `[checkpoint]`, `[discovery]`, `[supervision]`,
`node_id`, `[ai]` or `[models]`, or within a `[[process_function]]`, is reported as needing one.

| Situation | What a reload does | Status |
|---|---|---|
| Single node with a committed local checkpoint | Applies the whole file as one [topology migration](#topology-changes), or nothing. | 200 applied, 409 refused (nothing changed), 500 recorded but not started |
| Single node without a committed checkpoint | Drops removed and changed objects, then creates added and changed ones, statement by statement. | 200, or 207 when some statements failed |
| Cluster | Submits each `DROP` and `CREATE` as its own topology request. Prefer the topology API for cluster changes. | as above |

A second reload while one runs is refused with 409. Every reload increments
`laminardb_reload_total`.

## Delivery guarantees {#delivery}

A pipeline runs under one guarantee. Before any connector I/O, LaminarDB checks that every source
and sink can honour it, and refuses the pipeline if one cannot. It never downgrades silently.

| Guarantee | What you get | Needs |
|---|---|---|
| Best effort | No replay; output can be lost on failure. | Nothing. Not available in a cluster. |
| At-least-once | State and source positions restore from the last checkpoint and later input replays, so output can repeat. | Checkpointing and replayable sources. |
| Exactly-once | Committed output appears once. | A source certified for exact replay and a sink that commits with each checkpoint. |

| Source | One node | Cluster |
|---|---|---|
| Kafka, including Debezium | exactly-once | exactly-once |
| NATS JetStream, `consumer.mode = 'replay'` | exactly-once | exactly-once |
| Delta Lake change feed | exactly-once | exactly-once (object-store table) |
| Iceberg append read | exactly-once | exactly-once with `read.splits` |
| Files | exactly-once | exactly-once from an object-store directory with `splits` |
| Generator | exactly-once | exactly-once with `splits` |
| FIX | exactly-once | refused |
| PostgreSQL CDC, RabbitMQ, IBM MQ | at-least-once | at-least-once |
| MongoDB change stream | exactly-once (sharded clusters: MongoDB 8.0 or later) | exactly-once (sharded clusters: MongoDB 8.0 or later) |
| Iceberg snapshot read, NATS durable consumer, WebSocket, OpenTelemetry | best effort | refused |

| Sink | One node | Cluster |
|---|---|---|
| Kafka, including upsert | exactly-once | exactly-once (needs `partition.count`) |
| Delta Lake append | exactly-once | exactly-once on S3 or S3A; at-least-once on GCS, Azure and Unity Catalog |
| Delta Lake upsert | at-least-once | refused |
| Iceberg append | exactly-once | exactly-once with a REST catalogue on S3; at-least-once on GCS or Azure |
| MongoDB, including upsert | exactly-once (replica set or sharded cluster) | exactly-once (replica set or sharded cluster; upsert input placed by the sink key) |
| PostgreSQL, including upsert | at-least-once | at-least-once (upsert input placed by the sink key) |
| RabbitMQ, IBM MQ, NATS JetStream | at-least-once | at-least-once |
| Files | at-least-once | refused |
| WebSocket | best effort | refused |

The tables show each connector's strongest guarantee. A pipeline runs under a guarantee only if
every source and sink in it admits that guarantee. The
[full matrix](https://github.com/laminardb/laminardb/blob/main/docs/DELIVERY_GUARANTEES.md),
generated from the admission code, lists every guarantee each connector admits, the strongest one
for every pair, and the test evidence behind each exactly-once composition.

## Joins {#joins}

<span id="join-interval"></span><span id="join-temporal"></span><span id="join-lookup"></span>

| Join | Syntax | State it keeps |
|---|---|---|
| Interval join | `trades t JOIN orders o ON t.symbol = o.symbol AND o.ts BETWEEN t.ts AND t.ts + INTERVAL '10' SECOND` | Rows of both inputs until the watermarks pass the bound. Both inputs need watermarks. `INNER`, `LEFT`, `RIGHT`, `FULL`, semi and anti joins. |
| Temporal join | `trades t LEFT JOIN quotes FOR SYSTEM_TIME AS OF t.ts AS q ON t.symbol = q.symbol` | The versions of the right side, keyed by its primary key, bounded by `temporal_join_idle_history_retention`. `INNER` and `LEFT`. |
| Lookup join | `orders o JOIN customers c ON o.customer_id = c.id`, where `customers` is a lookup table | The whole table (`replicated`) or a bounded cache (`on-demand`). Window first and join the window's output: a windowed aggregate over a lookup join is not supported. |

The [SQL reference](https://github.com/laminardb/laminardb/blob/main/docs/SQL_REFERENCE.md#joins)
covers outer and anti joins, chains of interval joins and the cluster rules.
