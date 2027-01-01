# laminar-server

The standalone LaminarDB server binary, `laminardb`. It reads a TOML configuration file, builds the streaming pipelines it describes and serves a REST API.

## Features

- **TOML configuration** with `${VAR}` and `${VAR:-default}` environment variable substitution (`$${VAR}` keeps a literal `${VAR}`)
- **REST API** (Axum) for health checks, pipeline introspection, ad hoc SQL and manual checkpoints
- **PostgreSQL wire protocol** (optional) for `SELECT` and `SUBSCRIBE` from `psql` or any libpq client
- **Prometheus metrics** at `/metrics`
- **Hot reload** of sources, lookups, pipelines and sinks when the TOML file changes (file watcher with a 500 ms debounce), or on `POST /api/v1/reload`
- **Platform allocators**: jemalloc on Linux and macOS, mimalloc on Windows MSVC (see [Tuning the Allocator](#tuning-the-allocator-malloc_conf))
- **Docker and Helm** deployment with multi-architecture images

## CLI

```
laminardb [OPTIONS]

Options:
  -c, --config <CONFIG>            [default: laminardb.toml]
      --log-level <LOG_LEVEL>      [default: info]
      --admin-bind <ADMIN_BIND>
      --pgwire-bind <PGWIRE_BIND>  Postgres wire bind address (e.g. `127.0.0.1:5433`)
  -h, --help                       Print help
  -V, --version                    Print version
```

| Flag | Effect |
|---|---|
| `-c`, `--config` | Path to the configuration file, relative to the working directory. Relative paths inside `[[process_function]]` resolve against this file's directory. |
| `--log-level` | Log level for LaminarDB's own targets (`laminardb`, `laminar_server`, `laminar_db`, `laminar_core`, `laminar_sql`, `laminar_connectors`). Every other target, including dependencies and the pgwire `audit` events, is off. When `RUST_LOG` is set and valid, it replaces this filter entirely. |
| `--admin-bind` | Replaces `[server].bind`, the HTTP API address. In cluster mode its host part is also where the discovery, barrier and shuffle listeners bind. A non-loopback address still needs `console_token`. |
| `--pgwire-bind` | Replaces `[server].pgwire_bind`; an empty string turns the listener off. A non-loopback address, wildcards included, needs `pgwire_users`, `pgwire_allow_remote = true` and TLS (see [Authentication](#authentication)). |

A hot reload reads the file without these overrides, so after either bind override every reload reports `[server] section changed — requires restart`.

## Quick Start

```bash
# Build from source
cargo build --release --bin laminardb

# Run with a config file
./target/release/laminardb --config laminardb.toml

# Docker
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
docker run -d -p 8080:8080 -e LAMINAR_CONSOLE_TOKEN \
  -v laminardb-data:/var/lib/laminardb \
  laminardb/laminardb-server:latest

# Check health
curl http://localhost:8080/health
```

## Configuration

The [configuration reference](https://laminardb.io/docs/) describes every field. The example below
shows the common ones.

`[[process_function]]` configures a Python function and its source. With `handler_file` the server
runs the function's worker and restarts it; with `endpoint` it uses one that you run beside it, on a
Unix socket. Best-effort delivery, on a single node only, accepts any append-only source;
at-least-once needs a replayable connector source and durable checkpoints, and exactly-once also a
source and sinks that are certified for it. In a cluster every node
runs its own worker for the keys it owns and needs the same section, manifest and handler file. Once a
checkpoint has committed, a topology change decides which functions run: on a single node a
[reload](#hot-reload) makes it, and in a cluster you send it after every node has the section. See
the Python worker package for
[adding and dropping a function](../../python/laminardb_process/README.md#adding-and-dropping-a-function),
[running the worker](../../python/laminardb_process/README.md#running-the-worker) and
[delivery guarantees](../../python/laminardb_process/README.md#delivery-guarantees).

Set `LAMINAR_CONSOLE_TOKEN` before starting with this configuration. An HTTP bind on any address
other than loopback requires a console token; local development on loopback can omit it. Send it
as `Authorization: Bearer <token>` on protected routes. In a cluster, give every node the same
`console_token`: a node forwards checkpoint and topology requests to the leader with its own token.
HTTP TLS terminates at a trusted proxy; the pgwire and cluster TLS settings do not cover HTTP.
`/health`, `/ready` and `/metrics` need no token, so restrict network access to them.

How the file is read:

- `${VAR}` and `${VAR:-default}` are replaced from the environment across the whole file before it
  is parsed, comments included. A variable that is unset and has no default stops the load, even
  inside a comment. Write `$${VAR}` to keep a literal `${VAR}`. Values are inserted as they are,
  so a value containing `"` or `\` can break the TOML string around it.
- Unknown keys fail the load at the top level and in `[server]`, `[checkpoint]`, `[discovery]`,
  `[[source]]`, `[[sink]]` and `[[process_function]]`. In `[supervision]`, `[[lookup]]`,
  `[lookup.cache]`, `[[pipeline]]`, `[[source.schema]]`, `[source.watermark]`, `[ai]` and
  `[models]` an unknown or misspelt key is ignored without a warning, so check the spelling there.
- `bind` and `pgwire_bind` take an IP address and port; host names such as `localhost:8080` are
  refused.
- Top-level keys (`node_id`, `sql`) must come before the first `[table]` header, or TOML assigns
  them to that table.

```toml
[server]
mode = "single"             # "single" (standalone) or "cluster" (multi-node)
bind = "0.0.0.0:8080"       # HTTP API bind address
console_token = "${LAMINAR_CONSOLE_TOKEN}"
delivery = "at_least_once"  # pipeline-wide; cluster EO is connector-capability gated
config_topology = "refuse"  # single-node: "migrate" moves a committed checkpoint to a changed config at start
datafusion_memory_limit_bytes = 268435456 # shared per DB/node; 256 MiB default, must be > 0
source_queue_max_bytes = 67108864 # shared connector FIFO per DB/node; 64 MiB default
reference_table_max_rows = 1000000 # independently per local reference table; must be > 0
reference_table_max_bytes = 268435456 # retained-memory charge per local table; 256 MiB default
materialized_view_max_rows = 1000000 # per local MV; distinct rows for multiset storage
materialized_view_max_bytes = 268435456 # retained-memory charge per local MV; must be > 0
materialized_view_read_cache_bytes = 268435456 # decoded committed view state cached for reads; 0 disables
# pipeline_max_managed_state_bytes = 268435456 # managed operator state charge; 256 MiB default
# pipeline_max_input_buf_batches = 256 # per graph input port; 0 disables count limit
# pipeline_max_input_buf_bytes = 33554432 # optional per-port Arrow bytes; unset disables
# drain_timeout = "150s" # cluster SIGTERM handoff allowance; default checkpoint.timeout + 30s
# shuffle_send_stall_timeout = "10m" # cluster: fail a stuck shuffle send for recovery; unset waits
pgwire_bind = "127.0.0.1:5433"  # optional; enables Postgres wire protocol for SELECT and SUBSCRIBE
# Without [server.pgwire_users] the listener uses trust auth and stays on loopback.
# Any other address needs users, pgwire_allow_remote = true and TLS: see
# "Postgres Wire Protocol" below.
# Main I/O runtime worker count uses $TOKIO_WORKER_THREADS (default: logical CPUs).
# Streaming compute uses one separate single-threaded laminar-compute runtime.

[checkpoint]
# Provider-neutral object_store URL: absolute file://, s3[a]://, gs/gcs://,
# az://, abfs[s]://, or wasb[s]://.
# R2 and MinIO use s3:// with their endpoint option. Credentials come from the
# standard provider environment or [checkpoint.storage]. Cluster URLs must be
# visible to every node. A single-node server with at_least_once or exactly_once
# delivery needs file://. Cluster startup checks that the store supports conditional puts.
url = "file:///tmp/laminardb/checkpoints"
interval = "30s"
# Optional: while a `recent` view read waits for a newer checkpoint, the next one starts this
# long after the previous one ended instead of `interval` (shorter than `interval`; at least
# 100ms in cluster mode). Each early checkpoint also commits exactly-once sinks.
# recent_read_interval = "1s"
timeout = "120s" # checkpoint deadline and per-phase cluster assignment-recovery bound
# Optional: fail an exactly-once sink write for recovery when the sink's epoch stays in one state
# this long. Must exceed interval + timeout. Unset: the write waits for the epoch to open.
# sink_epoch_gate_stall_timeout = "10m"

# Provider features, accepted aliases, ambient identity, and native evidence:
# ../../docs/cloud-object-store-support.md

[[source]]
name = "trades"
connector = "kafka"
format = "json"
[source.properties]
"bootstrap.servers" = "localhost:9092"
topic = "market-trades"
"group.id" = "laminar"
"startup.mode" = "earliest" # at-least-once delivery cannot start from committed group offsets
[[source.schema]]
name = "symbol"
type = "VARCHAR"
nullable = false
[[source.schema]]
name = "price"
type = "DOUBLE"
[[source.schema]]
name = "ts"
type = "TIMESTAMP"
[source.watermark]
column = "ts"
max_out_of_orderness = "5s"

[[pipeline]]
name = "avg_price"
sql = """
SELECT symbol, AVG(price) AS avg_price
FROM trades
GROUP BY symbol, TUMBLE(ts, INTERVAL '1' MINUTE)
EMIT ON WINDOW CLOSE
"""

[[sink]]
name = "output"
pipeline = "avg_price"
connector = "kafka"
format = "json"
[sink.properties]
"bootstrap.servers" = "localhost:9092"
topic = "avg-prices"
```

Materialised views have no structured section. Declare them, and any other DDL, in the top-level
`sql` key, which must come before the first `[table]`. It runs after the structured sections, and
in a cluster it is part of the startup catalogue every node must agree on. A `[[sink]]` can read
only a `[[pipeline]]` or a process-function output, so write `CREATE SINK` in `sql` for a sink
that reads a view or stream defined there:

```toml
sql = """
CREATE MATERIALIZED VIEW trade_counts AS
SELECT symbol, COUNT(*) AS trades FROM trades GROUP BY symbol;
"""

[server]
# ...
```

## AI Functions

SQL functions (`ai_classify`, `ai_sentiment`, `ai_embed`, `ai_complete`, …) run a
named model resolved from a registry. A model is either **remote** (an LLM over
HTTP) or **local** (an ONNX encoder run in-process). AI functions run on a
single-node server; cluster mode does not load `[ai]` or `[models]`. Changes to
either section need a restart. Configure providers, models and per-task defaults:

```toml
[ai.providers.openai]              # kind inferred from the name (openai/anthropic/local)
api_key_env = "OPENAI_API_KEY"     # env var holding the key — the key is never stored in config

[ai.providers.local]
kind = "local"
cache_dir = "./models"             # where local models are cached / downloaded

[models.sentiment]
kind = "local"
task = "sentiment"
# downloaded from the Hugging Face CDN on first use; labels come from its config.json
source = "hf:onnx-community/distilbert-base-uncased-finetuned-sst-2-english-ONNX"

[models.writer]
kind = "remote"
task = ["complete", "summarize"]
provider = "openai"
model = "gpt-4o-mini"

[ai.defaults]                      # task → default model when a call omits `model => '…'`
sentiment = "sentiment"
complete = "writer"
```

**Local models need ONNX Runtime on the host.** The `local` backend loads the
ONNX Runtime shared library at run time instead of bundling it, so the build
does not depend on the host toolchain. Install ONNX Runtime **1.24 or newer**
and make the library loadable, either on the system search path or through `ORT_DYLIB_PATH`:

```bash
export ORT_DYLIB_PATH=/opt/onnxruntime/lib/libonnxruntime.so   # onnxruntime.dll on Windows
```

Local models are encoder-only (BERT / DistilBERT / MiniLM family) for `classify`,
`sentiment` and `embed`; generative tasks need a remote provider. If the
library is absent, local inference returns an error and the rest of the server,
remote AI included, runs normally.

## REST API

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Liveness probe |
| GET | `/ready` | Readiness probe (pipelines started; a planned cluster topology migration keeps it at 200) |
| GET | `/metrics` | Prometheus text metrics |
| GET | `/api/v1/sources` | List configured sources |
| GET | `/api/v1/sinks` | List configured sinks |
| GET | `/api/v1/streams` | List running streams |
| GET | `/api/v1/streams/{name}` | Stream detail by name |
| POST | `/api/v1/checkpoint` | Take a checkpoint now |
| POST | `/api/v1/checkpoint/expedite` | Internal: a node forwards a waiting `recent` read's request to the cluster leader, which starts the next periodic checkpoint early under `recent_read_interval` (202) |
| POST | `/api/v1/sql` | Run ad hoc SQL (`{"sql": "...", "read_level": "committed", "min_epoch": 42}`; both read fields optional; `read_level` is `latest`, `committed` or `recent`) |
| POST | `/api/v1/reload` | Reload the configuration file ([Hot Reload](#hot-reload)) |
| GET | `/api/v1/cluster` | Cluster status (only available when `server.mode = "cluster"`) |
| GET | `/api/v1/cluster/vnodes/load` | Per-vnode state of each keyed operator: this node's live state and every participant's committed frame bytes ([Reading skew](#reading-skew)) |
| GET | `/api/v1/cluster/topology` | Durable catalogue version and this process's activation evidence (console authorisation) |
| POST | `/api/v1/cluster/topology/validate` | Validate a topology candidate without applying it |
| POST | `/api/v1/cluster/topology/operations` | Submit one atomic migration with an operation UUID and expected parent version |
| GET | `/api/v1/cluster/topology/operations/{operation_id}` | Audited migration status (console authorisation) |
| GET | `/ws/{name}` | WebSocket upgrade for push-based subscriptions to a stream |

`POST /api/v1/sql` returns at most 1000 result rows (and stops after a 5s collection budget). When the result is larger, the JSON response sets `"truncated": true` and `data` holds the first 1000 rows; the field is omitted when the result is complete. Use SUBSCRIBE (pgwire/WebSocket) to stream unbounded results.

In cluster mode, DDL sent to `POST /api/v1/sql` becomes a topology migration and returns 202 with its receipt. A script of several DDL statements becomes one atomic migration. A script that mixes DDL with other statements is rejected before any of it runs.

On a single-node server that checkpoints to the local filesystem, a script of only `CREATE` and `DROP` statements for sources, sinks, streams, materialised views, tables and lookup tables sent to `POST /api/v1/sql` while the pipeline runs becomes one topology migration once a checkpoint can be taken. The server holds periodic checkpoints, takes one, stops the pipeline, records the migration in `catalog/local-topology-v1/` and starts the pipeline again from that checkpoint. The response is 200 with `result_type` `TOPOLOGY MIGRATION` and a `topology_migration` receipt: `catalog_version`, `parent_epoch`, `parent_checkpoint_id`, both pipeline identities, `phase` (`active`) and each object's `change` (`kept`, `added` or `removed`). Kept views and state continue from the checkpoint, and added ones start empty at it, except that an added view over a kept changelog aggregate or changelog view starts from its rows there. Kept reference and replicated lookup tables keep the rows they loaded, and added ones load their connector's snapshot when the pipeline starts again; an on-demand lookup table queries its connector on each cache miss. Only unchanged objects keep their state: a script cannot drop and create the same object, so changing a definition takes one migration that drops it, which discards its state, and a later one that creates it. Sources are not paused: a replayable source resumes from the checkpoint, so rows it delivered after it are processed a second time and at-least-once sinks may receive them twice, while under best-effort delivery a source that cannot replay loses them; exactly-once sinks publish every row once. A change the checkpoint cannot carry is refused before the pipeline is touched. A failure before the migration is recorded starts the previous pipeline again, unless the server is shutting down or fenced (`LDB-6044`); if that start fails, the error says the pipeline is down. If the migration is recorded but the pipeline does not start, the response is 500 with the error and the receipt in phase `committed`; the next start runs the migrated pipeline. A script that mixes these statements with others is refused with `LDB-6043`.

A query reads materialised views at `read_level`: `latest` (the latest completed cycle, which
recovery may roll back), `committed` (one committed checkpoint for every view in the query) or
`recent` (a committed checkpoint holding every record written to the views' Kafka sources before
the request arrived, waited for up to 30 seconds before the 5s collection budget starts; with
`[checkpoint] recent_read_interval` the wait brings the next checkpoint forward).
Omitted, it is `latest` locally and `committed` in cluster mode, where a node holds only part of
each view. A committed or recent response adds `epoch`, `checkpoint_id` and `taken_at_ms`; pass
the epoch back as `min_epoch` to read no earlier checkpoint. `min_epoch` without a committed or
recent level is rejected. A read that passes its 30 second deadline (a `min_epoch` that never
commits, or no checkpoint yet holding a recent read's records) answers 504; a recent read whose
source cannot be asked how far it has been written answers 502; other read errors, including a
recent read of a view over a source that cannot report it, answer 400. See
[Delivery guarantees](../../docs/DELIVERY_GUARANTEES.md#materialised-view-reads). While a cluster node completes a coordinated recovery round, it keeps answering reads and
keeps `/ws/{name}` subscriptions open; other statements and routes answer 503 until it ends.

Supported cluster DDL returns an asynchronous migration receipt. See the main
README's [topology support and limits](../../README.md#change-a-running-clusters-topology).

## Postgres Wire Protocol

When `[server].pgwire_bind` is set, the server also listens for Postgres clients over the simple and extended query protocols. A cluster node opens the listener when it starts serving and closes it, with every session, when it stops. Like HTTP SQL reads and WebSocket subscriptions, it keeps answering committed reads while the node completes a coordinated recovery round (see [Delivery guarantees](../../docs/DELIVERY_GUARANTEES.md#materialised-view-reads)):

- `SELECT` reads the database, with the same read levels as `POST /api/v1/sql`, chosen per connection: `SET laminar.read_level = 'latest' | 'committed' | 'recent' | 'default'` and `SET laminar.min_epoch = <n>`. `SHOW laminar.read_epoch` returns the epoch of the connection's last committed or recent read, and later committed and recent reads on the connection read no earlier epoch. A recent read fails with `0A000` when a source behind its views cannot report how far it has been written, `58000` when one cannot be reached, and `57014` when no checkpoint holds every source within 30 seconds. Rows stream as the client reads them; statements with bind parameters are rejected (`0A000`).

- `SUBSCRIBE <name> [AS OF EPOCH n] [WHERE <predicate>]`: local mode streams live output from a materialised view, source, or named stream. Cluster mode exposes committed output only for materialised views and certified non-windowed keyed aggregate streams. The query stays open until the client disconnects or a terminal error occurs.
- `SHOW`, `SET <key> = <value>` and a few driver built-ins (such as `SELECT version()` and `current_database()`) are accepted so that standard psql and libpq clients can connect. `SET` of names outside `laminar.*` changes database-wide session properties, not the connection's.
- `INSERT`, `UPDATE`, `DELETE` and DDL are rejected with an error that points to `POST /api/v1/sql`.

`WHERE` is compiled with DataFusion against the resolved output schema; an unresolved named-stream
schema is rejected. Local epoch replay uses byte-bounded in-memory history. Cluster replay uses
verified segments in the checkpoint store and is partition-ordered. There is no atomic
snapshot-plus-tail attachment or durable named-consumer cursor. See the
[subscription boundaries](../../docs/SQL_REFERENCE.md#subscribe-over-the-postgres-wire-protocol).

### Authentication

By default the listener uses **trust** auth and refuses any address other than loopback, on the assumption that a caller who can reach the loopback interface is already trusted. Trust auth never leaves loopback. To bind to a routable address, including a wildcard such as `0.0.0.0`, the listener needs three things: MD5 password users, an explicit `pgwire_allow_remote = true`, and TLS ([TLS](#tls) below). A configuration missing any of them fails at load or when the listener binds:

```toml
[server]
pgwire_bind = "0.0.0.0:5433"
pgwire_allow_remote = true        # required even with users configured
pgwire_tls_cert = "/etc/laminar/pgwire.crt"
pgwire_tls_key  = "/etc/laminar/pgwire.key"

[server.pgwire_users]
alice = "${ALICE_PASSWORD}"       # min 12 chars, validated at config load
```

Clients then connect with the password using the standard Postgres MD5 challenge flow:

```bash
PGPASSWORD=$ALICE_PASSWORD psql "host=db.internal port=5433 dbname=laminardb user=alice sslmode=require" -c "SELECT * FROM avg_price"
```

> **MD5 is here for libpq compatibility.** PostgreSQL 14 deprecated it in favour of SCRAM-SHA-256, which this listener does not support. Keep the listener on a trusted network segment, with TLS, and prefer client certificates (`pgwire_tls_client_ca`) where clients can present them.

A password is either plaintext of at least 12 characters or a pre-hashed value. Plaintext passwords sit in the TOML file, so use `${VAR}` substitution to take them from environment variables or a secret manager instead of committing them. To keep plaintext out of the file entirely, supply the `pg_authid`-style pre-hashed form: `md5` followed by `md5(password ‖ username)` as 32 lowercase hex characters. The wire protocol is unchanged; clients still send the same plaintext password.

```bash
# bash, where pw and user are the plaintext password and username:
printf '%s' "${pw}${user}" | md5sum | awk '{print "md5"$1}'
```

The listener logs an event under the `audit` target for every accepted and closed connection, failed authentication included, and for every TLS certificate reload. The default log filter (`--log-level`) covers only LaminarDB's own targets, so these events are dropped unless `RUST_LOG` enables them, for example:

```bash
RUST_LOG=laminardb=info,laminar_server=info,laminar_db=info,laminar_core=info,laminar_sql=info,laminar_connectors=info,audit=info
```

Forward them to your log pipeline or SIEM from there.

### TLS

Setting both `pgwire_tls_cert` and `pgwire_tls_key` enables TLS through [`tokio-rustls`](https://crates.io/crates/tokio-rustls) (aws-lc-rs backend). TLS is optional on a loopback listener and required on any other address and whenever `pgwire_tls_client_ca` is set. Both files must be PEM-encoded and must exist when the configuration loads; the key may be PKCS#8 or RSA.

```toml
pgwire_tls_cert = "/etc/laminar/pgwire.crt"
pgwire_tls_key  = "/etc/laminar/pgwire.key"
# Optional. Default "1.2"; set "1.3" to refuse TLS 1.2 handshakes.
pgwire_tls_min_version = "1.2"
# Optional. Enable mTLS: every client must present a cert chained to
# one of the roots in this PEM bundle. No revocation (CRL/OCSP) yet.
pgwire_tls_client_ca = "/etc/laminar/clients-ca.pem"
```

PostgreSQL clients negotiate TLS with `sslmode=require` (or `verify-ca` / `verify-full` when the client trusts your certificate chain). The handshake follows the standard `SSLRequest` flow, so `psql`, JDBC, asyncpg and other PostgreSQL clients connect without extra settings.

The server watches `pgwire_tls_cert`, `pgwire_tls_key` and `pgwire_tls_client_ca` and reloads the TLS acceptor in place after a 500 ms debounce, so certificate rotation does not need a restart. In-flight handshakes finish with the certificate that was current when the socket was accepted; new connections pick up the rotated one. A bad rotation (truncated file, expired certificate) is logged under the `audit` target as `pgwire.tls_reload outcome=failed`, and the previous acceptor is kept. `LAMINAR_DISABLE_FILE_WATCH=1` (or `true`) turns this watcher off, together with the configuration file watcher.

A subscription over pgwire is read through a cursor inside a transaction; a plain
`psql -c "SUBSCRIBE ..."` is refused. Each `FETCH` returns at most 1,024 rows:

```bash
psql "host=127.0.0.1 port=5433 dbname=laminardb user=any" <<'SQL'
BEGIN;
DECLARE c CURSOR FOR SUBSCRIBE avg_price WHERE symbol = 'AAPL';
FETCH FORWARD 100 FROM c;
CLOSE c;
COMMIT;
SQL
```

## Failure-Domain Placement (rack/zone awareness)

In `mode = "cluster"`, advertise each node's physical topology with `failure_domain` (a flat label, or hierarchical coarsest-first `;`-separated tiers). It is gossiped to peers and exported as blast-radius metrics so you can see how vnode ownership is spread across racks/zones.

```toml
[discovery]
strategy = "gossip"
seeds = ["node-1:7946", "node-2:7946"]
failure_domain = "region=us-east-1;zone=us-east-1a;rack=r17"
placement_isolation_tier = 1     # 0=region, 1=zone, 2=rack — what counts as a "domain"
```

`placement_vnodes_per_domain{domain}` and `placement_blast_radius_ratio` (the largest domain's share of vnodes — the state that goes into recovery if that domain fails at once) are exported; see the "Failure-Domain Placement" row in the cluster Grafana dashboard. Unlabelled nodes fall into one shared `unknown` domain. Placement itself is plain rendezvous hashing: the labels show the blast radius but do not change where vnodes go.

## Cluster rescaling, drain and recovery

Three layers are independent. **Source partitions** (for example Kafka partitions) bound how
input is read. **Vnodes** (`server.key_groups`, fixed per deployment) are the unit of keyed state,
routing, checkpoint framing and ownership; changing their count requires a new deployment.
**Owners** are stable `node_id` processes; the leader assigns vnodes to owners with unweighted
rendezvous hashing, which suits homogeneous workers. `GET /api/v1/cluster/vnodes` returns the
current owner of every vnode, `placement_vnodes_per_domain` summarises it by failure domain, and
each process exports its own count as `placement_owned_vnodes`.

Ownership changes reuse one protocol: the leader takes a checkpoint, publishes the next
assignment, and the new owners range-restore the committed donor frames before intake resumes.

- **Scale out:** start another node with a new stable `node_id`. The leader adds it after the
  rebalance debounce and a handoff checkpoint.
- **Graceful scale in:** send SIGTERM. Within `server.drain_timeout` (default
  `checkpoint.timeout` + 30 s) the node lets a topology change in flight finish, announces
  `Draining`, and waits for the leader to move its vnodes.
  The value must be at least `checkpoint.timeout`. If the allowance runs out, the node stops
  fenced and exits with `graceful drain incomplete`. Its process lease then expires and survivors
  recover its vnodes from the last committed checkpoint, the same as a failed owner. A node that
  sees no other node to take its vnodes for 5 s, as when every node stops at once, exits the same
  way without waiting longer, and the next start recovers them. Lease loss during the drain takes
  precedence.
- **Failed owner:** when a process lease expires, survivors take its vnodes through a coordinated
  recovery round from the last committed checkpoint. At-least-once output may replay. In a cluster
  that never committed a checkpoint, every node starts over without state and sources start from
  their configured initial position again, so one that starts at the latest change, such as MongoDB
  CDC without a snapshot, skips what changed before the new start.

A node restarted with the same `node_id` and a new boot is a new process incarnation; stale
incarnations are fenced. Before you remove a node permanently, confirm that the assignment no
longer names it. More owners do not split a hot key, add source partitions or speed up a slow
sink.

Nodes accept peers that speak their cluster protocol, whatever their LaminarDB version. Between two
releases with the same protocol, upgrade one node at a time and wait for `/ready` before the next;
topology changes keep working meanwhile. One submitted while a node rejoins is refused with
`LDB-6061` until the checkpoint that hands the node its vnodes commits, about 20 s in tests, and can
then be retried. 0.46.0 is the first release that checks the protocol, so the upgrade to it, and to
any release whose changelog says that the protocol changed, needs a full stop: stop every node, then
start them all on the new version. They continue from the last committed checkpoint. A node that
speaks another protocol waits for peers and does not become healthy. A cluster that runs a process
function also needs a full stop for the upgrade from 0.47.0, although the protocol is the same.

After a [topology migration](../../README.md#change-a-running-clusters-topology) commits, the
complete owner map stays frozen until the new topology is Active **and** has committed its own
checkpoint. Until then, only same-slot replacement of a failed process is admitted. Do not scale
in or out while `GET /api/v1/cluster/topology` reports `live_migration`. Afterwards all three ownership changes work normally, and a later
migration freezes whatever owner map is current when it is admitted. Upgrade the cluster before
rescaling a migrated deployment: older binaries reject a changed owner map after a migration
and stay fenced. A joining or restarted node that owns no vnodes yet starts its sources from
the last committed checkpoint, so sources a migration created with a non-replayable start
policy (such as Kafka `latest`) remain startable.

A topology request is admitted between two checkpoints. While the leader admits one, it delays
its next periodic checkpoint (manual checkpoints are not delayed) until the request is admitted
or fails, for at most the 45 s submission deadline.

The topology request journal keeps admitted request identities, including finished ones, so a
retried request returns its original outcome. It holds up to 64 requests and drops the oldest
finished ones in the background from 32 requests on, or earlier on clusters with many nodes. A
request retried after its identity was dropped is judged as a new one, and is refused when its
expected parent version has passed. A view subscription cannot start at a checkpoint older than a
dropped topology change. `GET /api/v1/cluster/topology` reports `journal.retained` and
`journal.capacity`.

### Reading skew

Start from the per-operator gauges on `/metrics`. `laminardb_vnode_state_bytes_max` well above
`laminardb_vnode_state_bytes_mean` means one vnode of that operator holds more state than the
others on that node, and `laminardb_vnode_hottest` names the vnode. Imbalance between nodes is
the spread of each node's total, for example
`max(sum by (instance) (laminardb_managed_state_accounted_bytes{phase="live"})) / avg(sum by (instance) (laminardb_managed_state_accounted_bytes{phase="live"}))`.

`GET /api/v1/cluster/vnodes/load` (console authorisation) then lists every vnode of every keyed
operator:

- `live`: this node's `state_bytes`, `groups` and `applied_rows` for each vnode it holds state
  for, from the last sample (every 32 cycles; `live_sample_age_ms` is its age). `applied_rows`
  counts the input rows applied to the vnode since the operator was built on this node, so the
  difference between two reads is its input rate while the vnode holds state; a vnode without
  state, such as a window vnode between windows, has no `live` entry. A window row counts once
  per window it falls in.
- `committed_frames`: the state frame bytes each participant wrote for the vnode in the newest
  committed checkpoint (`committed`), read from the checkpoint manifests. Any node shows the
  committed spread of the whole cluster.

A vnode with a high input rate and few groups is a hot key: spread it with a salted two-stage
aggregate ([Spreading a hot key](../../docs/SQL_REFERENCE.md#spreading-a-hot-key)). A vnode with
many groups and bytes holds many warm keys; more owners do not split it, and placement does not
move a vnode by load. A global aggregate or keyless window keeps all its state on vnode 0; a
global aggregate counts no `applied_rows`, because other nodes send it partial rows.

## Cluster Control-Plane TLS (mTLS)

In `mode = "cluster"`, the inter-node control plane (barrier sync and row shuffle, both gRPC) is plaintext and unauthenticated by default, so run it on a trusted or isolated network. To require mutual TLS between nodes, set all four `[discovery]` keys together (omit them for plaintext). Each path must exist when the node starts:

```toml
[discovery]
strategy = "gossip"
seeds = ["node-1:7946", "node-2:7946"]
cluster_tls_cert = "/etc/laminar/node.crt"        # this node's cert (PEM)
cluster_tls_key  = "/etc/laminar/node.key"        # its key (PEM, PKCS#8 or RSA)
cluster_tls_client_ca = "/etc/laminar/cluster-ca.pem"  # CA that signed every node cert
cluster_tls_server_name = "laminar-cluster"       # DNS SAN present in every node cert
```

Every node both serves and dials, so the CA verifies **both** directions. Because peers connect by IP, issue all node certificates with one shared DNS SAN and set `cluster_tls_server_name` to it (instead of per-node IP SANs). Enabling mTLS is a **coordinated cutover**: a TLS node cannot talk to a plaintext peer, so roll it out to all nodes at once. Certificate rotation needs a restart; the control plane does not reload certificates.

Cluster mTLS covers barrier and shuffle traffic only. These stay plaintext whatever the `cluster_tls_*` keys say:

- **Discovery** on `gossip_port`: UDP under `strategy = "gossip"`, TCP heartbeats under `strategy = "static"`.
- **Node-to-node HTTP**: a node forwards checkpoint and topology requests to the leader over plain `http://` at the leader's advertised HTTP address, carrying its own `console_token` as the bearer token. Every node therefore needs the same `console_token`, and the HTTP port must be reachable directly between nodes, not only through a TLS-terminating proxy.

Keep the discovery and HTTP networks trusted or isolated.

The barrier and shuffle gRPC servers bind the host part of `[server].bind` on ports the operating system chooses at start, and each node advertises its ports to its peers. Firewall rules between nodes must therefore allow TCP across the operating system's ephemeral port range, as well as `gossip_port` (UDP for gossip, TCP for static discovery) and the HTTP port.

## Hot Reload

Edit the TOML file while the server is running. The file watcher detects changes (500 ms debounce) and compares the new configuration with the running one; `POST /api/v1/reload` does the same on request. A file that fails to load or validate changes nothing: the watcher logs the error and the endpoint answers 400. A second reload while one is running answers 409. Without a committed checkpoint on the local filesystem, a reload applies incremental DDL:

1. Drops the sinks, pipelines, lookups and sources that were removed or changed
2. Creates the sources, lookups, pipelines and sinks that were added or changed

A failed statement leaves the others applied (HTTP 207), and the configuration is not recorded as applied, so the next reload compares against the old one. A changed `sql` field needs a restart. In cluster mode the server submits each of these statements as its own topology migration, so a changed object is dropped and created in two migrations; send one DDL script to `POST /api/v1/sql` when a change must apply as a single migration.

Reload never applies these; a change to any of them is reported as needing a restart: `[server]`, `[checkpoint]`, `[discovery]`, `[supervision]`, `node_id`, `[ai]` and `[models]`. An edited `[[process_function]]` section needs one too. An added or removed one does in cluster mode, and on a single node until a checkpoint has committed. `LAMINAR_DISABLE_FILE_WATCH=1` (or `true`) turns the file watcher off; `POST /api/v1/reload` still works. The Docker image sets it.

Once a checkpoint on the local filesystem has committed, a reload is one topology migration to the whole new configuration, `sql` included. Objects the file no longer defines are dropped with their state, new ones are created, and the rest keep their committed state. A running pipeline holds periodic checkpoints, takes one, stops and starts again from it, as for DDL sent to `POST /api/v1/sql` ([REST API](#rest-api)), so saving the file can deliver rows to at-least-once sinks a second time. The response is 200 with the `topology_migration` receipt, and `applied` lists the created and dropped objects. The reload applies completely or not at all: a refusal is 409 and changes nothing, and the configuration is not committed, so the next reload compares against the old one. A recorded migration whose pipeline does not start is 500 with the receipt; the configuration is committed and the next start runs the migration. A storage failure that fences the server is also 500 and commits nothing: restart it, and the start settles whether the migration was recorded. A reload adds and drops `[[lookup]]` tables: a kept replicated one keeps the rows it loaded, an added one loads its snapshot when the pipeline starts again, and an on-demand one queries its connector on each cache miss. A reload starts the worker of an added `[[process_function]]`, which begins empty at the checkpoint, and drops the state of a removed one before it stops the worker. A reload is refused when it changes an object (remove it, reload, then add it back changed, which starts it empty), when its only change is a `static` `[[lookup]]` (a checkpointed server never fills one), and when it would undo a change made over `POST /api/v1/sql` since the configuration was last applied (define such objects in the file as they run, or drop them over SQL first). It is also refused while a migration over SQL has not committed its first checkpoint; reload again once it has. A migrated definition keeps secrets as environment references: write `$${VAR}` in the file, since the server substitutes `${VAR}` when it loads the file and a literal secret is refused. A reload that changes only sections needing a restart applies nothing.

With checkpoints on the local filesystem, the server keeps its definitions in the checkpoint
directory (`catalog/local-topology-v1/`). Until a checkpoint commits they change freely: an
edited `sql` applies at the next start, and objects created with `POST /api/v1/sql` after
`POST /api/v1/pipeline/stop` are recorded when the pipeline starts again, but a restart before the
first commit starts from the configuration alone.

A committed checkpoint binds the sources, streams, views, sinks and tables it was taken with. From
then on every start restores them, including objects created over HTTP before the commit, and the
configuration must restate either those definitions or the ones the server was first started with,
in any order and layout; after a reload, the reloaded configuration takes the place of the first
one. A definition that differs fails with `LDB-6043` before anything is created, and a
configuration that leaves one out fails the start with `LDB-6041`, unless `[server]
config_topology = "migrate"`: the start then migrates to the configuration as a reload would and
runs it (not under exactly-once delivery, whose stopped sinks keep their last epoch open: start,
then reload). Process functions keep their state in a migration too. Until a checkpoint commits, a
start runs every `[[process_function]]`. From then on it runs those that the definitions hold: a new
section needs a reload or `config_topology = "migrate"`. A start without the section of one that
runs fails, but with `config_topology = "migrate"` it drops the function with its state. DDL after a stop is refused with `LDB-6043`. To change the definitions on a
single node, reload the configuration, or send them to `POST /api/v1/sql` while the pipeline runs, as one
script of `CREATE` and `DROP` statements, which migrates the topology and keeps the committed
state of unchanged objects ([REST API](#rest-api)), or start over from an
empty checkpoint directory, which discards the committed state and starts every source from its
configured start position. Older releases ignore the directory; if one changes the
definitions and commits a checkpoint, delete `catalog/local-topology-v1` before starting a newer
release on it again, with the definitions that checkpoint was taken with; any others fail with
`LDB-6041`. Checkpoints on a shared object store keep no local catalogue, and cluster mode
migrates topologies in place.

## Memory limits and production tuning

These defaults apply **per DB/node** unless the scope says per table, view, or graph port.
They are independent admission budgets, not a process memory limit. Set byte values as integer
bytes in `laminardb.toml`; the example under [Configuration](#configuration) shows the syntax.

| Setting | Default | Scope |
|---|---:|---|
| `server.datafusion_memory_limit_bytes` | 256 MiB | Shared participating DataFusion reservations; DB-owned contexts do not spill to disk. |
| `server.source_queue_max_bytes` | 64 MiB | Shared connector-to-coordinator Arrow queue, including parked input; each source's waiting batch must also fit. Must be positive and at most 4,294,967,295 bytes (4 GiB less one byte) on 64-bit platforms. |
| `server.pipeline_max_managed_state_bytes` | 256 MiB | Charged bytes of operator state (keyed aggregates, windows, joins, process functions, temporal filters, analytic window frames) per pipeline; must be positive. Lower bound, not RSS. |
| `server.pipeline_max_input_buf_batches` | 256 | Each graph input port; `0` disables the count limit. |
| `server.pipeline_max_input_buf_bytes` | unset | Each graph input port; a configured value must be positive. |
| `server.reference_table_max_rows` / `server.reference_table_max_bytes` | 1,000,000 / 256 MiB | Each local reference table; both values must be positive. |
| `server.materialized_view_max_rows` / `server.materialized_view_max_bytes` | 1,000,000 / 256 MiB | Each local materialised view; both values must be positive. |
| `server.materialized_view_read_cache_bytes` | 256 MiB | Decoded committed view state, cached by digest for committed reads and view subscriptions; `0` disables the cache. |
| `checkpoint.max_node_data_bytes` | 512 MiB | Maximum participant checkpoint data object and in-flight captured-state admission, separate from live-state limits. |

`server.pipeline_max_managed_state_bytes` is the same budget embedded users set through
`LaminarConfig` or the builder. Exceeding it fails with a typed managed-state budget error at
startup, restore or during a cycle; its accounting is a lower bound and is not RSS. A cycle that
fails it, or that would give an aggregate or window more than 1,000,000 groups, halts the
pipeline with LDB-4008 instead of recovering, since replay would rebuild the same state. In a cluster,
each node charges only the vnodes it owns, so rescaling changes per-node state but a single hot
key still lands on one owner. State that fits the budget while the pipeline runs also fits when it
restarts or changes owner; the checkpoint bytes being decoded are not charged, so leave process
memory for them. In a cluster a node reads at most `checkpoint.max_node_data_bytes` of them in one
recovery or handoff. Shuffle queues have fixed per-peer and per-node byte budgets that are not
configurable. Reference tables are local only; cluster plans requiring
them remain rejected.

For a production deployment, start with a representative peak workload and a durable checkpoint
location. Record **peak process/container RSS**, source lag, cycle backpressure, graph input bytes,
managed-state charge, checkpoint size and checkpoint duration during normal load, bursts, and
recovery. The `/metrics` endpoint exposes `laminardb_cycles_backpressured_total`,
`laminardb_input_buf_bytes`, `laminardb_managed_state_accounted_bytes`,
`laminardb_checkpoint_size_bytes`, and checkpoint duration/failure metrics. The managed-state
metric is a lower-bound charge, so use OS/container RSS for memory sizing. Where input waits
is exported too: `laminardb_source_queue_wait_seconds_total`,
`laminardb_intake_paused_seconds_total`, `laminardb_sink_epoch_gate_wait_seconds`,
`laminardb_managed_state_budget_ratio`, the per-operator `laminardb_vnode_*` skew gauges, and in
a cluster the per-peer `laminardb_shuffle_send_wait_seconds_total` and
`laminardb_shuffle_budget_used_bytes`.
The [flow-control table](../laminar-db/README.md#flow-control-and-backpressure) lists every
bounded buffer, what happens when it is full, and its metrics.

Waits have no deadline by default, since under load a slow peer or sink is expected to hold its
producer. Two opt-in settings fail a wait that stops making progress as a recoverable fault, which
recovers from the last checkpoint:

- `server.shuffle_send_stall_timeout` (cluster only) fails a shuffle send when one wait, for its
  peer's or the node's byte budget or for a slot in the peer's stream queue, lasts that long;
- `checkpoint.sink_epoch_gate_stall_timeout` fails a cycle's write into an exactly-once sink when
  the sink's epoch stays in one state that long.

Each must exceed `checkpoint.interval` plus `checkpoint.timeout`, since a healthy epoch can stay
closed for one interval and one attempt; startup refuses a shorter value.

Set the container memory limit above the measured peak with room for connector decoding, Arrow
buffers, operator scratch, query results, simultaneous old/new state during restore, checkpoint
capture/encoding, and allocator overhead. The Helm chart leaves `resources` unset; supply
workload-specific requests and limits. Reducing one budget does not reduce all other owners.
If a queue or port saturates, inspect source batch size and downstream capacity before raising
its cap. An oversized graph result after execution faults the pipeline; an oversized checkpoint
or restored state can fail recovery. Set `checkpoint.max_node_data_bytes` high enough for the
largest expected participant artefact and, in a cluster, for everything one node reads in one
recovery or handoff, then validate with fault/restart testing. Choose
`checkpoint.interval` for acceptable replay work and storage traffic, and keep
`checkpoint.timeout` above observed checkpoint duration (defaults: 10s and 120s).

When the database first starts, it adds up its per-node budgets and compares the total with the
process's cgroup memory limit. That limit is `memory.max`, or `memory.limit_in_bytes` under
cgroup v1, and the lowest value from the process's cgroup up to the mount is used. If the
budgets add up to more than the limit, it logs a warning naming each budget. The process can
then be killed for memory before any budget fails closed. The check runs in every mode, never
stops startup, and derives no default from the limit. The per-node budgets are:

- managed state, `server.datafusion_memory_limit_bytes`, the source queue and the view read
  cache;
- `checkpoint.max_node_data_bytes`;
- on a single node, local subscription logs (256 MiB);
- on a cluster node, subscription output (256 MiB) and shuffle (128 MiB in each direction).

With the defaults that is 1,600 MiB on a single node and 1,856 MiB on a cluster node. Per-view,
per-table and per-source limits come on top.
`/metrics` exports each per-node budget as `laminardb_memory_budget_bytes{area}`. When the
process has a cgroup limit, it also exports `laminardb_cgroup_memory_max_bytes`, read once at
startup.

`server.datafusion_memory_limit_bytes` bounds participating fallible DataFusion reservations in both
server modes and requires a restart to change. DB-owned contexts share the limit and disable
disk spilling. It does not cap process RSS, queues, managed state or connector I/O allocations;
see the [memory scope](../laminar-db/README.md#datafusion-memory-limit).

`server.source_queue_max_bytes` bounds queued connector Arrow storage in both server modes
and requires a restart to change. It also caps each individual source batch; oversized input
faults before its cursor is settled. See the [queue ownership scope](../laminar-db/README.md#connector-source-queue-limit)
for producer scratch, parked messages and downstream retention.

`server.pipeline_max_input_buf_batches` and `server.pipeline_max_input_buf_bytes` configure
prospective graph-port limits in both server modes. The count default is 256; the byte cap is
unset by default and must be greater than zero when supplied. Fan-out charges each port
independently. A full port makes its producer wait; see the
[graph input contract](../laminar-db/README.md#graph-input-limits). These startup settings are
not hot-reloaded and do not bound total process RSS.

`server.reference_table_max_rows` and `server.reference_table_max_bytes` bound each local
reference table's final state. Both must be greater than zero and require a restart to change.
Over-limit updates, multi-table refreshes and checkpoint restores fail before live installation.
Cluster reference-table admission remains restricted. See the
[table accounting and staging scope](../laminar-db/README.md#reference-table-memory-limits)
for shared Arrow buffers, external ownership, checkpoint captures and memory headroom.

`server.materialized_view_max_rows` and `server.materialized_view_max_bytes` apply to every
local MV storage mode, and on a cluster node to its part of each view. Both must be non-zero.
Aggregate, upsert and multiset growth fails before any affected MV changes or publishes cycle
output. Append views count the rows waiting for the next checkpoint and fail instead of dropping
rows. Restore fails instead of truncating committed state. See the
[MV accounting and publication scope](../laminar-db/README.md#materialized-view-memory-limits).

## Tuning the Allocator (`MALLOC_CONF`)

The server ships with [`jemalloc`](https://jemalloc.net/) on Linux and macOS (through `tikv-jemallocator`) and `mimalloc` on Windows MSVC. They replace the system allocator and reduce fragmentation under bursty sink workloads (Delta Lake, Iceberg, Parquet writers). Both are enabled by default.

For long-running deployments, jemalloc's behaviour can be tuned at process start with the `MALLOC_CONF` environment variable on Linux. On macOS the bundled jemalloc uses prefixed symbols and reads `_RJEM_MALLOC_CONF` instead; `MALLOC_CONF` has no effect there. The recommended Linux baseline is:

```bash
MALLOC_CONF=background_thread:true,metadata_thp:auto
```

- `background_thread:true` starts an auxiliary thread that returns freed pages to the operating system asynchronously. Without it, decay runs only on allocation and free events, so a server that settles into a steady rhythm can hold pages indefinitely while RSS drifts upward. It has the most effect of any setting on a long-running streaming process.
- `metadata_thp:auto` backs jemalloc's internal metadata with transparent huge pages where available, reducing TLB pressure.

Linux builds already enable `background_thread` by default. jemalloc has no background threads on macOS, where the option makes its initialisation fail and the server abort at startup, so macOS builds leave it off; do not set `background_thread` in `_RJEM_MALLOC_CONF`.

### When the aim is to minimise RSS

Streaming sinks (Delta, Iceberg, Parquet) allocate in bursts per commit and free everything shortly after. The default decay intervals (`dirty_decay_ms=10000`, `muzzy_decay_ms=0`) favour *reusing* those freed pages over returning them to the kernel. If RSS growth is the main operational concern and you are willing to trade more system calls for lower peak memory, shorten the decays:

```bash
MALLOC_CONF=background_thread:true,metadata_thp:auto,dirty_decay_ms:3000,muzzy_decay_ms:0
```

### Settings to avoid

- **Leave `narenas` unset unless measurements justify changing it.** LaminarDB runs one coordinator on the dedicated single-threaded `laminar-compute` runtime; connector I/O, checkpoint persistence and sink publication use the main work-stealing runtime. Too few allocator arenas can increase contention among those threads. Profile the actual workload before tuning the arena count.
- **Do not set `tcache:false`.** Every sink that churns Arrow and Parquet buffers relies on the per-thread small-allocation cache.

### How to set it

- **systemd**: `Environment=MALLOC_CONF=background_thread:true,metadata_thp:auto` in the unit file.
- **Docker**: `-e MALLOC_CONF=background_thread:true,metadata_thp:auto` on `docker run`, or the `environment:` block in Compose.
- **Kubernetes / Helm**: add it to `env:` on the container, or set it through the Helm chart's `env` values.
- **Shell**: `MALLOC_CONF=... laminardb --config laminardb.toml`.

jemalloc reads the setting at process start, so changing it needs a restart. It has no effect on the Windows MSVC build; mimalloc has its own environment variables (see the [mimalloc options](https://microsoft.github.io/mimalloc/environment.html)).

### Verifying it took effect

The server has no signal handler for dumping allocator statistics. Add `stats_print:true` at startup instead:

```bash
MALLOC_CONF=background_thread:true,metadata_thp:auto,stats_print:true laminardb --config laminardb.toml
```

The stats are written to stderr on process exit and confirm the active configuration.

## Iceberg cluster certification soak

The ignored `iceberg_cluster_soak` test runs three LaminarDB processes and proves that a leader
failure after Iceberg publication does not create a second snapshot or duplicate rows. Its default
profile uses the repository's Kafka, Iceberg REST, and MinIO containers.

Set `ICEBERG_CLUSTER_PROFILE=aws` to run the same fault sequence against an external HTTPS REST
catalogue and real S3. The external profile requires:

- `ICEBERG_CLUSTER_CATALOG_URI`
- `ICEBERG_CLUSTER_S3_BUCKET`
- `ICEBERG_CLUSTER_S3_REGION`
- `ICEBERG_CLUSTER_VISIBILITY_SLO_MS`

`ICEBERG_CLUSTER_S3_PREFIX`, `ICEBERG_CLUSTER_KAFKA_BROKERS`, and
`ICEBERG_CLUSTER_RECOVERY_TIMEOUT_MS` are optional. For bearer authentication, also set
`ICEBERG_CLUSTER_CATALOG_AUTH_TYPE=bearer` and
`ICEBERG_CLUSTER_CATALOG_BEARER_TOKEN`. AWS credentials come from the standard provider
environment, including temporary, web-identity, and container credentials; do not put them in the
test configuration. The catalogue must be allowed to create a namespace and table beneath
`s3://$ICEBERG_CLUSTER_S3_BUCKET/$ICEBERG_CLUSTER_S3_PREFIX/wh`; the prefix defaults to
`laminardb-iceberg-certification`. Its configured base URI must directly expose the standard
`/v1` routes; this independent test oracle does not apply a server-advertised prefix override.

```bash
cargo test --profile soak -p laminar-server --no-default-features \
  --features "cluster,aws,kafka,iceberg" \
  --test iceberg_cluster_soak \
  leader_restart_reconciles_one_iceberg_snapshot_per_checkpoint \
  -- --ignored --exact --test-threads=1 --nocapture
```

The AWS profile fails closed when the catalogue is not HTTPS, the resource scope is malformed, the
visibility bound is absent, either configured bound exceeds ten minutes, or an AWS endpoint
override would redirect the run away from real S3. It prints operation visibility in milliseconds
and retains its uniquely named namespace and objects for failure investigation and operator-managed
cleanup.

## Deployment

See [deploy/README.md](../../deploy/README.md) for binary downloads, Docker, and Helm chart instructions.

## Related Crates

- [`laminar-db`](../laminar-db) -- Database facade
- [`laminar-connectors`](../laminar-connectors) -- External system connectors
- [`laminar-core`](../laminar-core) -- Streaming engine and checkpoint storage
