## Install {#install}

LaminarDB ships as a Docker image, as prebuilt binaries for six targets, as a Helm chart, and as
the `laminar-db` crate for embedding. Every route runs the same engine.

### Docker {#install-docker}

```bash title="Run the latest release"
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
docker run -d --name laminardb -p 127.0.0.1:8080:8080 \
  -e LAMINAR_CONSOLE_TOKEN \
  -v laminardb-data:/var/lib/laminardb \
  laminardb/laminardb-server:latest
curl -s http://localhost:8080/health
```

The image is published for `linux/amd64` and `linux/arm64` on
[Docker Hub](https://hub.docker.com/r/laminardb/laminardb-server), with an SPDX software bill of
materials and build provenance attached. `latest` is the newest release, `X.Y.Z` and `X.Y` pin a release, `main` is built from the `main`
branch and `sha-<commit>` pins one commit.

The image runs `laminardb --config /etc/laminardb/laminardb.toml` as an unprivileged user under
`tini`. Its built-in configuration binds `0.0.0.0:8080`, reads `console_token` from
`LAMINAR_CONSOLE_TOKEN` (the server exits at startup without it) and checkpoints to
`file:///var/lib/laminardb/checkpoints` every 30 seconds, with no pipeline. Mount your own file
at `/etc/laminardb/laminardb.toml`, and mount persistent storage at `/var/lib/laminardb` so that
checkpoints survive the container. The image sets `LAMINAR_DISABLE_FILE_WATCH=1`, so call
`POST /api/v1/reload` after you edit a mounted file. It contains every connector in the default
build. RabbitMQ, IBM MQ, FIX, FpML, Kafka zstd compression, Iceberg on GCS or Azure and the Glue,
Hive, S3 Tables and SQL Iceberg catalogues are not in it (see [build features](#build-features)).

### Binaries {#install-binaries}

Each [release](https://github.com/laminardb/laminardb/releases/latest) has an archive per target
and a `SHA256SUMS` file. Archive names carry the release tag, so look the tag up first:

```bash title="Download, verify and run the latest release"
TAG=$(curl -fsSL https://api.github.com/repos/laminardb/laminardb/releases/latest \
  | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
TARGET=x86_64-unknown-linux-gnu
ASSET="laminardb-server-$TARGET-$TAG.tar.gz"
curl -fLO "https://github.com/laminardb/laminardb/releases/download/$TAG/$ASSET"
curl -fLO "https://github.com/laminardb/laminardb/releases/download/$TAG/SHA256SUMS"
# Extract and run only when the checksum matches (on macOS use shasum -a 256 -c -)
grep " $ASSET\$" SHA256SUMS | sha256sum -c - \
  && mkdir -p laminardb && tar -xzf "$ASSET" -C laminardb \
  && ./laminardb/laminardb --version
```

The archive holds the `laminardb` binary, the licence files and an example configuration, with no
top-level folder, so extract it into a folder of its own.

| Target | Archive | Runs on | Optional connectors included |
|---|---|---|---|
| `x86_64-unknown-linux-gnu` | `.tar.gz` | glibc 2.43 or newer, for example Ubuntu 26.04 or Fedora 44 | RabbitMQ, IBM MQ, FIX, FpML, Kafka zstd compression, Iceberg on GCS and Azure, the Glue, Hive, S3 Tables and SQL Iceberg catalogues |
| `aarch64-unknown-linux-gnu` | `.tar.gz` | glibc 2.39 or newer, for example Ubuntu 24.04 | FIX, FpML |
| `x86_64-unknown-linux-musl` | `.tar.gz` | any x86_64 Linux (static, vendored OpenSSL) | none |
| `x86_64-apple-darwin` | `.tar.gz` | macOS on Intel | FIX, FpML |
| `aarch64-apple-darwin` | `.tar.gz` | macOS on Apple silicon | FIX, FpML |
| `x86_64-pc-windows-msvc` | `.zip` | Windows x86_64 | FIX, FpML |

The glibc floor is set by the build machine and can rise between releases; `ldd --version` shows
the host's version. On an older distribution, use the musl archive, the Docker image or a build
from source.

### Kubernetes {#install-helm}

```bash title="Install the Helm chart"
kubectl create secret generic laminardb-console \
  --from-literal=token="$(openssl rand -hex 32)"
helm repo add laminardb https://laminardb.io/charts
helm repo update
helm install laminardb laminardb/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console
```

The chart runs a single node or a cluster, and deploys the image of the release it was packaged
with. Its defaults differ from the server's: `laminardb.delivery` is `best_effort` and checkpoints
go to an `emptyDir` every 30 seconds, so nothing survives a pod replacement. For a durable single
node, set `persistence.checkpoints.enabled=true` and `laminardb.delivery=at_least_once`. For a
cluster, set `laminardb.mode=cluster`, an `s3://`, `gs://` or `az://` checkpoint URL with
credentials through `extraEnv`, and `terminationGracePeriodSeconds` at least 60 seconds above
`drainTimeoutSeconds`. The chart refuses best-effort delivery and a shorter grace period in
cluster mode, and the server refuses `file://` checkpoints in a cluster. The
[chart README](https://github.com/laminardb/laminardb/blob/main/deploy/helm/laminardb/README.md)
lists every value.

### Embedded in Rust {#install-crate}

```bash
cargo add laminar-db laminar-derive
cargo add tokio --features full
```

The crate's default features include Kafka, PostgreSQL, MongoDB, Delta Lake, Iceberg, files,
NATS, WebSocket and OpenTelemetry. Build with `--no-default-features` and add only the connectors
you use for a smaller, faster build. The [Rust API](https://docs.rs/laminar-db) documents the
builder; [embedded settings](#embedded) lists the knobs.

### From source {#install-source}

```bash
git clone https://github.com/laminardb/laminardb.git && cd laminardb
cargo build --release -p laminar-server --bin laminardb
./target/release/laminardb --config laminardb.toml
```

A clone has no `laminardb.toml` at its root: save the generator file under
[configuration file](#config-file) there and export `LAMINAR_CONSOLE_TOKEN` first.

You need Rust 1.95 or newer, CMake, a C and C++ compiler, Perl and `make` (librdkafka and OpenSSL
are built from source). Protocol buffer compilation uses a bundled `protoc`. Add
`--features rabbitmq,ibmmq,fix,fpml` for the optional connectors; see
[build features](#build-features) for their own requirements.

## Connect {#connect}

A running server offers four ways in. They share one console token.

| Interface | Address | Authentication | Use it for |
|---|---|---|---|
| HTTP API | `[server] bind`, default `127.0.0.1:8080` | `Authorization: Bearer <console_token>` | SQL, catalogue, checkpoints, reloads, cluster operations |
| WebSocket | `ws://<bind>/ws/{name}` | the bearer header, or `?token=` on this route only | Live subscriptions to streams and views |
| PostgreSQL wire protocol | `[server] pgwire_bind`, off by default | trust on loopback, or MD5 users; TLS and mTLS | `psql`, drivers, BI tools, cursored subscriptions |
| Health and metrics | `/health`, `/ready`, `/metrics` on the HTTP port | none | Probes and Prometheus |

The HTTP listener speaks plain HTTP. Terminate TLS at a reverse proxy or ingress, and in a cluster
keep the nodes able to reach each other's HTTP port directly, because followers forward
checkpoint and topology requests to the leader over it.

### HTTP SQL {#http-sql}

```bash
curl -s http://localhost:8080/api/v1/sql \
  -H "Authorization: Bearer $LAMINAR_CONSOLE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM tick_totals", "read_level": "committed"}'
```

A body holding one query is a read; anything else (DDL, `SHOW`, `EXPLAIN`, a `;`-separated
script) is executed and returns the last statement's result.

| Field | Values | Meaning |
|---|---|---|
| `sql` | text | The statement or script. |
| `read_level` | `latest`, `committed`, `recent` | `latest` reads every view after the latest cycle and is the default on one node. `committed` reads one committed checkpoint and is the default, and the only choice, on a cluster node. `recent` waits for a checkpoint holding every record the views' Kafka sources had upstream when the read arrived (read-your-writes). |
| `min_epoch` | integer | With `committed` or `recent`, read a checkpoint at or after this epoch. Refused with `latest`. |

Results are capped at 1,000 rows and a 5-second collection budget; `truncated: true` marks a cut
result. Committed reads also return `epoch`, `checkpoint_id` and `taken_at_ms`, and wait up to
30 seconds for their checkpoint. 64-bit integers and decimals are returned as JSON strings, and
`NaN` and infinities as `"NaN"`, `"Infinity"` and `"-Infinity"`.

### WebSocket subscriptions {#websocket-api}

Connect to `/ws/{name}` for a materialised view or a named stream; a bare source cannot be
subscribed to. A view first sends its rows, then its changes, and a changelog view carries an
`__weight` column. Add `?as_of_epoch=<n>` to replay from a retained checkpoint, otherwise the
subscription starts at the tail.

| Frame `type` | Carries |
|---|---|
| `data` | `data` (rows), `sequence`, `log_sequence`, `row_offset`, `row_count`; in a cluster also `committed_epoch` |
| `progress` | `epoch`, `checkpoint_id`, `log_sequence`, `through_log_sequence` |
| `gap` | `code: "subscription_lagged"` and `skipped_messages`; the server then disconnects |
| `error` | `code` and `message`; the server then disconnects |

The server pings every 15 seconds and closes after two missed pongs. A data frame is at most
1 MiB; a single row larger than that ends the session with `row_too_large`. Each server accepts
10,000 WebSocket connections. Clients send only control frames.

### PostgreSQL wire protocol {#pgwire}

Set `pgwire_bind` to accept `psql` and PostgreSQL drivers. The listener reads; it does not
run DDL or DML, which go through `POST /api/v1/sql`.

```toml title="Remote pgwire with TLS and MD5 users"
[server]
pgwire_bind = "0.0.0.0:5433"
pgwire_allow_remote = true
pgwire_tls_cert = "/etc/laminardb/tls/server.crt"
pgwire_tls_key = "/etc/laminardb/tls/server.key"

[server.pgwire_users]
analyst = "${ANALYST_PASSWORD}"
```

```bash
psql "host=db.example.com port=5433 user=analyst sslmode=require" \
  -c "SET laminar.read_level = 'committed'" -c "SELECT * FROM tick_totals"
```

- With no users, authentication is trust and the listener must stay on loopback. A non-loopback
  bind needs users, `pgwire_allow_remote = true`, and a certificate and key. Passwords are at
  least 12 characters, or a `md5` hash of password and user name. SCRAM is not supported.
- `SET laminar.read_level` (`latest`, `committed`, `recent`, `default`) and `SET laminar.min_epoch`
  apply per connection. Committed reads on one connection never go backwards.
- Subscribe through a cursor inside a transaction: `BEGIN; DECLARE c CURSOR FOR SUBSCRIBE
  prices; FETCH 100 FROM c;`. Each `FETCH` returns up to 1,024 rows and waits at most one
  second. Drivers can use extended-protocol portals with a fetch size instead. A bare `SUBSCRIBE`
  sent as a simple query, as `psql -c` does, is refused.
- Certificate, key and CA files are watched and reloaded without a restart, unless
  `LAMINAR_DISABLE_FILE_WATCH` is set, as it is in the Docker image and the Helm chart; there,
  restart the server to rotate certificates.

### LaminarDB Console {#console}

<span id="console-ui-api"></span>

The [Console](https://github.com/laminardb/laminardb-console-ui) is a browser app for a server you
run: browse the catalogue, run SQL, and follow checkpoints, metrics and lineage. The
[hosted build](https://laminardb.github.io/laminardb-console-ui/) connects from your browser
straight to your server's HTTP API with your console token. If you restrict origins with
`console_cors_allowed_origins`, include the Console's origin.

## Configuration file {#config-file}

The server reads one TOML file, named by `--config` (default `laminardb.toml` in the working
directory). Define pipelines in the top-level `sql` string, in structured `[[source]]`,
`[[pipeline]]`, `[[sink]]` and `[[lookup]]` tables, or both; structured tables run first, then
`sql`.

```toml title="laminardb.toml"
sql = '''
CREATE SOURCE ticks FROM GENERATOR ('rows.per.second' = '10');
CREATE MATERIALIZED VIEW tick_totals AS
    SELECT COUNT(*) AS rows_seen, MAX(seq) AS last_seq FROM ticks;
'''

[server]
mode = "single"
bind = "0.0.0.0:8080"
console_token = "${LAMINAR_CONSOLE_TOKEN}"
delivery = "at_least_once"

[checkpoint]
url = "file:///var/lib/laminardb/checkpoints"
interval = "10s"
```

- **Environment substitution.** `${NAME}` and `${NAME:-default}` are replaced from the
  environment before the file is parsed, and a missing variable without a default stops the
  load. Substitution runs over the raw text, comments included, so a commented-out
  `${PASSWORD}` must still be set. Values are inserted as they are, without TOML escaping. Write
  `$${NAME}` to pass `${NAME}` through to the engine, which resolves it when the `CREATE`
  statement runs; do that for connector secrets, which a checkpointed single node refuses to store
  in a migrated definition.
- **Unknown keys.** The top level, `[server]`, `[checkpoint]`, `[discovery]`, `[[source]]`,
  `[[sink]]` and `[[process_function]]` refuse unknown keys. `[supervision]`, `[[lookup]]`,
  `[[pipeline]]`, `[ai]` and `[models]` ignore them, so check spelling there.
- **Order.** Put top-level keys (`sql`, `node_id`) before the first `[table]` header, or TOML
  assigns them to that table.
- **Durations** are strings such as `"500ms"`, `"10s"` or `"1m 30s"`. **Sizes** are integers in
  bytes.
- **Validation** reports every independent error at once, before any connector I/O.

### [server] {#server-config}

| Key | Default | Modes | Description |
|---|---|---|---|
| `mode` | `"single"` | both | `"single"` or `"cluster"`. |
| `bind` | `"127.0.0.1:8080"` | both | HTTP listener, an `IP:port` (host names are refused). A non-loopback address requires `console_token`. In a cluster, its host part is also where discovery, control and shuffle listen. |
| `console_token` | none | both | Bearer token for `/api/v1/*` and `/ws/`. At least 8 characters; required for a non-loopback `bind`. Every cluster node must use the same token. |
| `delivery` | `"at_least_once"` | both | `"best_effort"`, `"at_least_once"` or `"exactly_once"`. A cluster refuses `best_effort`. See [delivery](#delivery). |
| `key_groups` | `256` | both | Number of vnodes, 1 to 65535: the unit of keyed state, routing and ownership. Fix it before the first checkpoint. |
| `datafusion_memory_limit_bytes` | `268435456` (256 MiB) | both | Shared limit for DataFusion query reservations. No spilling to disk. Does not cap process memory. |
| `source_queue_max_bytes` | `67108864` (64 MiB) | both | Shared connector-to-engine Arrow queue, including parked input. Also the largest single source batch. |
| `pipeline_max_managed_state_bytes` | `268435456` (256 MiB) | both | Pipeline-wide budget for operator state: keyed aggregates, windows, joins. A lower bound on memory, not RSS. |
| `pipeline_max_input_buf_batches` | `256` | both | Batches each graph input port holds; `0` removes the count limit. |
| `pipeline_max_input_buf_bytes` | none | both | Arrow bytes each graph input port holds. Must be positive when set. |
| `materialized_view_max_rows` | `1000000` | both | Live rows per materialised view (per node's part of a view in a cluster). |
| `materialized_view_max_bytes` | `268435456` (256 MiB) | both | Retained memory per materialised view. |
| `materialized_view_read_cache_bytes` | `268435456` (256 MiB) | both | Decoded committed view state cached for reads and subscriptions; `0` turns the cache off. |
| `reference_table_max_rows` | `1000000` | both | Live rows per lookup or reference table loaded whole. |
| `reference_table_max_bytes` | `268435456` (256 MiB) | both | Retained memory per lookup or reference table loaded whole. |
| `temporal_join_idle_history_retention` | none | both | Right-side history kept while a temporal join's input is idle. Required when a pipeline has a temporal join. |
| `source_idle_timeout` | none | both | Marks a watermarked source or channel idle after this long without input, so it stops holding the watermark back. |
| `event_time_max_future_skew` | `"5m"` | both | Event times further ahead of the wall clock than this do not advance watermarks. `"0s"` turns the guard off. |
| `drain_timeout` | `checkpoint.timeout` + 30 s | cluster | How long a node given SIGTERM waits for the leader to checkpoint and move its vnodes. At least `checkpoint.timeout`. |
| `shuffle_send_stall_timeout` | none | cluster | Fails a shuffle send stuck this long as a recoverable fault. Must exceed `checkpoint.interval` + `checkpoint.timeout`. |
| `pgwire_bind` | none | both | PostgreSQL wire listener, `IP:port`. See [pgwire](#pgwire). |
| `pgwire_users` | empty | both | Table of `user = "password"`. Empty means trust authentication on loopback only. |
| `pgwire_allow_remote` | `false` | both | Must be `true` for a non-loopback `pgwire_bind`. |
| `pgwire_tls_cert`, `pgwire_tls_key` | none | both | PEM certificate and key (PKCS#8 or RSA), set together. Required for a non-loopback listener. |
| `pgwire_tls_client_ca` | none | both | PEM CA bundle. Every client must present a certificate chained to it (mTLS). |
| `pgwire_tls_min_version` | `"1.2"` | both | `"1.2"` or `"1.3"`. |
| `pgwire_max_connections` | `256` | both | Concurrent sessions; later connections are refused. |
| `pgwire_max_auth_failures_per_min` | `10` | both | Authentication failures per client IP in a rolling minute before new connections from it are dropped; `0` turns this off. |
| `console_cors_allowed_origins` | none (any origin) | both | Allowed browser origins for the HTTP API. Set it in production. |
| `diagnostic_read_token` | none | cluster | Separate read-only token for two diagnostic routes. Needs a loopback `bind`, and both tokens as 43-character base64url encodings of 32 bytes. |
| `config_topology` | `"refuse"` | single | What a checkpointed node does when the file defines a different topology from its last checkpoint: `"refuse"` to start, or `"migrate"` to it and keep the state of unchanged objects. |

### [checkpoint] {#checkpoint-config}

| Key | Default | Description |
|---|---|---|
| `url` | `file://` in the OS temporary directory | Checkpoint store: `file:///absolute/path`, `s3://`, `s3a://`, `gs://`, `gcs://`, `az://`, `abfs://`, `abfss://`, `wasb://` or `wasbs://`. Set it explicitly: the default does not survive a reboot. |
| `interval` | `"10s"` | Time between periodic checkpoints. At least 100 ms in a cluster. |
| `timeout` | `"120s"` | Deadline for one checkpoint attempt; in a cluster also the bound for each recovery phase. |
| `recent_read_interval` | none | While a `recent` read waits, start the next checkpoint this long after the previous one instead of after `interval`. Shorter than `interval`. |
| `sink_epoch_gate_stall_timeout` | none | Fails a write into an exactly-once sink, as a recoverable fault, when the sink's epoch stays in one state this long. Must exceed `interval` + `timeout`. |
| `max_node_data_bytes` | `536870912` (512 MiB) | State a node holds in checkpoints awaiting upload, and the most it reads in one recovery or handoff. |
| `[checkpoint.storage]` | empty | Object-store options as strings, for example `aws_region = "eu-west-2"` or `allow_http = "true"`. Override the provider's environment variables. See [object storage](#object-storage). |

Which store each mode accepts:

| Mode | `best_effort` | `at_least_once` | `exactly_once` |
|---|---|---|---|
| Single node | any | `file://` only | `file://` only, under an exclusive lock |
| Cluster | refused | object store only | object store only |

In a cluster the same URL also holds the control plane (leases, assignment, catalogue and
topology journal), and startup checks that the store supports conditional writes.

### Cluster settings {#cluster-config}

A cluster node needs `mode = "cluster"`, a top-level `node_id`, a `[discovery]` section and an
object-store checkpoint URL shared by every node.

```toml title="One node of a three-node cluster"
node_id = "node-1"

[server]
mode = "cluster"
bind = "10.0.0.1:8080"
console_token = "${LAMINAR_CONSOLE_TOKEN}"
delivery = "at_least_once"

[discovery]
strategy = "gossip"
seeds = ["10.0.0.1:7946", "10.0.0.2:7946", "10.0.0.3:7946"]

[checkpoint]
url = "s3://my-bucket/laminardb/prod"
```

| Key | Default | Description |
|---|---|---|
| `node_id` (top level) | required | Stable node identity, at most 64 bytes. Two live processes with one `node_id` cannot both run. |
| `discovery.strategy` | required | `"gossip"` (UDP) or `"static"` (TCP heartbeats to each seed). |
| `discovery.seeds` | required | Every node's discovery address, this node included. A node waits up to 60 seconds for all the others to appear. |
| `discovery.gossip_port` | `7946` | Discovery port, on the host part of `bind`. |
| `discovery.advertise_host` | host part of `bind`, or the machine host name for `0.0.0.0` | Address peers use for HTTP, control and shuffle. |
| `discovery.failure_domain` | none | Locality label (`"rack17"`) or tiers (`"region=eu-west-2;zone=a;rack=17"`) for placement metrics. |
| `discovery.placement_isolation_tier` | `0` | Tier the placement and blast-radius metrics group by; `0` is the coarsest. |
| `discovery.cluster_tls_cert`, `cluster_tls_key`, `cluster_tls_client_ca`, `cluster_tls_server_name` | none | Mutual TLS for control and shuffle gRPC. Set all four together; the server name must be a DNS name in every node certificate. A restart picks up new certificates. |

Cluster mutual TLS covers the control and shuffle channels. It does not cover gossip, static
heartbeats or the HTTP forwarding between nodes, so run those on a private network. Control and
shuffle listen on ephemeral ports that each node advertises: allow TCP between nodes on any
port, and UDP on the gossip port.

### [supervision] {#supervision}

On a single node, a fatal pipeline fault restarts the pipeline from its last checkpoint under this
policy. A cluster recovers through coordinated recovery instead and ignores the section.

| Key | Default | Description |
|---|---|---|
| `max_restarts` | `5` | Restarts allowed within the window before the pipeline stays faulted. |
| `window_secs` | `60` | Sliding window for counting restarts, in seconds. Must be positive. |
| `initial_backoff_ms` | `500` | Delay before the first restart in a window. |
| `max_backoff_secs` | `30` | Cap on the exponential backoff. |

### Structured pipeline tables {#sources}

Each structured table becomes one SQL statement, so anything here can also be written in `sql`.

| Table and key | Default | Description |
|---|---|---|
| `[[source]] name` | required | Source name, unique. |
| `[[source]] connector` | required | Connector type, for example `kafka` or `postgres-cdc`. |
| `[[source]] format` | none | Serialisation format, emitted as `FORMAT`. Do not put `format` under `properties`. |
| `[[source]] properties` | empty | Connector options. Quote dotted keys: `"bootstrap.servers" = "kafka:9092"`. |
| `[[source.schema]] name, type, nullable` | none | Columns; `nullable` defaults to `true`. Leave them out when the connector supplies a schema. |
| `[[source]] primary_key` | none | Key columns. |
| `[source.watermark] column` | required in the table | Event-time column. |
| `[source.watermark] max_out_of_orderness` | `"5s"` | How late an event may arrive; kept to the millisecond. |

### [[pipeline]] {#pipelines}

| Key | Default | Description |
|---|---|---|
| `name` | required | Stream name, unique; becomes `CREATE STREAM <name> AS <sql>`. |
| `sql` | required | The `SELECT` body. |

### [[sink]] {#sinks}

| Key | Default | Description |
|---|---|---|
| `name` | required | Sink name, unique. |
| `pipeline` | required | A `[[pipeline]]` name, a process function's `output`, or the stream of one of its [named outputs or dead letters](https://github.com/laminardb/laminardb/blob/main/python/laminardb_process/README.md#more-than-one-output), such as `totals_alerts`. For a stream created in `sql`, write `CREATE SINK` in `sql` instead. |
| `connector` | required | Sink connector. |
| `format` | none | Serialisation format. |
| `properties` | empty | Connector options, as for sources. |

### [[lookup]] {#lookups}

| Key | Default | Description |
|---|---|---|
| `name` | required | Lookup table name, unique. |
| `connector` | required | `postgres`, `mongodb`, `delta-lake` or `iceberg`; see each [connector](#connectors). |
| `strategy` | `"replicated"` | `"replicated"` loads the whole table into memory; `"on-demand"` fetches keys through a bounded cache. |
| `[[lookup.schema]]` | required | At least one column. |
| `primary_key` | none | Key columns. |
| `properties` | empty | Connector options. Options placed directly under `[[lookup]]` are ignored. |
| `cache.size_bytes` | `104857600` (100 MiB) | On-demand cache size. |
| `cache.ttl` | `"300s"` | On-demand cache entry lifetime, in whole seconds. |

### [[process_function]] {#process-functions}

Binds a source or a stream to a Python process function with engine-owned keyed state and timers. At
most 32 entries. At-least-once needs connector sources that can be replayed, such as Kafka, and
exactly-once also sources and sinks that are certified for it. In a cluster every node needs the
same entry and runs the function for the keys it owns. A topology change beside a function keeps its
state and timers. Once the pipeline has a checkpoint, a topology change also
[adds and drops functions](https://github.com/laminardb/laminardb/blob/main/python/laminardb_process/README.md#adding-and-dropping-a-function).
The server runs the Python worker and restarts it (`handler_file`), or connects to one that you run
and restart beside it (`endpoint`). It sends the calls of a lost worker to the next one.

| Key | Default | Description |
|---|---|---|
| `source` | required | What the function reads: a source, or an append-only stream that carries the function's event-time column, such as a `[[pipeline]]` or the output of another function. |
| `output` | required | Output stream name, which a `[[sink]]` may read. |
| `source_sql` | none | One `CREATE SOURCE` statement for `source`. Leave it out when a `[[source]]`, a `[[pipeline]]`, another function or `sql` defines it. `sql` runs last, so what reads the outputs of such a function belongs in `sql` too. |
| `manifest` | required | Process manifest path, relative to the configuration file. `laminardb-process build handler.py` writes it. |
| `handler_file` | none | Python file that the manifest was built from. The server runs it in a worker of its own. Set this or `endpoint`. |
| `python` | `"python"` | Interpreter for `handler_file`. |
| `python_paths` | empty | Extra import paths for `handler_file`. |
| `endpoint` | none | `unix:` and the absolute path of the socket of a worker that you run, such as a sidecar container. A cluster node that cannot reach it for 3 minutes exits, and the other nodes take over its keys. |
| `max_in_flight` | `2` | Requests in flight to the Python worker, 1 to 32. |
| `timeout` | `"15s"` | Timeout of a call, 1 ms to 30 s. It includes the time to replace a lost worker. |

### AI functions: [ai] and [models] {#ai}

SQL can call `ai_classify`, `ai_sentiment`, `ai_embed`, `ai_extract`, `ai_complete`,
`ai_summarize`, `ai_translate` and `ai_gen`. A single node wires them; a cluster refuses them.

```toml title="A local sentiment model and a remote writer"
[ai.providers.openai]
api_key_env = "OPENAI_API_KEY"

[ai.providers.local]
kind = "local"
cache_dir = "/var/lib/laminardb/models"

[models.sentiment]
kind = "local"
task = "sentiment"
source = "hf:onnx-community/distilbert-base-uncased-finetuned-sst-2-english-ONNX"

[models.writer]
kind = "remote"
task = ["complete", "summarize"]
provider = "openai"
model = "gpt-4o-mini"

[ai.defaults]
sentiment = "sentiment"
complete = "writer"
```

| Key | Default | Description |
|---|---|---|
| `ai.providers.<name>.kind` | the provider name | `anthropic`, `local`, or any other value for an OpenAI-compatible API. |
| `ai.providers.<name>.api_key_env` | required for remote | Name of the environment variable holding the key. The key never goes in the file. |
| `ai.providers.<name>.base_url` | provider default | Endpoint for an OpenAI-compatible or proxied API. |
| `ai.providers.<name>.max_concurrency` | `8` | Concurrent requests per batch. |
| `ai.providers.<name>.requests_per_second` | none | Rate cap. |
| `ai.providers.<name>.cache_dir` | required for local | Model cache directory or object-store URI. |
| `ai.defaults.<task>` | none | Default model per task. |
| `models.<name>.kind` | required | `local` or `remote`. |
| `models.<name>.task` | required | One task or a list. |
| `models.<name>.provider`, `model` | required for remote | Provider name and model id. |
| `models.<name>.source` | required for local | `hf:org/repo` or a file or object-store URI. Local models are encoders (BERT, DistilBERT, MiniLM) for `classify`, `sentiment` and `embed`, downloaded on first use, and need ONNX Runtime 1.24 or newer on the host (`ORT_DYLIB_PATH`), which the Docker image does not include. |

### Command line {#cli}

| Flag | Default | Description |
|---|---|---|
| `-c`, `--config <path>` | `laminardb.toml` | Configuration file. |
| `--log-level <level>` | `info` | Level for LaminarDB's own log targets. `RUST_LOG`, when set, replaces it entirely. |
| `--admin-bind <IP:port>` | none | Overrides `[server] bind`. A later reload reports the difference from the file as a change that needs a restart. |
| `--pgwire-bind <IP:port>` | none | Overrides `[server] pgwire_bind`; an empty value turns the listener off. The listener's own remote, user and TLS rules still apply. |
| `-V`, `--version` | | Prints the version. |

Logs are plain text on standard output. The default filter covers only LaminarDB's targets, so
pgwire audit events (target `audit`) and client libraries such as librdkafka are silent unless you
set `RUST_LOG`, for example `RUST_LOG=info,audit=info`.

### Environment variables {#env-vars}

| Variable | Effect |
|---|---|
| `RUST_LOG` | Log filter; replaces `--log-level`. |
| `TOKIO_WORKER_THREADS` | Threads in the I/O runtime (connectors, checkpoints, HTTP); default is the number of logical CPUs. Streaming compute runs on its own single thread. |
| `MALLOC_CONF` | jemalloc options on Linux. See [allocator](#allocator). On macOS the variable is `_RJEM_MALLOC_CONF`; Windows builds use mimalloc (`MIMALLOC_*`). |
| `LAMINAR_DISABLE_FILE_WATCH` | `1` or `true` stops watching the configuration file and the pgwire TLS files. |
| `AWS_*`, `GOOGLE_*`, `GOOGLE_APPLICATION_CREDENTIALS`, `AZURE_*` | Object-store credentials and endpoints for checkpoints; `[checkpoint.storage]` overrides them. |
| `ORT_DYLIB_PATH` | ONNX Runtime library for local AI models. |
| `MQ_INSTALLATION_PATH` | IBM MQ client library location. |
| Any `${NAME}` | Values substituted into the configuration file and into connector options. |

`LAMINAR_CONSOLE_TOKEN` is a naming convention used by the image and the examples through
`console_token = "${LAMINAR_CONSOLE_TOKEN}"`; the server does not read it directly.
