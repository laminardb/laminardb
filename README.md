<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="brand/exports/svg/laminardb-logo-on-dark.svg">
    <img src="brand/exports/svg/laminardb-logo.svg" alt="LaminarDB" width="250">
  </picture>
</p>

[![Crates.io](https://img.shields.io/crates/v/laminar-db.svg)](https://crates.io/crates/laminar-db)
[![docs.rs](https://docs.rs/laminar-db/badge.svg)](https://docs.rs/laminar-db)
[![Docker Hub](https://img.shields.io/badge/docker-laminardb%2Flaminardb--server-2496ed?logo=docker&logoColor=white)](https://hub.docker.com/r/laminardb/laminardb-server)
[![Licence](https://img.shields.io/badge/licence-Apache--2.0-blue)](LICENSE)

# LaminarDB

**Streaming SQL that keeps its answers current.**

LaminarDB is a streaming SQL engine written in Rust. It reads events from Kafka, NATS, message
queues, files and lakehouse tables, and it follows PostgreSQL and MongoDB through their change
streams. You write ordinary SQL, and LaminarDB keeps each result up to date as events arrive.
Results go to a sink, to live subscribers, or into materialised views that you query like
tables. The same engine runs inside a Rust program, as a single server, or as a cluster.

- **SQL you already know.** Event-time windows (`TUMBLE`, `HOP`, `SESSION`), watermarks, keyed
  aggregates, interval, temporal and lookup joins, `UNNEST`, `UNION ALL` and materialised views,
  built on Apache Arrow and DataFusion.
- **Correct after a crash.** A checkpoint captures operator state and source positions together.
  Delivery is at-least-once by default, and exactly-once where both the source and the sink can
  prove it.
- **No silent downgrades.** If a connector cannot honour the guarantee you asked for, the pipeline
  is refused at startup, before it reads or writes anything.
- **Change data capture built in.** Follow PostgreSQL logical replication and MongoDB change
  streams directly, with no Kafka Connect or Debezium in between.
- **Read results while they change.** Query views over HTTP or the PostgreSQL wire protocol
  (`psql` and any PostgreSQL driver), at the latest cycle or at a committed checkpoint, or
  subscribe to their changes over WebSocket.
- **Change a pipeline without starting again.** A topology migration adds, drops or replaces
  sources, streams, views and sinks and keeps the state of everything else, on one node or across a
  cluster.

LaminarDB is pre-1.0. This README follows the `main` branch and marks anything added since the
[latest release](https://github.com/laminardb/laminardb/releases/latest) with *(unreleased)*.
Website and full reference: [laminardb.io](https://laminardb.io).

## Quick start

You need Docker. This runs the latest release with the built-in `generator` source, so nothing
else has to be running, and keeps a running total in a materialised view.

Save this as `laminardb.toml`:

```toml
sql = '''
CREATE SOURCE ticks FROM GENERATOR ('rows.per.second' = '10');

CREATE MATERIALIZED VIEW tick_totals AS
    SELECT COUNT(*) AS rows_seen, MAX(seq) AS last_seq
    FROM ticks;
'''

[server]
mode = "single"
bind = "0.0.0.0:8080"
console_token = "${LAMINAR_CONSOLE_TOKEN}"

[checkpoint]
url = "file:///var/lib/laminardb/checkpoints"
interval = "10s"
```

Start the server (the commands are for a Bash-compatible shell):

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
docker run --rm -d --name laminardb -p 127.0.0.1:8080:8080 \
  -e LAMINAR_CONSOLE_TOKEN \
  -v "$PWD/laminardb.toml:/etc/laminardb/laminardb.toml:ro" \
  laminardb/laminardb-server:latest
```

Query the view, wait a few seconds, and query it again:

```bash
curl -s http://localhost:8080/api/v1/sql \
  -H "Authorization: Bearer $LAMINAR_CONSOLE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM tick_totals"}'
```

```json
{"result_type":"query","data":[{"rows_seen":"46","last_seq":"45"}]}
```

The numbers grow between queries because the view is updated as rows arrive; yours will differ.
64-bit integers come back as strings so that they survive JSON parsing in JavaScript. Stop the
server with `docker stop laminardb`.

## Install

| How | Command | Notes |
|---|---|---|
| Docker | `docker pull laminardb/laminardb-server:latest` | `linux/amd64` and `linux/arm64`. `latest` is the newest release, `X.Y.Z` or `X.Y` pins one, and `main` is built from the `main` branch. Default connectors only: no RabbitMQ, IBM MQ, FIX or FpML. |
| Binary | see below | Linux (x86_64 and aarch64 glibc, x86_64 musl), macOS (x86_64 and Apple silicon) and Windows (x86_64), with `SHA256SUMS`. The x86_64 glibc build needs glibc 2.43 or newer (Ubuntu 26.04, Fedora 44); the aarch64 one needs 2.39 or newer. The static musl build runs on any x86_64 Linux. |
| Kubernetes | `helm repo add laminardb https://laminardb.io/charts` | The [Helm chart](deploy/helm/laminardb/README.md) runs a single node or a cluster. |
| Rust crate | `cargo add laminar-db` | Embeds the engine in your program. See [Embed it in Rust](#embed-it-in-rust). |
| From source | `cargo build --release -p laminar-server --bin laminardb` | Rust 1.95 or newer, CMake, a C and C++ compiler, Perl and `make`. |

To download the latest release binary and check it against the published checksums:

```bash
TAG=$(curl -fsSL https://api.github.com/repos/laminardb/laminardb/releases/latest \
  | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
TARGET=x86_64-unknown-linux-gnu   # or aarch64-apple-darwin, x86_64-unknown-linux-musl, ...
ASSET="laminardb-server-$TARGET-$TAG.tar.gz"
curl -fLO "https://github.com/laminardb/laminardb/releases/download/$TAG/$ASSET"
curl -fLO "https://github.com/laminardb/laminardb/releases/download/$TAG/SHA256SUMS"
# Extract and run only when the checksum matches (on macOS use shasum -a 256 -c -).
# The archive has no top-level folder, so extract it into one.
grep " $ASSET\$" SHA256SUMS | sha256sum -c - \
  && mkdir -p laminardb && tar -xzf "$ASSET" -C laminardb \
  && ./laminardb/laminardb --config laminardb.toml
```

The [deployment guide](deploy/README.md) covers Docker Compose, Kubernetes and operations.

## Embed it in Rust

The same engine runs in-process. Add the crates:

```bash
cargo add laminar-db laminar-derive arrow@59
cargo add tokio --features full
```

The derive macros generate code that uses the `arrow` crate, so keep its major version the same as
the one `laminar-db` uses (`cargo tree -i arrow` shows it). Then push typed rows in and receive
typed results:

```rust
use laminar_db::{LaminarDB, TypedSubscriptionFrame};
use laminar_derive::{FromRow, Record};

#[derive(Clone, Record)]
struct Trade {
    symbol: String,
    volume: i64,
}

#[derive(Debug, FromRow)]
struct BigTrade {
    symbol: String,
    volume: i64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = LaminarDB::open()?;
    db.execute("CREATE SOURCE trades (symbol VARCHAR NOT NULL, volume BIGINT NOT NULL)")
        .await?;
    db.execute("CREATE STREAM big_trades AS SELECT symbol, volume FROM trades WHERE volume >= 100")
        .await?;
    db.start().await?;

    let trades = db.source::<Trade>("trades")?;
    let mut big_trades = db.subscribe::<BigTrade>("big_trades").await?;

    trades.push_batch([
        Trade { symbol: "AAPL".into(), volume: 100 },
        Trade { symbol: "MSFT".into(), volume: 30 },
    ]);

    while let Some(frame) = big_trades.next_frame().await? {
        if let TypedSubscriptionFrame::Rows { rows, .. } = frame {
            println!("{rows:?}"); // [BigTrade { symbol: "AAPL", volume: 100 }]
            break;
        }
    }
    Ok(())
}
```

`LaminarDB::open()` runs in memory. `LaminarDB::builder()` adds checkpoint storage, connectors,
memory limits and a delivery guarantee; see the [API documentation](https://docs.rs/laminar-db).
`FromRow` fills struct fields by column name. The default features include the Kafka client, which
builds librdkafka from source and needs CMake and a C compiler. With `--no-default-features` the
build is lighter, and you turn on only the connectors you need.

## Example: per-minute volume from Kafka

This pipeline reads trades from a Kafka topic, totals each symbol's volume per minute of event
time, and writes each finished minute to another topic. You need Docker; the steps start Apache
Kafka and the latest LaminarDB release on a private Docker network.

1. Start Kafka and create the two topics:

   ```bash
   docker network create laminardb-example
   docker run -d --rm --name kafka --network laminardb-example \
     -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
     -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
     -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
     -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
     apache/kafka:4.1.1
   sleep 15
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic trades
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic minute-volume
   ```

2. Save this as `laminardb.toml`:

   ```toml
   sql = '''
   CREATE SOURCE trades (
       symbol VARCHAR NOT NULL,
       price  DOUBLE NOT NULL,
       volume BIGINT NOT NULL,
       ts     TIMESTAMP NOT NULL,
       WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
   ) FROM KAFKA (
       'bootstrap.servers' = 'kafka:9092',
       'topic' = 'trades',
       'group.id' = 'minute-volume',
       'startup.mode' = 'earliest'
   ) FORMAT JSON;

   CREATE STREAM minute_volume AS
       SELECT symbol,
              tumble(ts, INTERVAL '1' MINUTE) AS minute,
              SUM(volume) AS volume,
              MAX(price) AS high
       FROM trades
       GROUP BY symbol, tumble(ts, INTERVAL '1' MINUTE)
       EMIT ON WINDOW CLOSE;

   CREATE SINK minute_volume_out FROM minute_volume
       INTO KAFKA ('bootstrap.servers' = 'kafka:9092', 'topic' = 'minute-volume')
       FORMAT JSON;
   '''

   [server]
   mode = "single"
   bind = "0.0.0.0:8080"
   console_token = "${LAMINAR_CONSOLE_TOKEN}"

   [checkpoint]
   url = "file:///var/lib/laminardb/checkpoints"
   interval = "5s"
   ```

   The watermark tells LaminarDB to wait five seconds of event time for late trades before it
   closes a minute. Under at-least-once delivery a Kafka source must start from `earliest`, a
   timestamp or explicit offsets, rather than from the consumer group's committed offsets (the
   default), so that a restart can replay from the checkpoint.

3. Start LaminarDB:

   ```bash
   export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
   docker run -d --rm --name laminardb --network laminardb-example -p 127.0.0.1:8080:8080 \
     -e LAMINAR_CONSOLE_TOKEN \
     -v "$PWD/laminardb.toml:/etc/laminardb/laminardb.toml:ro" \
     laminardb/laminardb-server:latest
   ```

4. Send five trades, then read the output topic:

   ```bash
   docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
     --bootstrap-server kafka:9092 --topic trades <<'EOF'
   {"symbol": "AAPL", "price": 189.50, "volume": 100, "ts": "2026-10-18T09:30:05Z"}
   {"symbol": "AAPL", "price": 189.70, "volume": 50, "ts": "2026-10-18T09:30:40Z"}
   {"symbol": "MSFT", "price": 411.20, "volume": 30, "ts": "2026-10-18T09:30:41Z"}
   {"symbol": "AAPL", "price": 189.60, "volume": 70, "ts": "2026-10-18T09:31:10Z"}
   {"symbol": "MSFT", "price": 411.90, "volume": 20, "ts": "2026-10-18T09:32:30Z"}
   EOF
   sleep 10
   docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
     --topic minute-volume --from-beginning --timeout-ms 10000
   ```

   You should see three rows, one per finished minute and symbol. The consumer then exits after
   ten seconds without new messages and logs a `TimeoutException`; that is expected.

   ```json
   {"symbol":"AAPL","minute":"2026-10-18T09:30:00","volume":150,"high":189.7}
   {"symbol":"AAPL","minute":"2026-10-18T09:31:00","volume":70,"high":189.6}
   {"symbol":"MSFT","minute":"2026-10-18T09:30:00","volume":30,"high":411.2}
   ```

   MSFT's 09:32 minute is missing on purpose: the newest trade is 09:32:30, so the watermark is at
   09:32:25 and that minute stays open until a trade at 09:33:05 or later arrives.

5. Clean up with `docker stop laminardb kafka` and `docker network rm laminardb-example`.

## Connect to a running server

| Interface | Address | Authentication | Use it for |
|---|---|---|---|
| HTTP API | `[server] bind`, default `127.0.0.1:8080` | `Authorization: Bearer <console_token>` | SQL (`POST /api/v1/sql`), catalogue, checkpoints, reloads, cluster operations |
| WebSocket | `ws://<bind>/ws/{name}` | the same token | Live subscriptions to streams and materialised views |
| PostgreSQL wire protocol | `[server] pgwire_bind`, off by default | trust on loopback; MD5 users, TLS and mutual TLS elsewhere | `psql`, PostgreSQL drivers and BI tools; cursored `SUBSCRIBE` |
| Probes and metrics | `/health`, `/ready`, `/metrics` | none | Kubernetes probes and Prometheus |

```bash
# A committed read: the result of one checkpoint, with its epoch
curl -s http://localhost:8080/api/v1/sql -H "Authorization: Bearer $LAMINAR_CONSOLE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM tick_totals", "read_level": "committed"}'

# The same view over the PostgreSQL wire protocol. Add pgwire_bind = "127.0.0.1:5433" under
# [server] and run `docker restart laminardb`: a [server] change needs a restart. A loopback
# listener in a container is reachable only from inside it, so run psql in its network:
docker run --rm --network container:laminardb postgres:17 \
  psql "host=127.0.0.1 port=5433 user=laminar" -c "SELECT * FROM tick_totals"
```

On the same host as a release binary, plain `psql "host=127.0.0.1 port=5433 user=laminar"`
works. A listener other programs can reach needs users, TLS and `pgwire_allow_remote = true`; the
[pgwire reference](https://laminardb.io/docs/#pgwire) has the settings.

Reads choose a level: `latest` (after the latest cycle), `committed` (one checkpoint, the only
level on a cluster node) or `recent` (waits for a checkpoint holding everything the views' Kafka
sources had upstream when the read arrived). HTTP is plain; terminate TLS at a proxy. The
[LaminarDB Console](https://github.com/laminardb/laminardb-console-ui) is a browser app for a
server you run: browse the catalogue, run SQL, and follow checkpoints, metrics and lineage. The
[connection reference](https://laminardb.io/docs/#connect) has the request and frame formats.

## Connectors

Every connector states the delivery guarantee and the deployment modes it supports, and
LaminarDB checks them before it opens a connection.

| Connector | Source | Sink | Lookup | Cluster | Exactly-once | Build |
|---|---|---|---|---|---|---|
| Kafka (JSON, CSV, Avro with a schema registry, raw bytes, Debezium) | yes | yes, including upsert | | yes | source and sink | default |
| NATS (core and JetStream) | yes | yes | | yes | source, in replay mode | default |
| RabbitMQ | yes | yes | | yes | | `rabbitmq` |
| IBM MQ | yes | yes | | yes | | `ibmmq` |
| PostgreSQL | logical replication | yes, including upsert | yes | yes | | default |
| MongoDB | change streams | yes, including upsert | yes | yes | | default |
| Delta Lake | snapshot and change data feed | yes, including upsert | yes | yes | source and sink | default |
| Apache Iceberg | snapshot and append reads | yes | yes | yes | source and sink | default |
| Files (local, S3, GCS, Azure; CSV, JSON, text, Parquet, Arrow) | yes | yes | | source | source | default |
| FIX (TagValue sessions) | yes | | | | source, one node | `fix` |
| WebSocket | yes | yes | | | | default |
| OpenTelemetry (OTLP/gRPC) | yes | | | | | default |
| Generator (built-in test data) | yes | | | yes | source | default |

"Cluster" means the connector runs in cluster mode, split across nodes or placed on one node at a
time; "default" means it is in the Docker image and every release binary. RabbitMQ and IBM MQ are
in the x86_64 Linux (glibc) binary only, FIX and FpML in every binary except x86_64 Linux (musl),
and none of the four in the Docker image. The NATS durable consumer, the WebSocket and
OpenTelemetry sources and Iceberg snapshot reads are best effort, so the server's default
at-least-once delivery refuses them; set `delivery = "best_effort"` to use them, or
`consumer.mode = 'replay'` for NATS JetStream.

The [connector reference](https://laminardb.io/docs/#connectors) lists every option of every
connector with its default. The [connector guide](crates/laminar-connectors/README.md) walks
through setup, and RabbitMQ, IBM MQ and FIX have their own guides
([RabbitMQ](docs/RABBITMQ.md), [IBM MQ](docs/IBMMQ.md), [FIX](docs/FIX_SOURCE.md)).

### PostgreSQL change data capture

Follow one PostgreSQL table through logical replication and keep a copy of it, or running results
over it, up to date. A mirror (`output.mode = 'upsert'`, the default) keeps one row per primary
key in a sink. A changelog (`output.mode = 'changelog'`) retracts the old row and adds the new
one, so filters and `SUM`, `COUNT` and `AVG` totals stay exact as rows change or disappear. The
source copies the table first (`snapshot.mode = 'initial'`) or streams changes only (`'never'`).
It runs embedded, on a single-node server, or in a cluster on one node at a time, with
at-least-once delivery. [Try it locally](crates/laminar-connectors/README.md#try-postgresql-cdc-locally)
or read the [guide](crates/laminar-connectors/README.md#postgresql-cdc).

### MongoDB change data capture

Read a collection's change stream and write it to PostgreSQL, Delta Lake, Iceberg, files or
another MongoDB. Four output modes cover the common shapes:

| `output.mode` | You get | Typical use |
|---|---|---|
| `history` (default) | One row per change, deletes included | Audit logs, lake tables |
| `document` | The current version of each document | Mirrors, temporal join lookups |
| `changelog` | A retraction of the old version and the new version | Exact totals and views over the collection |
| `insert` | An append-only stream of new documents | Windows and joins over trades, events or logs |

`change.time.idle.advance` or `event.time.idle.column` keeps event time moving over a quiet
collection without a heartbeat document. [Try it locally](crates/laminar-connectors/README.md#try-mongodb-cdc-locally)
or read the [guide](crates/laminar-connectors/README.md#mongodb-cdc).

### FpML trade confirmations

Derivatives confirmations, clearing messages and loan notices often arrive as FpML: large XML
documents with nested legs, cross-references and amounts that must never be rounded. LaminarDB
reads them from files, Kafka, RabbitMQ, IBM MQ or a FIX field such as SecurityXML, validates each
one against the official FpML 5.13 schema, and turns the parts you need into typed columns. The
fourteen bundled profiles cover every FpML 5.13 confirmation product, so there is no parser to
write per product. It needs the `fpml` build feature and runs embedded or on a single-node server.
[Try it locally](docs/FPML_SOURCE.md#try-it-locally) or read the [guide](docs/FPML_SOURCE.md).

### Schemas from connector metadata

Leave out a source's columns when the connector can read them, for example from an Avro schema in
a schema registry or from a Parquet file; the generator and OpenTelemetry sources have fixed
schemas. Sinks take their fields from the query they read, so use aliases and casts to fit the
destination.

```sql
CREATE SOURCE events FROM KAFKA (
  'bootstrap.servers' = 'localhost:19092', 'topic' = 'events',
  'group.id' = 'schema-example', 'startup.mode' = 'earliest',
  'schema.registry.url' = 'http://localhost:8081'
) FORMAT AVRO;
CREATE STREAM output AS SELECT label, id FROM events;
CREATE SINK archive FROM output INTO KAFKA (
  'bootstrap.servers' = 'localhost:19092', 'topic' = 'archive',
  'schema.registry.url' = 'http://localhost:8081'
) FORMAT AVRO;
```

LaminarDB saves the resolved schema before the pipeline starts and reuses it on restart.
`DESCRIBE events` shows each field and where it came from. JSON and CSV sources need declared
columns unless file sampling is turned on, and most sinks create a missing destination only when
you allow it. The [schema guide](docs/SCHEMA_RESOLUTION.md#settings) lists every setting.

## SQL

| Statement | What it does |
|---|---|
| `CREATE SOURCE` | Declares incoming data: its connector, its columns (or columns read from the connector) and its watermark. |
| `CREATE STREAM` | Runs a continuous query over sources and other streams. |
| `CREATE MATERIALIZED VIEW` | Keeps a result that you can query at any time. |
| `CREATE SINK` | Sends a stream to an external system. |
| `CREATE LOOKUP TABLE` | Loads reference data from PostgreSQL, MongoDB, Delta Lake or Iceberg for lookup joins. |
| `SUBSCRIBE` | Pushes the live results of a stream or view over WebSocket (`/ws/{name}`) or a PostgreSQL-protocol cursor. HTTP SQL refuses it. |

Queries can filter and project, aggregate by key, group by event-time windows, join two streams
within a time bound, join each event to the version of another source that was current at its
event time (`FOR SYSTEM_TIME AS OF`), enrich rows from a lookup table, and call streaming UDFs.
`EXPLAIN` and `EXPLAIN ANALYZE` show the plan. The [SQL reference](docs/SQL_REFERENCE.md) has the
syntax, tested patterns and the [cluster SQL boundary](docs/SQL_REFERENCE.md#cluster-sql-boundary).

## Delivery guarantees

Each pipeline runs under one guarantee. LaminarDB checks that every source and sink can honour it
before any connector I/O, and never downgrades it silently.

| Guarantee | What you get |
|---|---|
| Best effort | No replay; output can be lost on failure. The embedded default; not available in a cluster. |
| At-least-once | The server default. State and source positions are restored from the last checkpoint and later input is replayed, so output can repeat. |
| Exactly-once | Committed output appears once. It needs a source certified for exact replay and a sink that commits with each checkpoint. |

Exactly-once is admitted when the source is Kafka, NATS JetStream in replay mode, MongoDB (a replica
set, or a sharded cluster from version 8.0), a Delta Lake change feed, an Iceberg append read, files
or the generator, and the sink is Kafka, Delta Lake in append mode, Iceberg or MongoDB. The changes
of a MongoDB `changelog` or a Delta Lake change feed carry retractions, so an exactly-once pipeline
writes them only to Delta Lake, a Kafka upsert topic or a MongoDB collection with
`write.mode = 'upsert'`. In a cluster, a files source, an Iceberg append read or the generator need
`splits` (or `read.splits`), Delta Lake writes to S3 or S3A, Iceberg uses a REST catalogue on S3,
and a Kafka sink needs `partition.count`. The FIX source is exactly-once on one node, and so is
the MongoDB sink with `write.mode = 'cdc_replay'`.
[Delivery guarantees](docs/DELIVERY_GUARANTEES.md) has the full matrix,
generated from the admission code, and the test evidence behind each exactly-once composition.

## Deployment modes

| Mode | When to use it |
|---|---|
| Embedded | Run LaminarDB inside a Rust program with the `laminar-db` crate. Checkpoints go to a local directory. |
| Single-node server | Run one `laminardb` process with HTTP, WebSocket, the PostgreSQL wire protocol and local checkpoints. Every SQL feature and every connector in the build is available. |
| Cluster | Run several servers over a shared checkpoint store in S3, GCS or Azure. Each source is split across the nodes or placed on one node at a time; AI functions, lookup tables and some connectors are refused, and the [cluster SQL boundary](docs/SQL_REFERENCE.md#cluster-sql-boundary) is narrower than on one node. Any node reads materialised views at a committed checkpoint. |

Client libraries are released separately from the engine and lag behind it:

| Language | Package | Notes |
|---|---|---|
| Rust | `cargo add laminar-db` · [API docs](https://docs.rs/laminar-db) | Published to crates.io with each server release. |
| Python | `pip install laminardb` · [repository](https://github.com/laminardb/laminardb-python) | The PyPI build lags well behind the engine; newer bindings build from the repository. |
| Node.js / TypeScript | `npm install @laminardb/node` · [repository](https://github.com/laminardb/laminardb-nodejs) | Alpha, built against an older engine without connectors. |
| Java | `io.laminardb:laminardb` · [repository](https://github.com/laminardb/laminardb-java) | Alpha, built against an older engine without connectors. |

Any PostgreSQL driver can also query a server through `pgwire_bind`.

## Configuration

The server reads `laminardb.toml`, as in the [quick start](#quick-start). Define pipelines in
the `sql` string, in structured `[[source]]`, `[[pipeline]]`, `[[sink]]` and `[[lookup]]` tables,
or both. `${NAME}` and `${NAME:-default}` take values from the environment before the file is
parsed (comments included), and `$${NAME}` passes `${NAME}` through for the engine to resolve when
the statement runs, which suits connector secrets. The Docker image ships a file with the quick
start's `[server]` and `[checkpoint]` sections (checkpointing every 30 seconds) and no pipeline;
mount your own at `/etc/laminardb/laminardb.toml` and persistent storage at `/var/lib/laminardb`.
The [configuration reference](https://laminardb.io/docs/#config-file) lists every key, and the
[example configuration](examples/laminardb.toml) shows sources, streams and sinks.

### Cluster configuration

Each node needs a unique `node_id` and the same console token. Nodes share one checkpoint store
and find one another through gossip or a static peer list:

```toml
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
url = "s3://my-bucket/laminardb/checkpoints"
```

Change `node_id` and `bind` on each node and list every node in `seeds`. Use a shared S3, GCS or
Azure location; a cluster refuses `file://` checkpoints. Control and shuffle traffic use ephemeral
TCP ports and can use mutual TLS; gossip, static heartbeats and node-to-node HTTP are not
encrypted, so keep the cluster on a private network. Read the
[cluster settings](https://laminardb.io/docs/#cluster-config),
[Helm chart](deploy/helm/laminardb/README.md) and
[cluster SQL boundary](docs/SQL_REFERENCE.md#cluster-sql-boundary) before deploying.

### Change a running cluster's topology

A migration adds, drops or replaces sources, streams, views and sinks, adds or drops process
functions, and keeps the progress of everything else. Reset an incompatible object with an ordered
`DROP` and `CREATE` in the same request, dependents first; a reset object processes only new input.
Drop a process function and create it again in two requests. Recreate an exactly-once sink under a
new name. A new Kafka source needs `'startup.mode' = 'earliest'` or `'latest'`, and the
topics of a new Kafka sink must exist. A new Delta Lake, Iceberg, PostgreSQL or MongoDB sink can
create its table with `auto.create` (PostgreSQL: `auto.create.table`). If a node cannot use
the target of a new sink, the change is refused or aborted, and the cluster goes on without the
sink. The cluster pauses at a checkpoint and returns an asynchronous receipt, and every required node
must be ready to resume. The vnode owner map then stays frozen until the new topology is active and
has committed its own checkpoint, so do not scale in or out until then. A single node migrates from
a script sent to `POST /api/v1/sql` or a configuration reload, but resets an object in two steps:
drop it in one migration and create it in the next. See
[topology changes](https://laminardb.io/docs/#topology-changes) and the
[REST API](https://laminardb.io/docs/#rest-api).

### Upgrades

Between releases that speak the same cluster protocol, upgrade a cluster one node at a time and
wait for `/ready` before the next. The upgrade to 0.46.0, and to any later release whose changelog
says the cluster protocol changed, needs a full stop: stop every node, then start them all on the
new version, and they continue from the last committed checkpoint. A cluster that runs a process
function also needs a full stop for the upgrade from 0.47.0.

## Running in production

LaminarDB is pre-1.0, so test your own workload and recovery path first. The
[production guide](https://laminardb.io/docs/#production) has the full checklist, the memory and
timeout settings and how to size them. In short:

| Area | Check | Settings |
|---|---|---|
| Durability | Checkpoints on persistent storage. The default is the temporary directory. A single node needs a local `file://` path for at-least-once and exactly-once; a cluster needs S3, GCS or Azure. | `[checkpoint] url`, `interval` (10 s), `timeout` (120 s) |
| Security | A long random console token, TLS at a proxy for HTTP, TLS for pgwire, mutual TLS between cluster nodes, CORS restricted to known origins. | `console_token`, `pgwire_tls_*`, `cluster_tls_*`, `console_cors_allowed_origins` |
| Memory | The budgets below are admission limits, not a process cap. Measure peak RSS under load, bursts and recovery, and set the container limit above it. The server warns at startup when the budgets exceed the cgroup limit. | `pipeline_max_managed_state_bytes` (256 MiB), `datafusion_memory_limit_bytes` (256 MiB), `source_queue_max_bytes` (64 MiB), `materialized_view_max_bytes` (256 MiB), `checkpoint.max_node_data_bytes` (512 MiB) |
| Event time | Stop a clock-skewed event from closing windows early, and stop an idle partition from holding watermarks back. | `event_time_max_future_skew` (5 min), `source_idle_timeout` |
| Stalls | Optional deadlines that turn a stuck shuffle send or exactly-once sink write into a recoverable fault. Each must exceed `interval` + `timeout`. | `shuffle_send_stall_timeout`, `sink_epoch_gate_stall_timeout` |
| Shutdown | A draining cluster node waits for its vnodes to move. On Kubernetes, the grace period must exceed it. | `drain_timeout` (`timeout` + 30 s) |
| Observability | Probe `/ready` (a faulted pipeline stays `/health` 200), scrape `/metrics`, and keep audit logs with `RUST_LOG=info,audit=info`. | |
| Allocator | On Linux, start from `MALLOC_CONF=background_thread:true,metadata_thp:auto`. | |

**Monitoring.** `/metrics` exposes Prometheus metrics for input, output, checkpoints, latency,
backpressure, memory budgets and cluster health. The repository includes
[Prometheus and Grafana examples](grafana/README.md).

**Console.** A server that binds to a non-loopback address must set `console_token`, and if you
restrict browser origins with `console_cors_allowed_origins`, include the Console's origin. The
Console names the server version it was last reviewed against and shows a notice when it connects
to a different one.

## AI functions

SQL can call models to classify text, score sentiment, create embeddings or generate text:

```sql
CREATE STREAM scored_news AS
SELECT headline, ai_sentiment(headline, model => 'finbert') AS sentiment
FROM news;
```

The functions are `ai_classify`, `ai_sentiment`, `ai_embed`, `ai_extract`, `ai_complete`,
`ai_summarize`, `ai_translate` and `ai_gen`. Models use a remote provider (OpenAI-compatible or
Anthropic) or, for classification, sentiment and embeddings, a local ONNX encoder. Local models
need ONNX Runtime 1.24 or newer on the host, which the Docker image does not include. A query may
contain one aliased AI call over one table, and cluster mode refuses AI functions. See the
[AI setup guide](crates/laminar-server/README.md#ai-functions).

## Documentation

| You want to | Read |
|---|---|
| Look up every server setting, connector option and metric | [Reference at laminardb.io/docs](https://laminardb.io/docs/) |
| Write streaming SQL | [SQL reference](docs/SQL_REFERENCE.md) |
| Choose a delivery guarantee | [Delivery guarantees](docs/DELIVERY_GUARANTEES.md) |
| Set up a connector, step by step | [Connector guide](crates/laminar-connectors/README.md), [RabbitMQ](docs/RABBITMQ.md), [IBM MQ](docs/IBMMQ.md), [FIX](docs/FIX_SOURCE.md), [FpML](docs/FPML_SOURCE.md) |
| Understand schema discovery | [Connector schema resolution](docs/SCHEMA_RESOLUTION.md) |
| Store checkpoints in the cloud | [Object store support](docs/cloud-object-store-support.md) |
| Run and operate the server | [Server guide](crates/laminar-server/README.md), [deployment guide](deploy/README.md), [Helm chart](deploy/helm/laminardb/README.md) |
| Embed the engine | [laminar-db](crates/laminar-db/README.md) and the [Rust API](https://docs.rs/laminar-db) |
| See complete pipelines | [Examples](examples/) |

## Contributing and support

See [CONTRIBUTING.md](CONTRIBUTING.md) to contribute. Use
[GitHub Issues](https://github.com/laminardb/laminardb/issues) for bugs and feature requests,
[GitHub Discussions](https://github.com/laminardb/laminardb/discussions) for questions, or email
support@laminardb.io. Report security issues as described in [SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0. See [LICENSE](LICENSE).

Builds with the `fix` or `fpml` feature, including the release binaries other than x86_64 Linux
(musl), also contain third-party software under its own licence; release archives carry the
notices in `licenses/`. This product includes software developed by quickfixengine.org
(http://www.quickfixengine.org/). libxml2 is under the MIT License, and the bundled FpML schemas
are FpML Specifications under the FpML Public License (Licensor: International Swaps and
Derivatives Association, Inc.).
