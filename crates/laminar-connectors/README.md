# laminar-connectors

Source fields resolve from authoritative metadata, built-in protocols or explicit
declarations before startup. Sinks bind their query schema before opening. See
[schema resolution](../../docs/SCHEMA_RESOLUTION.md) for the direction/format matrix,
bounded sampling, separate preparation policies and durable reader/writer contracts.

External system connectors for LaminarDB. Exactly-once admission requires an exact-certified source and a checkpoint-committable sink with coordinated external publication. The [delivery guarantee matrix](../../docs/DELIVERY_GUARANTEES.md) lists what every source and sink pair admits in each runtime mode.

## Connectors

### Source Connectors

| Connector | Feature Flag | Protocol | Status |
|-----------|-------------|----------|--------|
| Kafka | `kafka` | Replayable ALO with typed record metadata; exact-certified input for coordinated EO pipelines | Implemented |
| PostgreSQL CDC | `postgres-cdc` | Logical replication of one table as typed keyed upserts or a retractable changelog; optional initial snapshot; replayable at-least-once, embedded/single-node, and in a cluster on one node at a time | Implemented |
| MongoDB CDC | `mongodb-cdc` | Change streams as history records, keyed document mutations, a retractable changelog or typed rows of inserted documents; optional initial snapshot; exactly-once on a replica set, or on a sharded cluster from MongoDB 8.0; in a cluster, on one node at a time (`document` as a temporal join's right side) | Implemented |
| NATS | `nats` | Core or JetStream ingestion, ephemeral with a durable consumer; with `consumer.mode = 'replay'` the checkpoint keeps the stream sequence and the source is exactly-once certified, embedded/single-node, and in a cluster on one node at a time, or with `splits` one channel per subject partition on its vnode owner ([replay](#nats-jetstream-replay)) | Implemented |
| RabbitMQ | `rabbitmq` | AMQP 0-9-1 classic/quorum queue consumer; manual acknowledgements released only by a durable checkpoint (commit-coupled at-least-once), embedded/single-node, and in a cluster on one node at a time except with `FORMAT FPML` ([guide](../../docs/RABBITMQ.md)) | Implemented |
| IBM MQ | `ibmmq` | MQI syncpoint gets committed with each durable checkpoint; queue-defined poison moves to `BOQNAME` in the same unit of work; IBM client loaded at run time; embedded/single-node, and in a cluster on one node at a time with `queue.manager` set and a format other than FPML ([guide](../../docs/IBMMQ.md)) | Implemented |
| OpenTelemetry (OTLP/gRPC) | `otel` | OTLP/gRPC receiver (traces, metrics, logs) via tonic | Implemented |
| WebSocket Client | `websocket` | tokio-tungstenite | Implemented |
| Delta Lake Source | `delta-lake` | Change data feed and snapshots through the Delta kernel as a retractable changelog, replayed at commit/file boundaries; a change feed is exactly-once certified, embedded/single-node and, on object storage, in a cluster on one node at a time; snapshot reads are at-least-once | Implemented |
| Iceberg Source | `iceberg` | Bounded snapshot scans (best effort) or replayable append-lineage reads (exactly-once certified); `read.splits` reads appends in parallel, across cluster nodes too; changelog fails closed | Implemented |
| File Auto-Loader | `files` | Local directory watch/glob discovery (Parquet/CSV/JSON/text/Arrow IPC, and FpML with the `fpml` feature), or a listed S3/GCS/Azure directory (CSV/JSON/text) | Implemented |
| FIX | `fix` | FIX TagValue initiator session through vendored QuickFIX C++; the connector owns the sequence store and a group-committed receive journal; exactly-once certified, embedded/single-node; rejected in a cluster ([guide](../../docs/FIX_SOURCE.md)) | Implemented |
| FpML documents | `fpml` | `FORMAT FPML` on the files, Kafka, RabbitMQ, and IBM MQ sources, and `fpml.field` on the FIX source: schema-validated FpML 5.13 documents projected to typed rows by profiles; embedded/single-node ([guide](../../docs/FPML_SOURCE.md)) | Implemented |
| Generator | none (always built) | Deterministic synthetic rows at a configured rate, for demos, benchmarks and soak tests; replayable and exactly-once certified; with `splits = n`, `n` channels, each read by its vnode owner in a cluster (a cluster rejects the unsplit source) | Implemented |

Feature flags compile connector implementations; startup validates the complete source/SQL/sink
composition before any connector I/O.

### MongoDB CDC

`mongodb-cdc` reads one collection's change stream with the official Rust driver and delivers it
straight to sinks: MongoDB → LaminarDB → destinations, with no broker in between. It runs in
embedded and single-node server mode, and in a cluster on one node at a time
([Cluster](#cluster)).

New to it? [Try it locally](#try-mongodb-cdc-locally) first.

| `output.mode` | Rows | Contract | Destinations |
|---|---|---|---|
| `history` (default) | One immutable, versioned record per change event (and per snapshot copy) | Append-only | Append-only sinks; tested with files, Delta and Iceberg append, PostgreSQL append, and MongoDB `cdc_replay` (embedded and single-node only) |
| `document` | Full post-image → keyed put; delete → key-only tombstone | Keyed upsert | PostgreSQL upsert + `changelog.mode`, Delta `write.mode=upsert` |
| `changelog` | Z-set with a trailing `__weight BIGINT NOT NULL`: insert `+1`, delete `−1` pre-image, update or replace `−1` pre-image then `+1` post-image | Full changelog | Projections, filters, `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregates and materialised views, and full-changelog sinks; windows, temporal joins and append-only sinks are rejected. Needs `snapshot.mode=initial` ([Changelog](#changelog)) |
| `insert` | One row of typed columns per inserted document; a delete is skipped; an update or replace stops the source | Append-only | Windows, joins, aggregates and append-only sinks, for collections whose documents are only inserted ([Insert streams](#insert-streams)) |

`snapshot.mode=never` (default) captures changes made after the source first opens; documents
that already exist, and changes older than the oplog, are not read. `snapshot.mode=initial` first
copies the whole collection, then streams every change from the copy's point in time.

#### Try MongoDB CDC locally

You need Docker, a Rust toolchain and a checkout of the repository; run the commands from its
root. These steps mirror a MongoDB collection into a PostgreSQL table.

1. Start MongoDB and PostgreSQL. MongoDB listens on `127.0.0.1:27117` as a one-node replica set,
   because change streams need a replica set or sharded cluster. PostgreSQL listens on
   `127.0.0.1:15433` (user `laminar`, password `laminar-test-secret`, database `mirror`):

   ```bash
   docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait mongo-rs postgres
   ```

2. Create the collection. A mirror needs the full document after every update, so turn on pre-
   and post-images:

   ```bash
   docker exec laminardb-mongo-rs mongosh --port 27117 --quiet --eval \
     'db.getSiblingDB("app").createCollection("users", {changeStreamPreAndPostImages: {enabled: true}})'
   ```

3. Save this as `laminardb.toml`:

   ```toml
   sql = '''
   CREATE SOURCE users (
       _id VARCHAR NOT NULL, name VARCHAR, email VARCHAR, doc VARCHAR,
       PRIMARY KEY (_id)
   ) FROM "mongodb-cdc" (
       'connection.uri' = 'mongodb://127.0.0.1:27117/?directConnection=true&tls=false',
       'database' = 'app', 'collection' = 'users',
       'output.mode' = 'document', 'full.document.mode' = 'required',
       'snapshot.mode' = 'initial',
       'objectid.columns' = '_id', 'document.json.column' = 'doc'
   );

   CREATE SINK users_pg FROM users INTO "postgres-sink" (
       'hostname' = '127.0.0.1', 'port' = '15433', 'database' = 'mirror',
       'username' = 'laminar', 'password' = '$${PG_PASSWORD}', 'ssl.mode' = 'disable',
       'table.name' = 'users', 'auto.create.table' = 'true',
       'write.mode' = 'upsert', 'primary.key' = '_id', 'changelog.mode' = 'true'
   );
   '''

   [server]
   bind = "127.0.0.1:8080"
   delivery = "at_least_once"

   [checkpoint]
   url = "file:///tmp/laminardb-cdc"
   interval = "1s"
   ```

   LaminarDB connects to MongoDB over TLS unless the URI says `tls=false`; the test MongoDB has
   no TLS. With checkpointing on, SQL cannot hold a literal password: `$${PG_PASSWORD}` reaches
   the SQL as `${PG_PASSWORD}`, which LaminarDB reads from the environment.

4. Start the server. The first build takes a few minutes:

   ```bash
   PG_PASSWORD=laminar-test-secret cargo run --release -p laminar-server --bin laminardb -- \
     --config laminardb.toml
   ```

5. In another terminal, change some data in MongoDB, then look at PostgreSQL:

   ```bash
   docker exec laminardb-mongo-rs mongosh --port 27117 --quiet --eval '
     const users = db.getSiblingDB("app").users;
     users.insertOne({name: "Ada", email: "ada@example.com"});
     users.insertOne({name: "Alan", email: "alan@example.com"});
     users.updateOne({name: "Ada"}, {$set: {email: "ada@lovelace.dev"}});
     users.deleteOne({name: "Alan"});'

   docker exec laminardb-cdc-postgres psql -U laminar -d mirror -c 'SELECT _id, name, email FROM users'
   ```

   You should see one row: Ada, with her new email. Alan was inserted and then deleted, so he is
   gone.

Restart the server and it carries on from its last checkpoint without copying the collection
again.

#### Setup

The source needs MongoDB 6.0+ (tested with 8.0) as a replica set or a
[sharded cluster](#sharded-clusters); a MongoDB sink needs 8.0+ and is tested on sharded clusters
at [exactly-once](#exactly-once-mongodb-sink) only. The sink writes boolean, integer, floating-point, `DECIMAL`, string, `BYTEA`, `DATE` and
`TIMESTAMP` columns, and arrays, structs and maps with text keys. It rejects other input types, such
as `TIME`, unsigned 64-bit integers and a `DECIMAL` of more than 34 digits, at startup.

`document` mode and `full.document.mode=required` need pre/post-images on the source collection:

```javascript
db.runCommand({ collMod: "users", changeStreamPreAndPostImages: { enabled: true } })
```

Connections use TLS unless `connection.uri` sets `tls=false`; `tlsInsecure` and
`tlsAllowInvalidCertificates` are rejected. Secrets must be `${VAR}` references, resolved from
`LaminarDB::builder().config_var(..)` or the environment. In a server TOML `sql` block write `$${VAR}`, because the server expands `${VAR}` in
the file before running the DDL. A document mirror into PostgreSQL and Delta, plus an exact
MongoDB copy:

```sql
CREATE SOURCE users (
    _id VARCHAR NOT NULL, name VARCHAR, age BIGINT, doc VARCHAR,
    PRIMARY KEY (_id)
) FROM "mongodb-cdc" (
    'connection.uri' = 'mongodb://${MONGO_USER}:${MONGO_PASSWORD}@db1,db2,db3/?replicaSet=rs0',
    'database' = 'app', 'collection' = 'users',
    'output.mode' = 'document', 'full.document.mode' = 'required',
    'snapshot.mode' = 'initial',
    'objectid.columns' = '_id', 'document.json.column' = 'doc'
);

CREATE SINK users_pg FROM users INTO "postgres-sink" (
    'hostname' = 'pg', 'port' = '5432', 'database' = 'mirror', 'username' = 'laminar',
    'password' = '${PG_PASSWORD}', 'table.name' = 'users', 'auto.create.table' = 'true',
    'write.mode' = 'upsert', 'primary.key' = '_id', 'changelog.mode' = 'true'
);

CREATE SINK users_delta FROM users INTO "delta-lake" (
    'table.path' = 's3://lake/users', 'write.mode' = 'upsert', 'merge.key.columns' = '_id'
);

CREATE SOURCE users_history FROM "mongodb-cdc" (
    'connection.uri' = 'mongodb://${MONGO_USER}:${MONGO_PASSWORD}@db1,db2,db3/?replicaSet=rs0',
    'database' = 'app', 'collection' = 'users', 'full.document.mode' = 'required'
);

CREATE SINK users_copy FROM users_history INTO "mongodb-sink" (
    'connection.uri' = 'mongodb://${MONGO_USER}:${MONGO_PASSWORD}@backup/?replicaSet=rs1',
    'database' = 'backup', 'collection' = 'users', 'auto.create' = 'true',
    'write.mode' = 'cdc_replay', 'replay.source.namespace' = 'app.users'
);
```

Run with `delivery.guarantee = at_least_once` and checkpointing enabled. Each source reads its
own change stream; several sinks may read one source.

#### Event history records

`mongodb_history_schema()` (version 1) has `event_id`, `event_version`, `operation` (the server
`operationType`, or `snapshot` for copied documents), `database`, `collection`,
`collection_uuid`, `document_key`, `full_document`, `update_description`, `event_details`,
`resume_token`, `cluster_time_seconds`, `cluster_time_increment`, `wall_time`, `txn_number`,
`lsid`, and `snapshot_id`.

- Document fields are canonical Extended JSON v2, so `Int32`/`Int64`, `ObjectId`/string,
  `Decimal128`, dates, binary, nested values, explicit `null` and missing fields stay distinct.
- `event_id` is the SHA-256 of the deployment identity, collection UUID, and resume token, so a
  replayed event keeps its identity; snapshot rows hash the snapshot time and `_id`.
- Repeated changes are never collapsed. A delete is a `delete` record; append targets keep the
  older records.
- Lifecycle and metadata events (`drop`, `rename`, `invalidate`, `createIndexes`, `modify`, …)
  are recorded with their remaining fields in `event_details`, except `reshardCollection`, which
  [stops the source](#sharded-clusters). After an `invalidate` the source
  resumes with `startAfter` and stops if the collection was recreated.
- Operation names are data. No column is named `_op` or `__weight`, so no sink applies a history
  record as a delete. `cdc_replay` interprets them explicitly: insert/replace/snapshot replace by
  document key, update replaces with the post-image (or applies `updateDescription` in
  `full.document.mode=delta`), delete deletes by key, metadata events write nothing, and
  destructive lifecycle events stop the sink.

#### Document replication

`document` mode requires `full.document.mode=required`, which delivers the post-image as of each
change, never a later lookup. It rejects a change-stream `pipeline`: filtering would leave stale
rows behind.

- The `PRIMARY KEY` must be the collection's document key: `_id`, plus every shard-key field on
  a sharded collection. A key field that changes in place stops the source.
- Non-key columns must be nullable: a delete carries only the key, so its other values are
  `NULL` rather than invented. A missing image fails the source; it is never a delete.
- Columns map exactly or fail the batch: `VARCHAR` ← string, `INT` ← int32, `BIGINT` ← int32/
  int64, `DOUBLE` ← double/int32, `BOOLEAN`, `DECIMAL(p,s)` ← decimal128/integers without
  rounding, `TIMESTAMP` ← date, `BYTEA` ← generic binary. `objectid.columns` lists `VARCHAR`
  columns holding ObjectIds as lowercase hex; ObjectIds are rejected elsewhere, so an ObjectId
  and an equal-looking string can never share a key. Nested and mixed values go through
  `document.json.column`, the whole document as canonical Extended JSON. Typed columns read
  both a missing field and `null` as `NULL`; the JSON column keeps the difference.
  `DECIMAL(p,s)` lands as PostgreSQL `NUMERIC(p,s)` and Delta `decimal(p,s)` without rounding;
  an existing PostgreSQL column must hold at least that scale and integer width.
- Sinks apply `_op = 'U'` and `_op = 'D'` rows by that key: PostgreSQL upserts and deletes by
  primary key, and Delta merges. A sink must declare exactly the source key. Filters, streams,
  aggregates, and joins over a document source are rejected, except a temporal join's right side
  and an interval join whose `PRIMARY KEY` holds every join column and the watermarked event-time
  column; a document key holds only `_id` and shard-key fields, so that column is, for example, a
  `TIMESTAMP` `_id`. The others would need retractions of rows the engine does not retain.
- `change.time.column` names a non-key `TIMESTAMP NOT NULL` column that receives each change's
  server wall time (`wallTime`, MongoDB 6.0 or later; see
  [`change.time.idle.advance`](#quiet-collections)), deletes included; copied documents carry
  the snapshot's time. With a watermark on it, the source can be the right side of a temporal
  join (`FOR SYSTEM_TIME AS OF`), which needs a non-null event time on every version:

  ```sql
  CREATE SOURCE rates (_id BIGINT NOT NULL, rate BIGINT, changed_at TIMESTAMP NOT NULL,
      PRIMARY KEY (_id), WATERMARK FOR changed_at AS changed_at - INTERVAL '1' SECOND)
  FROM "mongodb-cdc" ('connection.uri' = '...', 'database' = 'app', 'collection' = 'rates',
      'output.mode' = 'document', 'full.document.mode' = 'required',
      'change.time.column' = 'changed_at');
  ```

  The change time is the server's clock, so a probe's time must come from comparable clocks. A
  quiet rates collection holds trades back until its next change, unless
  [`change.time.idle.advance`](#quiet-collections) is set.

#### Changelog

`changelog` mode keeps SQL over a collection equal to its current contents. Each row is a whole
document version with a trailing `__weight BIGINT NOT NULL`: an insert adds the new document
(`+1`), a delete retracts the deleted one (`−1`), and an update or replace retracts the old
version, then adds the new one. Totals, counts and filters follow updates and deletes exactly:

```sql
CREATE SOURCE book (_id BIGINT NOT NULL, side VARCHAR, qty BIGINT,
    __weight BIGINT NOT NULL, PRIMARY KEY (_id))
FROM "mongodb-cdc" ('connection.uri' = '...', 'database' = 'market', 'collection' = 'levels',
    'output.mode' = 'changelog', 'full.document.mode' = 'required',
    'snapshot.mode' = 'initial');

CREATE MATERIALIZED VIEW depth AS
SELECT side, SUM(qty) AS total, COUNT(*) AS levels FROM book GROUP BY side;
```

- The old version is MongoDB's pre-image, so the collection needs `changeStreamPreAndPostImages`,
  as for `document`, and must still hold the pre-image when the source reads the change (see
  `expireAfterSeconds` in the server's `changeStreamOptions`). A missing image stops the source.
- It needs `snapshot.mode=initial`: a retraction of a document the source never emitted would
  corrupt the results. The stream starts just after the copy's snapshot time
  ([Initial snapshot](#initial-snapshot)).
- Columns, keys and types follow [document replication](#document-replication): the `PRIMARY KEY`
  is the document key, non-key columns are nullable because a document may omit them, and
  `objectid.columns` and `document.json.column` apply. `change.time.column` does not apply.
- Consumers are projections, filters, `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregates (with
  `EMIT CHANGES`, or in a materialised view), and full-changelog sinks such as PostgreSQL upsert
  with `changelog.mode = 'true'` and Delta `write.mode = 'upsert'`. Windows, temporal joins and
  append-only sinks are rejected.

#### Insert streams

`insert` mode reads a collection whose documents are only inserted, such as trades, events or log
records, as an append-only stream of typed rows. Windows, joins, aggregates and append-only sinks
read it like any append-only source:

```sql
CREATE SOURCE trades (_id BIGINT NOT NULL, symbol VARCHAR, qty BIGINT, ts TIMESTAMP NOT NULL,
    WATERMARK FOR ts AS ts - INTERVAL '1' SECOND)
FROM "mongodb-cdc" ('connection.uri' = '...', 'database' = 'market', 'collection' = 'trades',
    'output.mode' = 'insert', 'snapshot.mode' = 'initial');

CREATE STREAM per_second AS
SELECT symbol, COUNT(*) AS trades FROM trades
GROUP BY symbol, TUMBLE(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE;
```

- Each inserted document becomes one row. A delete, such as a TTL expiry or a cleanup, is skipped:
  rows keep what was inserted.
- An update or replace stops the source and names the document; no row is emitted for it. Read a
  collection whose documents change with `changelog` or `document`.
- An insert event carries the inserted document, so the collection needs no pre- and post-images
  and `full.document.mode` can stay at its default. A change-stream `pipeline` is rejected: it
  could hide an update.
- Columns and types follow [document replication](#document-replication), including
  `objectid.columns` and `document.json.column`, but rows are appended, so declare no
  `PRIMARY KEY`. A `NOT NULL` column fails the batch, naming the document, when a document omits
  the field or holds `null` in it.
- `snapshot.mode=initial` copies the existing documents first, and each document is appended once
  ([Initial snapshot](#initial-snapshot)).
- `change.time.column` receives each insert's server wall time and needs `snapshot.mode=never`,
  because a copied document carries no insert time.
- At-least-once, a replay after a crash can append a document again, and its `_id` identifies
  it; [exactly-once](#delivery-recovery-and-failures) into an exactly-once sink appends each
  document once.

#### Quiet collections

A watermark on `change.time.column` moves only when a change arrives, so a window or a temporal
join over a quiet collection waits for its next write. With `change.time.idle.advance` the change
time also advances while the collection is quiet:

```sql
CREATE SOURCE trades (_id BIGINT NOT NULL, symbol VARCHAR, changed_at TIMESTAMP NOT NULL,
    WATERMARK FOR changed_at AS changed_at - INTERVAL '1' SECOND)
FROM "mongodb-cdc" ('connection.uri' = '...', 'database' = 'market', 'collection' = 'trades',
    'output.mode' = 'insert', 'change.time.column' = 'changed_at',
    'change.time.idle.advance' = 'true');
```

- With no change to read, the change stream's resume token still moves on with the server's
  cluster time: writes to other collections advance it, and on an idle deployment the server's
  periodic no-op write advances it about every 10 s. No later change has an earlier cluster time,
  so the source reports the token's second as the earliest change time to come. The watermark
  advances as a change at that time would, `WATERMARK` delay included.
- Each change's time is its wall time (`wallTime`), lifted to its cluster time's second when the
  member's clock is behind it, for example after a failover to a member whose clock is slow, so
  no change falls below a time already reported, whatever the members' clocks. A change below
  one was delivered out of cluster-time order and stops the source.
- Lifting does not order changes among themselves: after a failover, a lifted change can carry an
  earlier time than the change before it, by up to about a second where clocks agree. The
  `WATERMARK` delay must cover that, as it covers any disorder among changes.
- The watermark must be on `change.time.column`; on another column the option has no effect.
- MongoDB does not document the token format. The source reads the cluster time from tokens of
  MongoDB 6.0 to 8.0, a layout verified on replica sets and a sharded cluster; for a token it
  cannot read, it logs a warning once and the change time advances only with changes.
- It needs `change.time.column`, so `output.mode=document`, or `insert` with
  `snapshot.mode=never`. In embedded and single-node mode, set it when the source is created: a
  checkpointed pipeline refuses a changed source definition. A cluster runs it only with
  `output.mode=document` and `snapshot.mode=never` ([Cluster](#cluster)).

A timestamp held in each inserted document, such as a trade's execution time, can advance the
same way. `event.time.idle.column` names it and `event.time.idle.max.lag.ms` declares the most a
document's time trails the server's cluster time when the document is written:

```sql
CREATE SOURCE trades (_id BIGINT NOT NULL, symbol VARCHAR, ts TIMESTAMP NOT NULL,
    WATERMARK FOR ts AS ts - INTERVAL '1' SECOND)
FROM "mongodb-cdc" ('connection.uri' = '...', 'database' = 'market', 'collection' = 'trades',
    'output.mode' = 'insert', 'event.time.idle.column' = 'ts',
    'event.time.idle.max.lag.ms' = '5000');
```

- The source reports the token's second, less the lag, as the floor of the times to come. The
  watermark therefore trails the cluster time by the lag plus the `WATERMARK` delay while the
  collection is quiet.
- The lag must cover the writing client's clock offset, the delay between stamping a document
  and writing it, and the duration of a transaction that writes it: a transaction's documents
  carry its commit's cluster time.
- A document within the lag is never dropped by the floor. Once the watermark has passed a
  document's time, the document is dropped as late and counted in `events_dropped_total`; so is
  a backfill of old documents.
- `output.mode=insert` with `snapshot.mode=never` only: other modes do not drop late rows, and a
  copied document can carry any earlier time. Not with `change.time.idle.advance`. The watermark
  must be on the named column. Embedded and single-node only.
- Set both options when the source is created, with room in the lag: a checkpointed pipeline
  refuses a changed source definition, so a lag found too small cannot be raised in place, and
  documents behind it keep being dropped.

#### Initial snapshot

The server chooses a majority snapshot time *T*. The source checks the change stream can start
just after *T*, commits *T* in a checkpoint before copying anything, copies the collection in
`_id` order with `readConcern: snapshot` at *T*, then streams every change after *T*. The copy
holds every write at or before *T* and the stream every change after it, so each write arrives
once in every output mode. On a replica set the changes of one transaction share its commit time,
so a transaction is never split between the copy and the stream; on a sharded cluster the source
[skips the transactions that the copy holds](#the-copy-of-a-sharded-collection).

- A restart during the copy resumes after the last checkpointed `_id` at the same *T*. A
  restart before *T* commits copies nothing, so no partial copy can mix two snapshot times.
- The copy must finish within the server's `minSnapshotHistoryWindowInSeconds` (default 300 s)
  and the oplog must still hold *T*; otherwise the source fails and names the recovery
  action: empty the targets and restart with fresh pipeline state.
- The window runs from *T* and includes every restart and failover during the copy, so size it
  for the copy plus those. For example, on each member that serves the copy:
  `db.adminCommand({ setParameter: 1, minSnapshotHistoryWindowInSeconds: 3600 })`. A longer
  window keeps more history on the server's disk. The source logs `MongoDB CDC initial copy
  started` and `MongoDB CDC initial copy finished` with `snapshot_age_secs`, the part of the
  window used so far.
- It needs checkpointing and at-least-once or exactly-once delivery. With manual checkpoints (no
  interval), the copy starts after the first `checkpoint()` and logs that it is waiting. On a
  sharded cluster, see also [the copy there](#the-copy-of-a-sharded-collection).
- Use new or empty targets. The snapshot never truncates or deletes rows that are absent from
  the source.
- `mongodb_cdc_snapshot_in_progress` is 1 while copied documents are being emitted. Once it is
  0 the mirror is catching up on changes. It is complete as of a point in time when the sink has
  applied the changes up to that time.

#### Delivery, recovery and failures

- At-least-once. Sinks are idempotent per key or event id, so replay after a crash converges.
  Writes across MongoDB, PostgreSQL and a lakehouse are not one transaction: one target may
  briefly lead another, and a replayed history record keeps its `event_id`.
- Exactly-once in every output mode, with or without the copy, and in a cluster in the modes it
  runs ([Cluster](#cluster)), into the sinks that publish at checkpoints (Delta Lake, Iceberg
  append, Kafka with `delivery.guarantee = 'exactly_once'`, and MongoDB outside a cluster;
  [`docs/DELIVERY_GUARANTEES.md`](../../docs/DELIVERY_GUARANTEES.md) lists the pairs). A checkpoint's resume token covers exactly the changes emitted before it, so a
  restart reads every later change once and the sink publishes it once. A checkpoint can fall
  between the changes of one MongoDB transaction; the rest follow in the next one.
  - A [sharded cluster](#sharded-clusters) needs MongoDB 8.0; the source refuses to start on an
    older one.
  - [Idle event time](#quiet-collections) is covered too: a restart resumes it from the
    checkpoint's resume token, so a closed window stays closed. A document that trails by more
    than the declared `event.time.idle.max.lag.ms` may be dropped as late or kept.
  - A recovery must fall within the oplog window, the pre- and post-image retention and, during
    a copy, the snapshot history window. Outside them the source stops, as at at-least-once.
- Checkpoints store the last *emitted* resume token, never the reader's newer position, plus a
  row sequence. Idle post-batch tokens advance progress only after every earlier event.
- A saved token does not reserve oplog history. Size the oplog for the longest outage.
- Recovery checks that the deployment identity and collection UUID are unchanged, so a drop,
  rename, recreate or endpoint change cannot rebind silently. The deployment identity comes
  from `replSetGetConfig` (replica sets) or `config.version` (sharded clusters). Atlas M0/Flex
  tiers reject `replSetGetConfig` and are unsupported.
- Network errors, elections, and labelled resumable errors retry with bounded backoff; only
  stream progress resets the budget. History loss, rejected resume tokens, missing post-images,
  authorisation failures, and rejected options stop the source with a specific error. It never
  restarts from "now".
- Required privileges: `changeStream` and `find` on the collection, `listCollections` on the
  database, and `replSetGetConfig` (or read on `config.version` for sharded clusters, and on
  `config.collections` for the initial copy there).
- A sink write that exceeds `sink.write.timeout.ms` has an unknown outcome: the engine retires
  that writer and replays from the last checkpoint. Within one process the late write was
  tested not to overwrite newer values. After a crash, an at-least-once `bulkWrite` the dead process
  already sent can still complete on the server after the restarted process writes; driver
  3.x has no server-side time limit for `bulkWrite`, so only the server bounds that window.
- Events are limited to 16 MiB unsplit;
  `$changeStreamSplitLargeEvent` is not supported.

#### Sharded clusters

The source reads a sharded cluster through its mongos, in every output mode and delivery guarantee
and in a LaminarDB cluster too. List several mongos in `connection.uri`, so that the source goes on
when one is down.

- **Exactly-once needs MongoDB 8.0.** The source starts, and opens its change stream, only on a
  mongos of 8.0 or later, so upgrade every mongos first. An exactly-once stream reads the primaries
  of the shards, whatever `readPreference` the URI sets, and `loadBalanced=true` is refused.
- **Let every source checkpoint past a shard removal.** The unread changes of a removed shard go
  with it. Keep the pipeline running while you remove a shard. When `removeShard` reports
  `completed`, insert a document that passes the source's `pipeline` filter (an update would stop an
  `insert` source), and stop the pipeline only after a checkpoint has committed that change.
  - On MongoDB 8.0 a restart from a checkpoint older than the removal stops the source with an
    error, whether or not it missed a change. Rebuild the targets with fresh pipeline state.
  - On 6.0 and 7.0 such a restart can skip that shard's unread changes **without an error**, so
    the output silently lacks them. The source logs a warning about this when it starts.
- **Resharding stops the source.** `reshardCollection`, `unshardCollection` and `moveCollection`
  give the collection a new UUID. The source stops at that event in every output mode and does not
  resume from an earlier checkpoint: rebuild the targets with fresh pipeline state. Adding a
  shard, moving chunks and an election within a shard are safe.
- **A rebuild without the copy leaves out the existing documents.** With `snapshot.mode=never`,
  targets rebuilt with fresh pipeline state hold only the changes made after the source first opens
  or, for a source added to a running cluster, after the topology change was sealed.
- **A quiet shard delays changes.** A mongos returns a change only once every shard has reached its
  time, and a shard without writes reaches it at its next no-op write, every 10 s by default. If
  that is too slow, start the members of every shard and of the config server with a shorter
  interval, for example `--setParameter periodicNoopIntervalSecs=1`.
- The `PRIMARY KEY` of a `document` or `changelog` source must include the shard key. Avoid changing
  the shard key of a document. When that moves the document to another shard, it arrives as a delete
  and an insert, in either order, so an `insert` source emits the document a second time. Otherwise
  it arrives as an update, which stops a `document` or `changelog` source.
- In `history` an index change can be recorded once per shard.

##### The copy of a sharded collection

With `snapshot.mode=initial` the change stream of a sharded cluster can deliver a transaction that
the copy already holds, because each shard records its part of the commit a little later than the
transaction's commit time. After the copy the source reads the changes made meanwhile a second time,
finds those transactions and skips them in the stream. This adds some rules to those of the
[initial copy](#initial-snapshot):

- Exactly-once `history` needs pre-images on the collection
  (`changeStreamPreAndPostImages: { enabled: true }`), as `document` and `changelog` always do. At
  at-least-once `history` works without them but can repeat such a transaction. If
  `expireAfterSeconds` is set in the server's `changeStreamOptions`, make it longer than the time
  from the snapshot time to the end of the second read, restarts included.
- Each `_id` must be unique in the whole collection. MongoDB ensures this only if `_id` is the shard
  key; generated ObjectIds are unique too. The copy stops at an `_id` that two shards hold; numbers
  of equal value count as one `_id`, whatever their type. Strings that are equal only under the
  collection's collation stop it when it restarts at one of them.
- Turn balancing off for the collection while it is copied (`sh.disableBalancing("app.users")`).
  With three or more shards a chunk that moves twice loses the record of where it was at the
  snapshot time, which stops the copy. One move of each chunk is safe.
- Do not remove a shard, change the shard key, or change the collection's indexes or options during
  the copy.
- The second read also looks up documents at *T*, so `minSnapshotHistoryWindowInSeconds` must cover
  it as well as the copy, restarts included. It keeps about 40 bytes in memory for each document
  changed during the copy.
- One case remains: a transaction that wrote to several shards at the snapshot time, but left every
  document it touched as it was before, or only inserted documents and changed their shard key, is
  not found. The table or topic of an append sink then holds its changes although the copy has their
  result. A `changelog` still adds up to the collection.

#### Cluster

- One node at a time follows the change stream: the node that owns the source's home vnode.
  When it fails, a survivor resumes after the committed resume token. When the source moves at
  a rescale or a rejoin, the node giving it up stops at the handoff checkpoint and the node
  taking it resumes from there.
- Exactly-once as on one node: the cut a survivor or the next owner resumes from holds exactly
  the changes emitted before it.
- A source present when the cluster starts begins at the latest change when its first owner
  opens it. Until a checkpoint commits its position, a restart starts at the latest change again,
  as a single node does before its first checkpoint. Under exactly-once, nothing it read before
  then was published.
- With `snapshot.mode=initial` the owner copies the collection first. When it fails or the
  source moves during the copy, the next owner continues after the last checkpointed `_id` at the
  same snapshot time, and the time that takes counts towards the
  [snapshot window](#initial-snapshot).
- A source that a topology change adds to a running cluster needs `snapshot.mode=never` and
  starts at the stream position recorded when the change was sealed. That position must still be
  in the oplog when the owner opens the source. A `changelog` source always copies, so it has to
  be there when the cluster first starts.
- A failure that a restart cannot clear stops the source: a position MongoDB refuses, such as one
  the oplog no longer holds or one of a recreated or resharded collection, a copy that outlasts the
  snapshot window, or an update that `output.mode=insert` meets. Cluster recovery restores the same
  checkpoint, so the cluster keeps retrying recovery until the pipeline is reset. After a copy,
  reset it onto empty targets.
- Every output mode runs. With `output.mode=document`, an upsert source, a cluster allows only a
  temporal join's right side, with the watermark on `change.time.column`, or an interval join's
  input when its `PRIMARY KEY` holds every join column and the watermarked event-time column
  (such as a `TIMESTAMP` `_id`). With `snapshot.mode=never` a document joins only once a change
  after the source's start emits it.
- [`change.time.idle.advance`](#quiet-collections) needs `output.mode=document` with
  `snapshot.mode=never`: the node that follows the change stream reports the time.
  `event.time.idle.column` and the MongoDB sink's `write.mode=cdc_replay` are rejected in a
  cluster.

### PostgreSQL CDC

`postgres-cdc` reads one table through PostgreSQL logical replication (`pgoutput`) and delivers
typed rows straight to sinks or to retractable SQL: PostgreSQL → LaminarDB → destinations, with
no broker or Debezium in between. It runs in embedded and single-node server mode; in cluster
mode it runs on one node at a time (see [Cluster](#postgresql-cdc-in-a-cluster)).

New to it? [Try it locally](#try-postgresql-cdc-locally) first.

| `output.mode` | Rows | Contract | Consumers |
|---|---|---|---|
| `upsert` (default) | Current row per primary key; delete → key-only tombstone; a primary-key change → tombstone for the old key, then the new row | Keyed upsert | A keyed sink reading the source directly, tested with the PostgreSQL upsert sink (`changelog.mode = 'true'`); the right side of a temporal join, with a watermark on [`change.time.column`](#change-time-and-temporal-joins). Streams over it are rejected |
| `changelog` | Z-set with a trailing `__weight BIGINT NOT NULL`: insert `+1`, delete `−1`, update `−1` old row then `+1` new row | Full changelog | A PostgreSQL upsert sink with `changelog.mode`, directly or through projections, filters, and non-windowed `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregates with `EMIT CHANGES`; windows, temporal joins and append-only sinks are rejected. Needs `snapshot.mode=initial` |

`snapshot.mode=initial` (default) copies the table, then streams every later change.
`snapshot.mode=never` streams only changes committed after the source creates its slot.

#### Try PostgreSQL CDC locally

You need Docker, a Rust toolchain and a checkout of the repository; run the commands from its
root. These steps mirror a table and maintain totals over it, writing both back into the same
PostgreSQL server.

1. Start PostgreSQL 17 with logical replication turned on. It listens on `127.0.0.1:15532`
   (user `laminar`, password `laminar-test-secret`, database `cdc`):

   ```bash
   docker compose -f tests/docker/postgres-cdc-compose.yml up -d --wait postgres-17
   ```

2. Create the table and a publication for it. `REPLICA IDENTITY FULL` makes PostgreSQL send the
   whole old row with every update and delete:

   ```bash
   docker exec laminardb-pg-cdc-17 psql -U laminar -d cdc -c "
     CREATE TABLE orders (id bigint PRIMARY KEY, status text NOT NULL, qty integer);
     ALTER TABLE orders REPLICA IDENTITY FULL;
     CREATE PUBLICATION orders_pub FOR TABLE orders;
     INSERT INTO orders VALUES (1, 'OPEN', 100), (2, 'OPEN', 40), (3, 'CLOSED', 7);"
   ```

3. Save this as `laminardb.toml`. The first source mirrors the table; the second reads it as a
   changelog so that the totals stay exact as rows change or disappear:

   ```toml
   sql = '''
   CREATE SOURCE orders (
       id BIGINT NOT NULL, status VARCHAR, qty INT, PRIMARY KEY (id)
   ) FROM "postgres-cdc" (
       'host' = '127.0.0.1', 'port' = '15532', 'database' = 'cdc',
       'username' = 'laminar', 'password' = '$${PG_PASSWORD}', 'ssl.mode' = 'disable',
       'publication' = 'orders_pub', 'slot.name' = 'laminar_orders', 'table' = 'public.orders'
   );

   CREATE SOURCE order_changes (
       id BIGINT NOT NULL, status VARCHAR NOT NULL, qty INT, __weight BIGINT NOT NULL,
       PRIMARY KEY (id)
   ) FROM "postgres-cdc" (
       'host' = '127.0.0.1', 'port' = '15532', 'database' = 'cdc',
       'username' = 'laminar', 'password' = '$${PG_PASSWORD}', 'ssl.mode' = 'disable',
       'publication' = 'orders_pub', 'slot.name' = 'laminar_order_changes',
       'table' = 'public.orders', 'output.mode' = 'changelog'
   );

   CREATE STREAM status_totals AS
       SELECT status, SUM(qty) AS total, COUNT(*) AS orders
       FROM order_changes GROUP BY status EMIT CHANGES;

   CREATE SINK orders_copy FROM orders INTO "postgres-sink" (
       'hostname' = '127.0.0.1', 'port' = '15532', 'database' = 'cdc',
       'username' = 'laminar', 'password' = '$${PG_PASSWORD}', 'ssl.mode' = 'disable',
       'table.name' = 'orders_copy', 'auto.create.table' = 'true',
       'write.mode' = 'upsert', 'primary.key' = 'id', 'changelog.mode' = 'true'
   );

   CREATE SINK status_totals_pg FROM status_totals INTO "postgres-sink" (
       'hostname' = '127.0.0.1', 'port' = '15532', 'database' = 'cdc',
       'username' = 'laminar', 'password' = '$${PG_PASSWORD}', 'ssl.mode' = 'disable',
       'table.name' = 'status_totals', 'auto.create.table' = 'true',
       'write.mode' = 'upsert', 'primary.key' = 'status', 'changelog.mode' = 'true'
   );
   '''

   [server]
   bind = "127.0.0.1:8080"
   delivery = "at_least_once"

   [checkpoint]
   url = "file:///tmp/laminardb-pg-cdc"
   interval = "1s"
   ```

   `$${PG_PASSWORD}` reaches the SQL as `${PG_PASSWORD}`, which LaminarDB reads from the
   environment. Each source creates its replication slot once its first checkpoint commits,
   named after its `slot.name` prefix, such as `laminar_orders_3f9a0c27d1e4b856`.

4. Start the server. The first build takes a few minutes:

   ```bash
   PG_PASSWORD=laminar-test-secret cargo run --release -p laminar-server --bin laminardb -- \
     --config laminardb.toml
   ```

5. In another terminal, change some rows, then look at the results:

   ```bash
   docker exec laminardb-pg-cdc-17 psql -U laminar -d cdc -c "
     UPDATE orders SET qty = 120 WHERE id = 1;
     UPDATE orders SET status = 'CLOSED' WHERE id = 2;
     UPDATE orders SET id = 4 WHERE id = 3;
     DELETE FROM orders WHERE id = 1;"

   docker exec laminardb-pg-cdc-17 psql -U laminar -d cdc \
     -c 'SELECT * FROM orders_copy ORDER BY id' -c 'SELECT * FROM status_totals ORDER BY status'
   ```

   `orders_copy` now holds orders 2 and 4, and `status_totals` has one row: `CLOSED`, total 47,
   2 orders. Order 1 went from 100 to 120 and was then deleted, so it counts nowhere.

Restart the server and it carries on from its last checkpoint. To start from scratch, stop it,
drop the slots
(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name ~ '^laminar_(orders|order_changes)_[0-9a-f]{16}$' AND NOT active`),
delete `/tmp/laminardb-pg-cdc`, and empty the target tables.

#### Setup

PostgreSQL 17 or newer with `wal_level = logical` (tested with 17 and 18). Prepare the table,
publication and role once; LaminarDB creates and owns the replication slots (see
[Slots](#slots)):

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
CREATE ROLE laminar LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders TO laminar;
```

The source also calls `pg_catalog.pg_control_system()` and `pg_catalog.pg_control_checkpoint()`
to bind its checkpoints to one physical cluster and WAL timeline. If the server denies the role
either function, the source fails with an error asking you to grant the role `pg_monitor` or
`EXECUTE` on both functions.

Startup fails before it creates a slot unless:

- the publication is `FOR TABLE` exactly this one table, publishes all of `insert, update,
  delete, truncate` (the default), and has no row filter;
- the table is an ordinary table (not partitioned, a view or a foreign table) with a primary key
  and `REPLICA IDENTITY FULL`, so updates and deletes carry the complete old row and unchanged
  TOAST values can be restored;
- the primary key is not `DEFERRABLE`. A deferred key lets one transaction such as
  `UPDATE t SET id = id + 1` move a key value between rows, so a row can arrive before the delete
  of the row that held its key, and a consumer applying changes by key would then delete it;
- the declared `PRIMARY KEY` equals the table's primary key, every declared column exists with a
  supported type, and a column declared `NOT NULL` is `NOT NULL` in PostgreSQL. Declared columns
  may be a subset of the table's columns;
- with `snapshot.mode=initial`, the role can `SELECT` every declared column and row-level
  security does not apply to its reads of the table. Logical replication ignores row-level security, so a filtered copy would miss rows the
  stream later updates. Use a role with `BYPASSRLS`, or the table owner without
  `FORCE ROW LEVEL SECURITY`;
- with `snapshot.mode=initial`, the server is a primary, not a standby, and the primary-key
  columns use deterministic collations, their own collation in the index, and default operator
  classes (see [Initial snapshot](#initial-snapshot)).

```sql
CREATE SOURCE orders (
    id BIGINT NOT NULL, status VARCHAR, amount DECIMAL(12,2), updated_at TIMESTAMP,
    PRIMARY KEY (id)
) FROM "postgres-cdc" (
    'host' = 'pg', 'port' = '5432', 'database' = 'shop',
    'username' = 'laminar', 'password' = '${PG_PASSWORD}', 'ssl.mode' = 'verify-full',
    'publication' = 'orders_pub', 'slot.name' = 'laminar_orders', 'table' = 'public.orders'
);

CREATE SINK orders_mirror FROM orders INTO "postgres-sink" (
    'hostname' = 'replica', 'port' = '5432', 'database' = 'mirror',
    'username' = 'laminar', 'password' = '${MIRROR_PASSWORD}', 'table.name' = 'orders',
    'write.mode' = 'upsert', 'primary.key' = 'id', 'changelog.mode' = 'true',
    'auto.create.table' = 'true'
);
```

Run with at-least-once delivery and checkpointing enabled. Secrets must be `${VAR}` references;
in a server TOML `sql` block write `$${VAR}`.

| Property | Default | Meaning |
|---|---|---|
| `host`, `port`, `database` | required, `5432`, required | Server and database |
| `username`, `password` | `postgres`, none | Role with `REPLICATION` and `SELECT` on the table that can execute `pg_control_system()` and `pg_control_checkpoint()` (if the server denies them, grant `pg_monitor` or `EXECUTE` on both) |
| `ssl.mode`, `ssl.ca.cert.path` | `verify-full`, bundled public CA roots | `verify-full` or `disable` |
| `publication`, `slot.name`, `table` | required | `slot.name` is a prefix of at most 46 bytes of lower-case letters, digits and `_` (see [Slots](#slots)); `table` is `schema.table` |
| `snapshot.mode` | `initial` | `initial` or `never` |
| `output.mode` | `upsert` | `upsert` or `changelog` |
| `change.time.column` | none | A declared non-key `TIMESTAMP NOT NULL` column, not a table column, that receives each change's commit time (see [Change time](#change-time-and-temporal-joins)); needs `snapshot.mode=never` |
| `max.buffered.bytes` | `268435456` (256 MiB) | All source memory for raw WAL, decoded transactions and Arrow building; 1 MiB to 4 GiB |

Removed keys (`table.include`, `table.exclude`, `start.lsn`, `max.buffered.events`,
`max.poll.records`, `poll.timeout.ms`, …) are rejected with the reason.

#### Slots

A new source picks a random 16-hex-digit claim id and records it in a checkpoint before it
touches PostgreSQL. After that checkpoint commits, it creates the slot `<slot.name>_<claim id>`,
for example `laminar_orders_3f9a0c27d1e4b856`. A slot name is never reused. Logs, errors and
reset instructions name the exact slot.

- The source reads nothing until its claim commits, and emits no row until the next checkpoint,
  which names the new slot, commits too. Rows therefore start flowing about two checkpoint
  intervals after the source starts, in both snapshot modes. With a manual checkpoint schedule
  the slot is created after the first `checkpoint()` and rows flow after the second.
- Creating a logical slot waits for every running transaction that has written something. The
  wait has no deadline. Every 30 seconds the source logs a warning that names those sessions and
  any prepared transactions.
- A restart uses only the slot its committed checkpoint names. The slot must be a logical
  `pgoutput` slot of this database, not temporary, two-phase, failover or synced, not
  invalidated, and must not have lost WAL. A session of the same claim left over from an earlier
  run (`application_name` `laminar:<claim id>:…`) is ended first. A slot held by any other
  session fails the start with a retryable error that names its pid, `application_name` and
  client address.
- A restart from a committed claim whose slot already exists adopts that slot from its
  consistent point, in both snapshot modes. With `snapshot.mode=initial` the source also creates
  a temporary slot `laminar_probe_<claim id>_<…>` to learn which transactions the copy must
  include; PostgreSQL drops it when that session ends a moment later. Like any slot creation, it
  waits for running transactions that have written something.
- Other slots under the prefix are reported and never dropped. Each inactive one is logged with
  the WAL it retains and the statement that drops it, and counted in
  `postgres_cdc_orphaned_slots`. Give every source its own prefix: an inactive slot of another
  source under the same prefix looks like an orphan. Drop orphans once no pipeline restores from
  a checkpoint that names them:

  ```sql
  SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
  WHERE slot_name ~ '^<prefix>_[0-9a-f]{16}$' AND NOT active;
  ```

#### Types

| PostgreSQL | Declare as |
|---|---|
| `bool` | `BOOLEAN` |
| `int2` / `int4` / `int8` | `SMALLINT` / `INT` / `BIGINT` |
| `float4` / `float8` | `REAL` / `DOUBLE`; NaN and infinities are kept |
| `numeric(p,s)` with `p ≤ 38`, `s ≥ 0` | `DECIMAL(p,s)`, exact. Unconstrained `numeric`, NaN and infinities are rejected |
| `text`, `varchar`, `char`, `name`, `json`, `jsonb`, `uuid` | `VARCHAR`; JSON as PostgreSQL prints it |
| `bytea` | `BYTEA` |
| `date`, `time` | `DATE`, `TIME` (microseconds) |
| `timestamp`, `timestamptz` | `TIMESTAMP` (microseconds; `timestamptz` as UTC) |

Other types, arrays, and mismatched declarations fail at startup; an `infinity` date or
timestamp fails the source. Snapshot and replication sessions pin `DateStyle`, `TimeZone=UTC`,
`extra_float_digits` and `bytea_output`, so a value decodes the same from either path.

#### Row semantics

- Rows arrive in commit order, one whole transaction at a time; a rolled-back transaction emits
  nothing. Repeated changes to one key in a transaction are all delivered, in order.
- `upsert` deletes carry only the key, so non-key columns must be nullable, except the
  change-time column.
- An unchanged TOAST value in an update is restored from the full old row.
- `TRUNCATE` stops the source: it has no row images to apply. Reset as described below.
- A change to the table's columns, types or replica identity stops the source at the first row
  change after it. The publication and slot are rechecked, and orphaned slots reported, as
  checkpoints commit, at most every 30 seconds; that check is best-effort, so restrict who can
  alter them.

#### Change time and temporal joins

`change.time.column` names a declared non-key `TIMESTAMP NOT NULL` column that the table does not
have. Every row receives its transaction's commit time, truncated to the millisecond, deletes
included; a replay rebuilds the same value. With a watermark on it, an `upsert` source can be the
right side of a temporal join (`FOR SYSTEM_TIME AS OF`), which needs a non-null event time on
every version:

```sql
CREATE SOURCE rates (id BIGINT NOT NULL, rate BIGINT, changed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (id), WATERMARK FOR changed_at AS changed_at - INTERVAL '1' SECOND)
FROM "postgres-cdc" ('host' = '...', 'database' = 'app', 'publication' = 'rates_pub',
    'slot.name' = 'laminar_rates', 'table' = 'public.rates', 'snapshot.mode' = 'never',
    'change.time.column' = 'changed_at');
```

It needs `snapshot.mode=never`, so only rows changed after the source started have a version. A
table's own timestamp column does not work as the time: a delete carries only the key, and
PostgreSQL keeps microseconds, which a temporal join refuses. The commit time is the server's
clock, so a probe's time must come from comparable clocks.

#### Initial snapshot

The source streams from the slot's consistent point and, at the same time, copies the table in
primary-key chunks. Each row reaches the target once as copied state, followed by every change
committed after it was copied: no gap and no overlap.

- Each chunk is one short `REPEATABLE READ, READ ONLY` transaction. It takes an `ACCESS SHARE`
  lock on the table, reads its snapshot and WAL position, reads the next primary-key range (sized
  from `max.buffered.bytes`, at most 65,536 rows), and writes an empty logical-decoding message.
  The message lets the stream confirm it has passed that position even when nothing else is
  written. No transaction stays open between chunks, so vacuum is not held back. A DDL
  statement that needs a stronger lock waits for at most one chunk. A chunk transaction waits at
  most 5 s for its lock, each statement in it runs for at most 20 s, and an attempt that takes
  longer than 30 s is abandoned and retried on a new session. One poll can still take up to
  60 s against a slow server, so keep the checkpoint timeout above that while a copy runs (the
  default is 120 s): a poll that exceeds it fails the source, and the restart resumes the copy
  as described below.
- A chunk is emitted once the stream has passed the position it was read at, in batches of the
  pipeline's poll size, so a chunk of wide rows still fits a sink's input limit. Changes its
  snapshot missed are merged into it first. A change is matched to a chunk by transaction
  visibility, not by WAL position. A transaction that has committed but is not yet visible to
  new snapshots, such as one waiting for a synchronous standby, pauses copying until it becomes
  visible; streaming continues meanwhile. After 30 seconds the source logs the sessions it waits
  for and their wait events.
- No row is copied until a checkpoint naming the new slot commits, about one checkpoint interval
  after the slot is created.
- Checkpoints keep committing during the copy and confirm the slot's position, so PostgreSQL
  releases WAL while the table is copied. The source also checks the slot's `wal_status` every 10
  seconds and fails if `max_slot_wal_keep_size` removed WAL it needs.
- A change to the table's columns, types, replica identity or primary key during the copy stops
  the source before the next chunk is read. A table rewrite is not visible consistently to a
  snapshot taken across it.
- A restart inside the copy resumes it from the last checkpoint. In `upsert` mode deletes are
  always forwarded during the copy, so rows the target received before the restart are
  corrected. In `changelog` mode it resumes unless a sink that applies changes by key reads the
  source at at-least-once (see [Delivery, recovery and
  resources](#delivery-recovery-and-resources)); then the restart fails closed and names the
  reset.
- The copy needs a primary server, because it reads WAL insert positions. Primary-key columns
  must use deterministic collations, the column's own collation in the index, and the default
  operator class: keys are compared on the server in the index's order, and equal keys must be
  equal texts. These are checked at startup, before any slot exists.
- Throughput: on the workstation of the latency figures below, 1,000,000 narrow rows were copied
  into a PostgreSQL mirror on the same server in 4.9–6.1 s (17 chunks, about 165,000–200,000
  rows/s), with or without concurrent writes, and 5,000,000 rows in 27.5 s; 100,000 rows of
  4 KiB took about 4.5 s. A chunk waited about 10 ms (median) for the stream to pass its
  position; the slowest waited up to 2 s, about as long as the slowest checkpoint. During the
  5,000,000-row copy the slot's confirmed position advanced 11 times, and the slot retained at
  most 190 MiB of the 937 MiB of WAL written meanwhile.

#### Delivery, recovery and resources

- At-least-once. The slot's confirmed position advances only after a checkpoint commits (sinks
  flushed, manifest persisted), so PostgreSQL keeps WAL for every row still in the pipeline.
  After a crash the source replays from the last committed position. Keyed sinks converge, and
  aggregates restore their state from the same checkpoint, so replayed changes are not counted
  twice. Exactly-once is not available.
- A checkpoint records the server's system identifier and timeline, the database, publication,
  table and exact slot. Resuming against another server, a promoted replica, or a changed
  publication fails closed.
- A lost replication connection, or another recoverable fault, restarts the pipeline in process
  when supervision is on (the server default; `LaminarDB::enable_supervision()` when embedded):
  the source reattaches to its slot at the last committed position. A restart before the first
  checkpoint commits makes a new claim. A restart after the claim commits but before a checkpoint
  naming the slot commits has emitted nothing, so it creates the claimed slot or adopts it from
  its consistent point; neither needs a reset. A restart inside the initial snapshot resumes the
  copy from the last checkpoint, which stands only between chunks: a checkpoint waits until the
  chunk being emitted is complete.
- In `changelog` mode a restart inside the copy resumes only when no at-least-once sink that
  applies changes by key reads the source, directly or through streams: a PostgreSQL upsert sink,
  a Kafka `envelope = 'upsert'` sink, a MongoDB or Delta upsert sink, or a sink without a
  connector, which hands rows to the application. A stream on the way whose SQL cannot be parsed
  counts as such a path, because its inputs are unknown. The resumed copy reads its next chunks
  at a newer snapshot, so such a sink could keep a row the failed attempt copied and that was
  deleted before the copy reached it again; with one, the restart fails closed and asks for the
  reset. A move to another cluster node at a committed handoff always resumes: the previous owner
  wrote nothing after the handoff cut. Aggregates, views and exactly-once sinks restart from the
  checkpoint, so they hold each row once. A Delta `append` sink at at-least-once can keep a change the failed
  attempt wrote without its retraction, as any at-least-once replay into it can.
- The PostgreSQL sink paces itself by how fast the target applied its recent statements. It
  flushes before the next batch would make a flush take more than half of `statement.timeout.ms`
  (30 s by default), and splits a flush into statements of about a quarter of it inside one
  target transaction, so a slow target receives more, smaller transactions instead of a
  statement that times out. A batch is never split, and read directly from the source a batch
  holds whole transactions, so one source transaction must apply within the sink's write
  deadline (`statement.timeout.ms` plus 5 s; twice `statement.timeout.ms` plus 5 s with
  `changelog.mode`) and the checkpoint timeout (120 s by default). The PostgreSQL sink does not
  accept `sink.write.timeout.ms`. A larger transaction faults the pipeline on every attempt:
  raise those limits, or speed up the target.
- Retained WAL grows while the pipeline is stopped or slow. Set `max_slot_wal_keep_size` and
  watch `postgres_cdc_replication_lag_bytes`; a slot that has lost WAL cannot resume. An idle
  captured table does not hold back WAL written by other tables: once every received change has
  been emitted, the source position follows the server's keepalives, and the next committed
  checkpoint confirms it.
- `max.buffered.bytes` bounds the source in three equal stages: raw WAL, decoded transactions and
  Arrow building. One transaction's decoded rows must fit in the decoded stage, a third of
  `max.buffered.bytes` less the table's relation metadata; a larger transaction fails the source
  with a message naming the limit. While downstream is slow the source stops reading WAL but
  still reports committed progress to the server.
- Reset, when an error asks for it: stop the pipeline, run the
  `SELECT pg_drop_replication_slot('<slot>')` the error names (or the prefix query under
  [Slots](#slots)), delete the pipeline's checkpoints, empty the targets, and start again.
- Latency: rows reach the PostgreSQL sink mostly on its own flush schedule
  (`flush.interval.ms`, default 250 ms) rather than at checkpoints. On one Windows 11 workstation
  (release build, PostgreSQL 17 in Docker, sink in the same server), once the source streamed,
  single-row commits reached the target in 120–128 ms p50 and under 270 ms p99 with 1 s
  checkpoints, and 81–84 ms p50 with 100 ms checkpoints; stream subscribers saw them in 8–13 ms
  p50 and 28–36 ms p99. A 200,000-row transaction arrived 2.3 s after commit (about 89,000
  rows/s), and 200,000 rows written while stopped were caught up 1.7 s after a restart. A new
  source streamed 2.6 s after it started with 1 s checkpoints and 0.6–0.8 s with 100 ms
  checkpoints (see [Slots](#slots)); rows committed before that arrive with the initial copy.
  Rerun the ignored `latency` tests in `crates/laminar-db/tests/postgres_cdc_e2e.rs` on your own
  hardware before relying on a number.
- Metrics: `postgres_cdc_events_received_total`, `postgres_cdc_inserts_total`,
  `postgres_cdc_updates_total`, `postgres_cdc_deletes_total`, `postgres_cdc_transactions_total`,
  `postgres_cdc_snapshot_rows_total`, `postgres_cdc_bytes_received_total`,
  `postgres_cdc_batches_produced_total`, `postgres_cdc_confirmed_flush_lsn`,
  `postgres_cdc_replication_lag_bytes`, `postgres_cdc_orphaned_slots`.

#### PostgreSQL CDC in a cluster

- Both output modes, with or without the initial copy, run at-least-once on one node at a time:
  the node that owns the source's home vnode. When it fails, a survivor resumes from the
  committed slot position, inside the copy too, unless a `changelog` copy feeds an at-least-once
  sink that applies changes by key (then it fails closed; see below). When the source moves at a
  rescale or a rejoin, the node giving it up reads to the end of the chunk it is emitting, stops
  at the handoff checkpoint, and the node taking it resumes there. A changelog must reach each group in log
  order, so one node reads it; the aggregates and views over it spread across every node by
  their keys.
- The slot allows one session at a time. A node ends a session of its own claim left by another
  node only once that node is fenced: it gave the source up at a committed handoff, or recovery
  proved its process lease expired. A node checks its own process lease just before it opens a
  session, creates the slot or ends a session, so a paused node does not take the slot back when
  it resumes. The check is not atomic with the call: a process that stalls between the two can
  still make that one call after its lease expired, before it exits fenced.
- In a cluster an upsert source may only be a temporal join's right side, with the watermark on
  `change.time.column` (so without the copy), or an interval join's input when its `PRIMARY KEY`
  holds every join column and the watermarked event-time column.
- In a cluster a changelog source's consumers are aggregates, materialised views, Delta `append`
  sinks on object storage, which keep `__weight`, and PostgreSQL or MongoDB upsert sinks on input
  [placed by their key](#keyed-sinks-in-a-cluster). Under such an upsert sink a crash inside the
  copy fails closed, as on one node; a handoff to another node resumes it.
- A source without the copy that a topology change adds to a running cluster starts from a claim
  recorded when the change was sealed; its first owner creates the slot. Adding a source that
  copies to a running cluster is rejected.
- Exactly-once is rejected in a cluster.

#### Unique constraints on the target

A primary-key change, or a unique value moving from one row to another, reaches the sink as a
delete and an insert in the same epoch. The PostgreSQL sink applies each epoch in one transaction
with `SET CONSTRAINTS ALL DEFERRED`, so other unique constraints on the target must be
`DEFERRABLE`. Changelog upsert sinks reject non-deferrable unique or exclusion constraints and
plain unique indexes at startup, and in a cluster reject every unique or exclusion constraint
other than the primary key ([keyed sinks in a cluster](#keyed-sinks-in-a-cluster)).

### Recovery and native client APIs

The engine admits source and sink compositions through their typed contracts. Connectors
use their client libraries for fetching, acknowledgements, retries, transactions and storage
I/O. A library capability becomes a delivery guarantee only when the connector implements
the corresponding checkpoint and recovery protocol.

Kafka input uses librdkafka partition offsets, assignment, seek, pause/resume and broker
commits. Broker commits use the engine's durable checkpoint positions; automatic commits
cannot advance recovery authority. Kafka preserves partition order. It provides neither a
cross-partition replay order nor fixed poll batches. Stateful process replay rejects that
missing order contract in embedded, single-node and cluster modes. Best-effort process execution
remains available locally. There is no Kafka `replay.order` setting.

Delta uses delta-rs writers, log-store APIs and application transactions; Iceberg uses native
writers and catalogue transactions. Their storage libraries handle the configured object store.
The engine coordinates staged output with source positions and managed state. Provider wiring
alone does not certify that complete recovery protocol. See the
[object-store support matrix](../../docs/cloud-object-store-support.md) for current admission
and qualification evidence.

Latency depends on native fetch/write batching, queue bounds, acknowledgements, checkpoint
frequency and provider calls. Connector I/O runs outside the compute runtime. Delivery
admission does not establish a latency measurement.

### Kafka

Client: rust-rdkafka 0.39.0 over librdkafka 2.16.0 (a vendored `rdkafka-sys` with regenerated
bindings, static CMake build; see `vendor/rdkafka-sys/VENDORED.md`). That fork applies to
workspace builds, including the server binary and release artefacts; an application that
depends on the published crates resolves `rdkafka-sys` with librdkafka 2.12.1 unless it adds
the same patch. The table records what this tree implements; "rejected" means startup fails
before connector I/O with the stated reason.

| Capability | Embedded / single-node | Cluster |
|---|---|---|
| Source, append event log, at-least-once | Implemented; a compacted topic (`cleanup.policy` includes `compact`) is rejected under a guarantee | Implemented (engine-assigned partitions per vnode) |
| Source as exactly-once input | Implemented (exact-certified, `read_committed` required) | Implemented with a certified exactly-once sink |
| Source, Debezium envelope (keyed upsert by `PRIMARY KEY`) | Temporal-join right side, bounded interval join, direct keyed sinks | Rejected outside the admitted join routes |
| Source, Kafka table (key + value = upsert, key + null = delete) | Not implemented | Not implemented |
| Source, regex subscription or partition/topic additions under a guarantee | Rejected | Rejected |
| Sink, append, at-least-once | Implemented | Implemented (independent writers) |
| Sink, upsert (compacted topic), at-least-once | Implemented (one writer) | Implemented on [input placed by its key](#keyed-sinks-in-a-cluster): one transactional producer per process, fenced by the leader before a successor writes a failed process's keys |
| Sink, exactly-once (append and upsert) | Implemented: checkpoint-staged output published by one fenced transactional committer | Implemented with `partition.count` set: every node stages its rows and the leader publishes every node's rows for a checkpoint in one fenced transaction ([cluster](#exactly-once-in-a-cluster)) |
| Sink, upsert under exactly-once | Implemented (any participant may stage; only the fenced committer writes) | Implemented on [input placed by its key](#keyed-sinks-in-a-cluster); no per-process writer |

Remaining known gaps, tracked until fixed: OAUTHBEARER has no token provider (rejected); GSSAPI
works only where librdkafka reports `sasl_gssapi` (the Windows build uses SSPI; Linux builds do
not include Cyrus SASL); snappy is not built on Windows; zstd requires the `kafka-zstd` feature.

#### Client configuration

Every option the connector sets has a typed option. A `kafka.*` passthrough property that sets one
of them, or a librdkafka alias of one (`linger.ms`/`queue.buffering.max.ms`,
`acks`/`request.required.acks`, ...), or a protected property (credentials, TLS, idempotence,
transactions, `isolation.level`, `group.protocol`, offset storage) fails validation. SASL
mechanisms, TLS and compression codecs are checked against librdkafka's `builtin.features`
before a client is created. Sources and sinks log their effective configuration with secrets
replaced by `***`.

`latency.profile` supplies batching defaults beneath explicit options; it never changes acks,
idempotence, isolation or the delivery guarantee:

| Profile | Source `max.poll.records` / `fetch.min.bytes` / `fetch.max.wait.ms` | Sink `linger.ms` / `batch.size` / `compression.type` |
|---|---|---|
| `low_latency` | 256 / 1 / 10 | 0 / 16384 / none |
| `balanced` (default) | 1000 / librdkafka default (1) / librdkafka default (500) | 5 / 16384 / none |
| `throughput` | 8192 / 65536 / 100 | 50 / 1048576 / lz4 |

`group.protocol = consumer` selects KIP-848 and rejects the classic `session.timeout.ms`,
`heartbeat.interval.ms` and `partition.assignment.strategy`. Guaranteed delivery assigns partitions
manually, so the group protocol and static membership affect only best-effort subscriptions and
advisory offset commits; guaranteed delivery rejects `group.instance.id`.

Under at-least-once or exactly-once a source needs a start that recovery can repeat: set
`startup.mode = 'earliest'`, `startup.specific.offsets` or `startup.timestamp.ms`. A cluster
refuses the offset and timestamp keys, so use `earliest` there. The default
`group-offsets` is rejected, because another group member can move that cursor, and `latest` is
rejected until the source has a checkpointed position.

#### Source records

- `metadata.columns` appends typed columns after the value columns, in this order: `_key`
  (nullable Binary), `_topic`, `_partition`, `_offset`, `_timestamp` (nullable ms timestamp),
  `_timestamp_type` (`create_time`, `log_append_time`, `not_available`) and `_headers`
  (`List<Struct<key Utf8, value nullable Binary>>`, in record order with duplicates). A value
  field with one of those names is rejected. Keys and headers are copied only when selected.
- A record with a NULL value produces no row in an append or Debezium source (for Debezium it is
  the tombstone that follows a delete, which the `d` event already applied) and still advances
  the cursor; a poll of only such records emits a zero-row batch that carries the cursor.
- A record larger than `record.max.bytes` (value bytes, plus key bytes when `_key` is selected;
  default 16 MiB) or with a non-UTF-8 header name cannot become a row. It fails a guaranteed source
  at that offset and is skipped, with its offset, by a best-effort one, like an undecodable record.
- Retention: a guaranteed append source checks each subscribed topic's `cleanup.policy` at
  startup and rejects `compact`, which can delete records inside a checkpoint's replay range
  (read with DescribeConfigs; when that is denied or unanswered the source starts and logs a
  warning). A Debezium source reads compacted topics: its keyed state converges on the newest
  record per key. Records that `retention.ms` or `retention.bytes` remove before a restart cannot
  be replayed; the source then fails at startup instead of skipping them.
- Avro writer schemas: with a Schema Registry, at most 64 writer schemas are registered at once;
  the least recently used one that the current poll does not need is evicted and fetched again
  when it reappears. A single poll needing more than 64 fails with a `max.poll.records` hint.
  Registry TLS uses the default trust roots unless `schema.registry.ssl.ca.location` is set, and a
  client certificate (`schema.registry.ssl.certificate.location` plus `.key.location`) applies in
  both cases.
- Memory: the reader queue holds at most `reader.channel.capacity` records and
  `reader.channel.max.bytes` connector-owned bytes (default 64 MiB); a poll stages at most
  `max.poll.records` records and `max.poll.bytes` bytes (default 16 MiB, at least one record).
  librdkafka's own prefetch is bounded per partition by `queued.max.messages.kbytes` (16 MiB),
  which it may overshoot by one fetch response (`fetch.message.max.bytes`), or by a single larger
  message up to `receive.message.max.bytes`.

#### Sink keys and partitions

`key.column` names one column, or several with `key.format = 'json'`. `key.format` decides the
key bytes:

| `key.format` | Key bytes | Column types |
|---|---|---|
| `native` (default) | UTF-8 for strings, raw bytes for binary (Java `StringSerializer`/`ByteArraySerializer`) | Utf8, LargeUtf8, Utf8View, Binary, LargeBinary, BinaryView, FixedSizeBinary |
| `kafka` | `native` plus big-endian `Short`/`Integer`/`Long`/`Float`/`Double` serialiser bytes | adds Int16, Int32, Int64, Float32, Float64 |
| `text` | The SQL text rendering of the value | any single column |
| `json` | A JSON object of the key columns, NULLs written explicitly | any; never a NULL key |

A SQL NULL key is a record without a key, distinct from an empty key. Keyed records are routed
with Kafka's Java partitioner, `toPositive(murmur2(key)) % partitions`, checked against Java
reference vectors; records without a key rotate partitions once per written batch. Every record
carries an explicit partition, and records within a partition keep their write order; there is no
order across partitions.

`partition.count` pins the partition count keys are hashed over. Opening fails if the topic has
fewer partitions; added partitions receive no keyed records, so existing keys keep their
partition. `envelope = 'upsert'` requires `partition.count` and the `key-hash` partitioner (the
`round-robin` and `sticky` strategies ignore the key), and rejects NULL merge keys before
producing a batch. Without a pin, an append sink hashes over the count it observed at open, so
partitions added before a restart move keys from then on.

#### Exactly-once sink protocol

librdkafka (2.16.0 included) cannot resume another producer's open transaction (no KIP-939), so an epoch's
output must be recoverable without the process that buffered it. The sink stages it in the
checkpoint itself and publishes it only after the engine's durable Commit decision:

1. During epoch `N`, `write_batch` serialises and routes each record (explicit partition, key,
   value, headers) into a bounded in-memory epoch buffer. No broker I/O.
2. `pre_commit(N)` returns the compressed buffer as the phase-one descriptor. The engine
   persists it in the checkpoint manifest with source positions and operator state, publishes
   the committed index and records Commit.
3. The designated committer (the single process in embedded/single-node mode, the leader in
   cluster mode, or whichever process recovers) owns one transactional producer whose
   `transactional.id` is derived from the deployment-scoped commit namespace (pipeline identity,
   deployment UUID, sink id). Every committer of that sink uses the same id, so
   `init_transactions` fences the predecessor and resolves its open transaction.
4. The committer reads the sink's cursor marker from the compacted commit topic under
   `read_committed`. If it already shows checkpoint `N`, the commit is done. Otherwise one
   transaction produces every participant's staged records in participant and record order
   plus the marker `{checkpoint, fencing token, batch fingerprint}`, then commits.
5. Source acknowledgements and advisory broker offset commits follow the engine's committed
   checkpoint; they are never recovery authority.

| Failure point | What is durable | Recovery |
|---|---|---|
| Before `pre_commit` returns | Nothing for `N` | Restore `N-1`, replay input; nothing external |
| After `pre_commit`, before Commit | Possibly a manifest, no Commit | Abort `N`, replay; nothing external |
| After Commit, before publication | Checkpoint `N` with staged output | Fence, cursor shows `N-1`, publish `N` |
| Mid-transaction (partial produce) | Open transaction | Successor `init_transactions` aborts it; publish `N` |
| Commit response lost | Unknown | Fence, then the marker decides: visible means done, absent means publish again |
| After commit, before the engine observes it | Marker `N` | Cursor equals `N`: already committed |
| Transaction timeout or abortable error | Nothing visible | Abort and publish again from the staged descriptor |
| Fenced by a successor | Nothing more from this producer can commit | Outcome unknown; the successor's fenced cursor read decides |

Configuration: `delivery = exactly_once` (pipeline-wide) plus `commit.topic`, an existing topic with
`cleanup.policy` exactly `compact`, so `compact,delete` is rejected (checked before fencing; one
topic may serve several sinks, each under its own key). `transaction.timeout.ms` (default 60000, at
most 900000) bounds publication; the delivery deadline is capped to it. `epoch.max.bytes` (default
64 MiB) bounds one epoch's staged key and value bytes: a write past it fails with a sizing error
(output bytes per second x checkpoint interval), and an epoch whose compressed descriptor exceeds
the engine's 16 MiB descriptor limit fails its checkpoint. `dlq.topic` is rejected because
dead-lettered records would escape the transaction. Output becomes visible when its checkpoint
commits, so visibility latency is about half the checkpoint interval plus checkpoint persistence and
one transaction; the latency profile tunes the publication batching only. The first transactional
use of a fresh Apache Kafka cluster creates `__transaction_state`, which can outlast one commit
deadline; the engine retries the commit.

#### Exactly-once in a cluster

The leader is the designated committer. Every node stages the rows it routed in its own
checkpoint descriptor; after the durable Commit the leader reads every node's descriptor and
publishes them, one node at a time, in one transaction with the marker.

- `partition.count` is required: every node must route a key over the same partitions, or a
  committed checkpoint could not be published. Without it cluster exactly-once is rejected.
- An upsert topic takes input [placed by its key](#keyed-sinks-in-a-cluster), as at-least-once
  does: the leader publishes each node's rows in participant order, so a key staged on two nodes
  in one checkpoint would keep whichever node sorts last.
- Bounds: each node's compressed descriptor is at most 16 MiB and all nodes' together at most
  64 MiB per checkpoint. The leader checks both before recording Commit; a checkpoint over them
  fails and the pipeline recovers, so checkpoint more often or lower `epoch.max.bytes`.
- One transaction per checkpoint carries the whole cluster's output, produced by the leader's
  one producer within the engine's 30-second publication deadline.
- Any node can lead, so every node's principal needs `Write` and `Describe` on the committer's
  transactional id: `laminardb-` followed by `ldb-c3-` and a digest of the commit namespace (a
  prefix ACL on `laminardb-ldb-c3-` covers every sink).
- A leader that fails mid-publication leaves its transaction open until the successor fences it,
  holding back `read_committed` consumers of the output topic for about one recovery.

Fencing: a committer reads the newest marker before `init_transactions` and refuses to fence
when it carries a newer fencing token, so an obsolete committer cannot abort a successor that has
already committed. An obsolete committer that fences a successor which has not yet committed can
only make that successor's in-flight commit fail with an unknown outcome; the successor's retry
fences back, and the cursor check stops the obsolete committer from publishing. Only the engine's
leadership lease keeps an obsolete committer from repeating that interruption.

Evidence: `tests/kafka_exactly_once.rs` (real broker) covers invisible staging and an idempotent
retried commit, a successor publishing a cut its predecessor never published, a successor
fencing an open predecessor transaction (its records exist but are aborted), a lost commit
response reconciled by the marker, obsolete-committer fencing and token regression, multiple
participants with an overlapping recovery batch and empty participants, participants routed over
different partition counts (nothing becomes visible), a resumed committer re-driving a published
cut while its successor's transaction is open (the successor's transaction is aborted and the cut
is not published again), and upsert tombstones. It passes on Redpanda 26.1.13 and Apache Kafka
4.1.1. In a cluster, `multi_writer_sinks::three_node_kafka_exactly_once_sink_kill9_soak`
kills the leader and each follower inside a checkpoint, then freezes the leader
before the committed index and before the sink's external commit until a successor commits; a
`read_committed` oracle must find every produced row exactly once.

Scope: each committed checkpoint's output becomes visible atomically to `read_committed`
consumers of the output topic, once per logical output record. It does not deduplicate equal
input records, cover side effects inside UDFs, or make several sinks' commits one atomic
snapshot.

### Delta Lake change data feed

The `delta-lake` source reads a Delta table's change data feed (CDF) and snapshots with the Delta
kernel and emits a full changelog: `__weight` is `+1` for inserts and update post-images and `-1`
for deletes and update pre-images. Its consumers are the same as for a PostgreSQL CDC changelog:
projections and filters, `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` with `EMIT CHANGES`, and full-changelog
sinks such as Delta `write.mode=upsert` or PostgreSQL upsert with `changelog.mode=true`.
`DISTINCT` aggregates and append-only sinks are rejected before any I/O.

| Option | Meaning |
|---|---|
| `read.mode = 'changes'` (default), `starting.version` unset | Pin the version current at first start, emit that snapshot as inserts, then every later commit |
| `starting.version = '<n>'` | Emit commits from version `n` (inclusive), without a snapshot. Rows that existed before `n` arrive only as their later updates and deletes |
| `starting.version = 'latest'` | Emit only commits after the version current at first start |
| `read.mode = 'snapshot'` | Emit the latest snapshot and then complete; no CDF needed |
| `poll.interval.ms` (default 1000) | How often the log is checked for new commits |

Changes mode requires `delta.enableChangeDataFeed = true`. The kernel applies deletion vectors
(a vector added to a file becomes deletes of exactly those rows), reads `cdc` files when a commit
has them instead of deriving changes from its `add`/`remove` actions, and skips
`dataChange = false` rewrites such as `OPTIMIZE`. It rejects column-mapped tables in changes mode
(snapshots read them) and any reader feature it does not support.

Replay units are one commit, or one file of the pinned snapshot in path order. The checkpoint
cursor (table id, phase, next commit or completed files) only ever stands between units, so a
barrier that arrives inside a commit waits for the commit's last row, and a replayed unit emits
the same rows in the same order. A change feed is therefore certified for exactly-once delivery
with a checkpoint-committed sink that takes a changelog, such as Delta `append`; `read.mode =
'snapshot'` is at-least-once. A checkpoint takes
at least as long as reading the largest commit or snapshot file; keep the checkpoint timeout
above that. Under exactly-once a checkpoint that times out waiting for a unit faults the pipeline,
and recovery reads the same unit again. Resuming re-reads the unit after the cursor and never resumes
inside one. The reader runs on the blocking pool with at most 256 MiB of decoded rows queued and
hands batches out in `max_records` slices; one decoded batch above that bound fails the read.

A recreated table (new table id), a log that regressed behind the cursor, an expired or vacuumed
commit or snapshot file, or a schema change fails the source instead of reading another position.
Reset the source (DROP/CREATE) to start again. Reference tables stream their snapshot batch by
batch; lookups are separate.

#### Delta Lake change feed in a cluster

- A change feed (`read.mode = 'changes'`) on object storage (`s3://`, `gs://`, `az://` and the
  other object-store schemes) or a Unity Catalog `uc://` table runs on one node at a time: the
  node that owns the source's home vnode. A changelog must reach each group in log
  order, so one node reads it; the aggregates and views over it spread across every node by
  their keys.
- When that node fails, a survivor resumes from the committed cursor; when the source moves at a
  rescale or a rejoin, the node giving it up reads to the end of the commit or snapshot file it is
  reading, stops at the handoff checkpoint, and the node taking it resumes there. Operator state
  and the cursor commit in one checkpoint, so an aggregate or view over the feed holds each change
  once; at-least-once, replayed changes can repeat in a sink.
- A checkpoint waits for the commit or snapshot file the node is reading, and in a cluster every
  node's checkpoint waits with it; keep the cluster checkpoint timeout above the time to read
  the largest one.
- In a cluster the feed's consumers are aggregates, materialised views, Delta `append` sinks on
  object storage, which keep `__weight`, and PostgreSQL, MongoDB or Kafka upsert sinks on input
  [placed by their key](#keyed-sinks-in-a-cluster). The Delta upsert sink stays rejected in a
  cluster.
- With `delivery = exactly_once`, the feed's changes go to Delta `append` on direct S3/S3A or to a
  Kafka upsert topic with `partition.count` on input placed by its key, the cluster exactly-once
  sinks that take a changelog (the Iceberg and Kafka append sinks take none). The node
  reading the feed and the nodes writing its aggregates commit in the same checkpoint, so the sink
  holds each committed change once.
- A local `table.path`, a Glue Data Catalog name, `read.mode = 'snapshot'`, and adding the source to a
  running cluster are rejected in a cluster.

### Iceberg append reads

With `read.mode = 'append'`, the source reads each snapshot's data files (all of the starting
snapshot with `read.bootstrap = 'initial'`, then the files each later snapshot appends) in path
order, one file whole before the next. A file larger than the table's `read.split.target-size`
(default 128 MiB) is read in byte ranges of whole row groups, at most 64 to a file, and up to
`read.scan.concurrency` files or ranges are read at once. The checkpoint names the snapshot and the next data file to read,
so a checkpoint barrier waits for one data file at most, and a resume continues at that file. The cursor is exact between any two files,
so the read is certified exactly-once on one node, and with `read.splits` also in a cluster.

- A resume re-plans the snapshot its checkpoint names. If that snapshot has expired, or its next
  data file is no longer planned (for example after `filter` changed), the source stops instead
  of skipping files.
- Checkpoints taken at a snapshot boundary keep their earlier encoding, so they resume after an
  upgrade. A checkpoint taken inside a snapshot is refused by a release before this one.

### Iceberg append splits

With `read.mode = 'append'`, `read.splits = n` hashes each data file's path into one of `n` input
channels, and each channel keeps its own position in the table's snapshot lineage. One node reads
every channel; in a cluster each channel is read by the node that owns its vnode, so several nodes
read one table, at-least-once or exactly-once.

- `n` is part of the source's identity: changing it is an incompatible change that needs a reset.
- A new source starts each channel where an unsplit source would (`read.bootstrap`). With
  `read.bootstrap = 'none'`, nodes that start at different table heads start their channels after
  different snapshots.
- A node whose channels receive no new data files does not advance its watermark. For event-time
  windows over the source, set `[server] source_idle_timeout` so such a node counts as idle.
- Adding the source to a running cluster is rejected, and so is an unsplit append read in a cluster.

### Files on object storage

A files source `path` may be an `s3://`, `gs://` or `az://` directory (also `s3a://`, `abfss://`
and `wasbs://`), with credentials from `storage.*` options or the environment, as for Delta Lake:

```sql
CREATE SOURCE landing (id BIGINT NOT NULL, payload VARCHAR) FROM FILES (
    'path' = 's3://bucket/landing/*.json',
    'storage.aws_region' = 'us-east-1',
    'splits' = '64'
) FORMAT JSON;
```

- Every `poll_interval` (default 10 s, must be greater than zero) the source lists the
  directory's direct children and reads new objects in key order, each with one request.
- The checkpoint records each object's key relative to the directory. A resume reads only new
  objects and continues a partly read one at its next row. Nothing is ever removed from that
  record, and each checkpoint writes it whole.
- The source reads each key once: an object written over a key it has already read is skipped, so
  producers write every object under a new key. A run reads each object whole, in one request, and
  delivers its rows from that copy. A resume of a partly read object, after a restart or a handoff
  to another node, checks the object's hash and stops the source if it has changed.
- The record names keys, not a dataset. Resuming against another bucket or prefix is only valid
  when it holds the same objects; otherwise reset the source.
- Object-store paths take CSV, JSON or text with declared columns. Parquet, Arrow IPC, FpML and
  schema inference need a local path, and the files sink writes only to a local path.
- `splits = n` hashes each object's key into one of `n` input channels; each channel keeps its own
  processed keys and partly read object. One node reads every channel; in a cluster each channel
  is read by the node that owns its vnode, so several nodes read one directory. Every node lists
  the whole directory each `poll_interval`.
- `n` is part of the source's identity: changing it, or adding or removing it, is an incompatible
  change that needs a reset.
- A node whose channels receive no new objects does not advance its watermark. For event-time
  windows over the source, set `[server] source_idle_timeout` so such a node counts as idle.
- The source is certified exactly-once, from a local or object-store directory on one node, and
  from an object-store directory with `splits` in a cluster: its checkpoint after any batch names
  exactly the rows read, down to the next row of a partly read object. A file must be complete and
  unchanged once it is in the directory; write a local file elsewhere and rename it in.
- Adding the source to a running cluster is rejected. Without `splits`, cluster mode rejects the
  source.

### NATS JetStream replay

By default a JetStream source reads through a named durable consumer and acknowledges each message
once it decodes, so the broker keeps the position and the source is ephemeral. With
`consumer.mode = 'replay'` the source's checkpoint keeps the position instead, and every start
reads from it through a new ephemeral consumer that sends no acknowledgements:

```sql
CREATE SOURCE orders (id BIGINT NOT NULL, amount DOUBLE) FROM NATS (
    'servers' = 'nats://nats-1:4222',
    'stream' = 'ORDERS',
    'subject' = 'orders.>',
    'consumer.mode' = 'replay'
) FORMAT JSON;
```

- The source is replayable in embedded and single-node mode, and in a cluster it runs on one node
  at a time, which moves at a rebalance or a node failure and reads on from the committed
  sequence. It is certified for exactly-once delivery in every mode: each checkpoint holds the
  sequence after exactly the messages it covers, one row each, and recovery reads the messages
  after it in stream order. In a cluster the exactly-once sinks are Delta Lake append on direct
  S3/S3A, the REST-catalogue Iceberg append sink and Kafka with `partition.count`; the Delta pairing
  is soaked, the others rest on the sinks' certification.
- `consumer`, `ack.policy`, `ack.wait.ms`, `max.deliver` and `max.ack.pending` do not apply and
  are rejected, as are core mode and `format = 'debezium'`. Each message must decode to one row.
- `deliver.policy` sets only the first start: `all` (the default) reads the oldest message the
  stream retains when reading begins, `new` reads after the stream's last message at that start,
  `by_start_sequence` reads from `start.sequence`, and `by_start_time` from the first message at or
  after `start.time`. `all` starts at whatever the stream retains when reading begins: the first
  fetch that delivers a match, or an idle scan that finds none up to the stream's end.
  A source added to a running cluster starts `all` at the stream's first sequence when the
  migration is sealed, and is refused if retention passes it before the source starts; it cannot
  use `by_start_time`. With `new`, a
  source that restarts before its first checkpoint commits resolves `new` again, so messages
  published in between are not read.
- The stream must remove messages only from its head: `limits` retention, no
  `max_msgs_per_subject`, no rollup headers and no per-message TTL. Its retention must outlast the checkpoint interval
  plus recovery. A source whose committed sequence
  retention has passed stops instead of skipping ahead, as does a source whose reader falls behind retention or whose stream was deleted and
  recreated. Deleting or purging unread messages by hand is not detected.
- With `max_age` on a stream with replicas, each server expires messages by its own clock, while
  the source checks retention on the stream leader and its consumer may read from another server.
  The source therefore keeps 10 s from `max_age`, assuming the clocks of the stream's servers and
  the source's node agree within 10 s:
  - it stops when the oldest message it has not read is within 10 s of `max_age`, where another
    server may already have removed it. While its last message read is within 20 s of `max_age`,
    each fetch makes one extra lookup on the stream leader. Keep the read position well inside the
    age limit;
  - `deliver.policy = 'all'` starts at the oldest message more than 20 s from `max_age`, and a
    source added to a running cluster cannot use `all` on such a stream (`LDB-5057`).
  - a `max_age` of 20 s or less leaves no message clear of the clocks and is refused
    (`LDB-5049`).
- A message that does not decode stops the source with its stream sequence; recovery reads it
  again. If the message is not the stream's first, delete it and the source reads on. If it is,
  the checkpoint points at it, and deleting it moves the stream's start past the checkpoint, so
  the source refuses to resume: delete it and start a new pipeline at the next sequence
  (`deliver.policy = 'by_start_sequence'`). Starting a new pipeline after a message that is not
  the first would skip the uncommitted messages before it.
- The source needs permission to read the stream's info and messages and to create consumers on
  it. Each start leaves its consumer to the server, which removes it after 30 s idle.

#### Splits over the stream's subject partitions

With `splits = n` a replay source reads the stream as `n` channels, one per partition token of the
stream's subject transform, each with its own consumer and its own committed sequence. In a cluster
each channel is read by the owner of the vnode it routes to, so several nodes read the stream at
once and a channel moves at a rebalance or a node failure:

```sql
-- Stream ORDERS: subjects ["orders.*"], subject transform
--   orders.*  ->  orders.{{partition(4,1)}}.{{wildcard(1)}}
CREATE SOURCE orders (id BIGINT NOT NULL, amount DOUBLE) FROM NATS (
    'servers' = 'nats://nats-1:4222',
    'stream' = 'ORDERS',
    'subject' = 'orders.>',
    'consumer.mode' = 'replay',
    'splits' = '4'
) FORMAT JSON;
```

- Channel `c` reads the destination with the partition token set to `c` (`orders.2.*` above). The
  stream must store every message through its transform, and each check fails with `LDB-5059`
  otherwise:
  - the destination has exactly one whole-token `{{partition(n, …)}}`, with `n` equal to
    `splits`;
  - its other tokens are literals, `{{wildcard(k)}}` or `$k`, and an optional trailing `>`;
  - every stream subject lies within the transform's source;
  - the stream neither mirrors nor sources another stream, since such messages bypass the
    transform;
  - `max_consumers` is unlimited or at least `splits`;
  - `subject` or `subject.filters` covers the partitioned subjects (`orders.>` above).
- The source reads the transform after every fetch and stops if its destination changed. A
  checkpoint records the destination it read, and resuming against another destination is refused.
  A change to the transform's source alone still stores each message under one channel, unless
  it leaves a stream subject outside the source, which stops the source (`LDB-5059`). An edit
  undone between two of the source's reads is not detected, and messages stored under it are not
  read; like deletes and purges, such edits are outside the guarantee.
- A channel's read position can trail the stream's end by up to one `fetch.max.wait.ms` of the
  other channels' messages, and its committed sequence trails that by up to a checkpoint
  interval. Size retention from the checkpoint interval plus recovery, as above, plus that fetch
  wait; otherwise the source stops instead of skipping. `splits` is part
  of the source's identity: changing it, or adding or removing it, is an incompatible change that
  needs a reset.
- In a cluster each node resolves `deliver.policy` for its channels when it first opens the
  source, so with `new` channels on different nodes start after different sequences.
- Messages the stream stored before it had this transform match no channel and are not read:
  give the stream its transform when you create it, or start the source after the change
  (`deliver.policy = 'new'` or `by_start_sequence`).
- A node whose channels receive no messages does not advance its watermark. For event-time
  windows over the source, set `[server] source_idle_timeout` so such a node counts as idle.
- Exactly-once certified in every mode, as without `splits`. Adding a split source to a running
  cluster is rejected (it has no sealed start).
- Each owned channel buffers up to `2 × fetch.batch` messages and reads the stream's info after
  every fetch. A channel that finds nothing while others receive messages also makes one lookup
  and a second stream read per `fetch.max.wait.ms`. The consumer-lag gauge is the sum over the
  channels' consumers.

### On-demand lookup sources (partial cache mode)

`CREATE LOOKUP TABLE ... WITH ('strategy' = 'on-demand', 'cache.memory' = '64mb')`
keeps recently used rows in a RAM cache bounded in bytes and fetches misses from the backend, so
the table can be larger than memory. Each backend fetches all the keys a probe missed in one
key-filtered query pushed down to the backend (`pk IN (...)` / `= ANY($1)` / `$in`) and returns
the results in input order.

| Backend | Feature Flag | Miss fetch | Notes |
|---------|-------------|-----------|-------|
| Delta Lake | `delta-lake` | `WHERE pk IN (...)` (file/partition pruning) | Warns if not clustered on the key |
| Iceberg | `iceberg` | Native scan `with_filter(pk IN ...)` (manifest pruning) | Reloads snapshot per fetch |
| PostgreSQL | `postgres-cdc` | Pooled (`deadpool`) `WHERE pk = ANY($1)` | Single-column key backed by a valid, non-partial unique index whose only column is that key; server-authenticated TLS via `ssl.mode` and an optional `ssl.ca.cert.path` |
| MongoDB | `mongodb-cdc` | `find({ pk: { $in: [...] } })` | Single key field backed by a unique, single-field index with no partial filter and no collation (or the default `_id` index); `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN` and `VARCHAR` columns only; a sharded cluster reached through `mongos` is rejected; projects documents into the declared schema |

Misses are fetched off the compute thread. Cached results are bounded in bytes, with an optional
TTL (`cache.ttl`). A backend error applies backpressure instead of dropping rows. On-demand lookup
tables are rejected under exactly-once, because lookup results are not checkpointed, and a cluster
rejects `CREATE LOOKUP TABLE`.

### Sink Connectors

| Connector | Feature Flag | Protocol | Status |
|-----------|-------------|----------|--------|
| Kafka | `kafka` | Durable broker-acknowledged at-least-once (append, or upsert; upsert in a cluster on [input placed by its key](#keyed-sinks-in-a-cluster)); exactly-once append and upsert via checkpoint-staged output and one fenced transactional committer, in a cluster with `partition.count` set | Implemented |
| NATS | `nats` | JetStream durable at-least-once after stream validation; Core is ephemeral | Implemented |
| RabbitMQ | `rabbitmq` | Publisher-confirmed publishes to one exchange, `mandatory` by default (an unroutable message fails the write); durable at-least-once for persistent messages on durable queues; `delivery.mode = 'transient'` is best effort only | Implemented |
| IBM MQ | `ibmmq` | `MQPUT` under syncpoint with `MQCMIT` per unit of work; durable at-least-once for persistent messages; `persistence = 'not-persistent'` or `'as-queue-definition'` is best effort only | Implemented |
| PostgreSQL | `postgres-sink` | COPY BINARY, upsert, durable at-least-once; upsert in a cluster on [input placed by its key](#keyed-sinks-in-a-cluster) | Implemented |
| MongoDB | `mongodb-cdc` | Majority-journalled ordered writes, upsert, history `cdc_replay` (not in a cluster), durable at-least-once; upsert in a cluster on [input placed by its key](#keyed-sinks-in-a-cluster); [exactly-once](#exactly-once-mongodb-sink) via checkpoint-staged output and fenced transactions | Implemented |
| Delta Lake | `delta-lake` | Coordinated append (cluster EO certified only for direct S3/S3A); at-least-once append, MERGE upsert on non-null keys, and whole-table overwrite | Implemented |
| Iceberg | `iceberg` | Rolling append writer; direct ALO, coordinated local EO, and REST + direct S3/S3A cluster EO; MOR/COW fail closed. In a cluster a local (`fs`) warehouse is rejected, and a warehouse given by name is at-least-once only | Implemented |
| WebSocket Server | `websocket` | Fan-out to connected subscribers | Implemented |
| WebSocket Client | `websocket` | Push to external server | Implemented |
| Files | `files` | Local CSV (no header row), JSON, text (written as JSON lines), Parquet and Arrow IPC rolling output; an object-store `path` is rejected when the options are parsed | Implemented |

In a cluster a connector sink must read a `CREATE STREAM`: a sink that reads a source directly is
rejected. Ephemeral sinks, which are best effort only, are rejected in a cluster too.

Iceberg REST supports no authentication, a resolved static bearer token, or OAuth2 client credentials whose tokens are refreshed before they expire. Access delegation, vended storage credentials, and remote signing fail closed. Cluster exactly-once Iceberg admission remains limited to no authentication or static bearer authentication pending an OAuth2 cluster recovery fault matrix. Data-storage credentials for cluster exactly-once belong under `storage.property.*`; secret-bearing `catalog.property.*` values are treated as uncertified catalogue authentication.

Backend support and native-provider evidence are tracked independently in the
[cloud object-store support matrix](../../docs/cloud-object-store-support.md). Azure Iceberg is
experimental. The files source reads object-store directories
([Files on object storage](#files-on-object-storage)); the files sink writes only to a local path.

Delta sink write modes have distinct contracts. `append` writes every input row; a changelog input
keeps its `__weight` column, so the table is a change log, not current state. `upsert` collapses
each flush to one row per `merge.key.columns` value and MERGEs it; the keys must be non-nullable
because SQL-equality MERGE never matches a NULL key. `overwrite` atomically replaces the whole
table, every partition included, with each flush's rows. Only coordinated `append` is
exactly-once. Coordinated append stages files with a writer that does not evaluate CHECK
constraints, column invariants, or generation expressions, so tables declaring them are rejected
for it; at-least-once `append` and `upsert` use delta-rs operations that enforce them. A configured
`partition.columns` is applied when `auto.create` creates the table and must match an existing
table's partitioning. A retry after a failed write reopens the table read-only and fails if the
target disappeared, was recreated, or no longer matches the bound schema.

#### Unity Catalog

`catalog.type = 'unity'` addresses a table as `uc://<catalog>.<schema>.<table>` through the Unity
Catalog API (`catalog.workspace_url`), with either `catalog.access_token` or OAuth
machine-to-machine credentials (`catalog.client_id`, `catalog.client_secret`; tokens renew
automatically). With the default `catalog.storage.credentials = 'vended'`, LaminarDB requests
temporary credentials for that table (`READ` for sources, reference and lookup tables,
`READ_WRITE` for sinks) and renews them before they expire, between replay units and before each
flush or coordinated pre-commit. Vending needs external data access enabled on the metastore and
`EXTERNAL USE SCHEMA` for the principal; a refusal fails the connector. On-demand lookups keep the
credentials they open with, so they refuse vended credentials; use a reference table instead.
Tables with row filters or column masks are not vended. `'configured'` uses the
connector's own `storage.*` credentials or cloud identity instead and bypasses Unity Catalog's
storage governance.

External Delta tables can be read and written. Managed tables can be read with vended credentials
and are never written: their commits belong to the catalogue (catalogue-managed commits), which the
pinned delta-rs writer does not implement. Views and non-Delta formats are rejected. Registering
a missing table (`catalog.storage.location`) requires `catalog.access_token`. Open-source Unity
Catalog uses the same API; plain `http` is accepted only for a loopback server.

```sql
CREATE SOURCE orders FROM "delta-lake" (
  'table.path' = 'uc://main.sales.orders',
  'catalog.type' = 'unity',
  'catalog.workspace_url' = 'https://<workspace>.cloud.databricks.com',
  'catalog.client_id' = '${UC_CLIENT_ID}',
  'catalog.client_secret' = '${UC_CLIENT_SECRET}',
  'catalog.name' = 'main',
  'catalog.schema' = 'sales'
);
-- Upsert merge keys must be non-nullable: region is NOT NULL in this table.
CREATE STREAM revenue AS
  SELECT region, SUM(amount) AS total, COUNT(*) AS orders FROM orders GROUP BY region EMIT CHANGES;
CREATE SINK revenue_lake FROM revenue INTO "delta-lake" (
  'table.path' = 's3://lake/revenue', 'write.mode' = 'upsert',
  'merge.key.columns' = 'region', 'auto.create' = 'true'
);
```

#### Delta support matrix

delta-rs 1.1 with its Delta kernel (buoyant_kernel 0.28.1), Arrow 59, DataFusion 55. ALO is
at-least-once; EO is exactly-once. "Local" means embedded and single-node; cluster rules are in
the [object-store matrix](../../docs/cloud-object-store-support.md).

| Table access | Snapshot / CDF read | Append | MERGE upsert | Overwrite | Evidence |
|---|---|---|---|---|---|
| Direct storage (`file`, `s3`, `az`, `gs`) | Yes / yes, local ALO | ALO; coordinated EO (cluster EO direct S3/S3A only) | ALO | ALO, whole table | Local tests; Spark 4.2 / delta-spark 4.4 oracle; cloud per object-store matrix |
| Unity Catalog external table | Yes / yes, vended or configured credentials | ALO; coordinated EO local | ALO | ALO | Mocked Unity API tests; live Databricks and OSS UC unverified |
| Unity Catalog managed table | Yes / yes, vended credentials only | Rejected | Rejected | Rejected | Mocked Unity API tests; live unverified |
| Catalogue-managed (`catalogManaged`, catalogue commits) | Rejected | Rejected | Rejected | Rejected | Blocked: delta-rs has no catalogue commit path ([delta-rs#4549](https://github.com/delta-io/delta-rs/issues/4549)); the kernel UC committer (`delta-kernel-unity-catalog` 0.1.0) is a separate delta_kernel 0.29 writer stack |
| Row filters, column masks, ABAC | Rejected (Unity refuses vending) | Rejected | Rejected | Rejected | Blocked: Databricks enforces these for external engines only through Spark server-side planning; `configured` credentials would bypass them and must not be used for such tables |
| AWS Glue | Location lookup, then as direct storage; rejected in a cluster | As direct storage; no registration or schema sync; rejected in a cluster | ALO | ALO | Existing Glue lookup tests |
| Hive Metastore, Polaris generic tables, Delta Sharing | Not implemented | — | — | — | Polaris generic tables (beta) offer no commit coordination or credential vending; Delta Sharing is a read-only sharing protocol |

Table features follow the libraries' own protocol checks. Reads: deletion vectors (snapshot and
CDF, tested with Spark-written vectors), column mapping (snapshot only; CDF rejects it), and
timestamp_ntz are supported; the kernel rejects reader features it does not support. Writes
use delta-rs's writer feature list: append-only, invariants, CHECK constraints, generated columns,
change data feed, deletion vectors, timestamp_ntz and variant are accepted (coordinated append
additionally rejects invariants, CHECK constraints and generated columns); column mapping,
identity columns, row tracking, clustering, type widening, UniForm (Iceberg compatibility) and
catalogue-managed tables are rejected before data is published. Only the cases named as tested
have dedicated tests; the rest rely on the upstream check.

S3 commits use native conditional put. delta-rs 1.0 removed the DynamoDB log store, so
`storage.s3_locking_provider`, `storage.dynamodb_table_name`, `AWS_S3_LOCKING_PROVIDER` and
`DELTA_DYNAMO_TABLE_NAME` are rejected on S3 tables, for reads and writes.

### Exactly-once MongoDB sink

With exactly-once delivery the sink stages its writes in the checkpoint, as the Kafka sink does,
and publishes them after the engine's durable Commit. This runs embedded, on a single node and in a
cluster, except `cdc_replay`, which a cluster rejects.

1. During a checkpoint, `write_batch` turns rows into BSON writes and holds them in memory, at most
   `epoch.max.bytes` on each node. An upsert sink keeps only the last write of each key. An
   inserted row without an `_id` gets one here, so every attempt writes the same document.
2. `pre_commit` checks that the collection's identity and validator are unchanged, and returns the
   compressed writes as the phase-one descriptor.
3. The committer, which the leader runs in a cluster, publishes the writes of every node, with one
   node's writes uncompressed at a time. It owns the sink's marker, one document per pipeline and
   sink in `commit.collection` that names the last published checkpoint and the server session of
   its one writer. A process that takes over ends that session with `killSessions`, which aborts a
   transaction the previous process left open, and puts its own session into the marker.
4. Each transaction first replaces the marker, on the condition that it is unchanged, and then
   applies the writes with one ordered `bulkWrite`. A checkpoint that needs several transactions
   records in the marker how many of its writes are published.

| Failure point | Recovery |
|---|---|
| Before Commit | The checkpoint is abandoned and its input replayed; nothing was written |
| Inside a transaction | The successor ends it and publishes the checkpoint from its descriptor |
| Between two transactions of a checkpoint | The successor continues after the writes the marker counts |
| A frozen leader resumes | Its successor ended its transaction, and a new one finds the marker changed |
| Commit response lost | The commit is sent again; if its outcome stays unknown, the marker decides |
| Write conflict, or an election | The transaction is repeated until the engine's deadline |
| The server's cache refuses the transaction | It is split in halves until it fits |
| MongoDB refuses a document | The pipeline stops and names it; the checkpoint keeps it for the next start |

- The user needs `listCollections` on the database, and `find`, `insert` and `update` on
  `commit.collection`; `insert` also lets the sink create it. A user may end its own sessions. When
  the pipeline restarts under another user that lacks `killAnySession`, it waits for the server to
  abort the open transaction, one minute by default (`transactionLifetimeLimitSeconds`).
- An upsert target is refused if a unique index other than the one on `_id` lacks a key field or has
  a collation that is not simple. Two keys can pass one indexed value between them within a
  checkpoint, and publishing only each key's last write could break the index after the checkpoint
  has committed. For the same reason the input may have an `_id` column only when `_id` is the only
  key field.
- In a cluster a single process writes the collection, so an upsert sink does not need the unique
  index that the at-least-once sink needs there. Its input still has to be
  [placed by its key](#keyed-sinks-in-a-cluster).
- A marker whose collection was dropped, replaced or resharded stops the sink, because rows
  published earlier may be missing.

Evidence: `tests/mongodb_exactly_once_sink.rs` runs the failures above against MongoDB 8.0,
`crates/laminar-db/tests/mongodb_sink_exactly_once.rs` kills a pipeline while its transactions are
open and between two transactions of one checkpoint, and the cluster soak
`three_node_mongodb_exactly_once_sink_kill9_soak` kills and freezes nodes of a cluster.

### Upsert sinks and changelog collapse

An upsert sink holds the current state of each key in its target. Its input changelog (a Z-set
`__weight` column from an aggregating view, or an `_op` column from CDC) can carry many events
per key in one epoch, so the sink collapses each epoch to one row per key before it writes: a
Delta MERGE fails when two input rows match one target row. The collapse also keeps the
`__weight`/`_op`/`_ts_ms` metadata out of the target. The collapse (`changelog` module) serves the Delta, PostgreSQL and
MongoDB upsert sinks and the Kafka `envelope = 'upsert'` sink. Two requirements:

- **The sink key must be unique over the sink's input**: the collapse fails if two live rows
  share a key, instead of dropping data.
- **Partition or Z-order a Delta table by the merge key**, so each copy-on-write MERGE rewrites
  only the files it touches.

### Keyed sinks in a cluster

Every cluster node writes the sink rows its own pipeline produces. A sink that applies rows by key
(PostgreSQL `write.mode = 'upsert'`, with or without `changelog.mode`, MongoDB
`write.mode = 'upsert'`, and Kafka `envelope = 'upsert'` at at-least-once) runs at-least-once in a
cluster only when each key is produced on one node at a time, so one writer applies each key's
changes in order. The input must be one of:

- partitioned by columns that are all in the sink's key: a keyed aggregate written to a sink keyed
  by its group (`GROUP BY id` into `primary.key = 'id'`), or an interval join keyed by a join key;
- on one vnode: a global aggregate;
- projections and filters over one source that runs on one node at a time, such as a PostgreSQL
  CDC source in `changelog` mode replicated into a table keyed by its primary key.

Anything else is rejected before the pipeline starts: rows for one key could come from two
nodes, and a key's retraction on one node with its new value on another would net to a delete.
`GROUP BY a, b` into a sink keyed by `a` is rejected for that reason; key the sink by every group
column, or aggregate by the sink key first. A sink reading a source directly is rejected in a
cluster, as before. The same rule holds for the exactly-once Kafka and MongoDB upsert sinks, whose
rows the leader publishes for every node.

When vnodes move between nodes, the previous owner flushes what it wrote before the handoff cut
commits and writes nothing after it, and the new owner writes the moved keys only once it owns
them. After a failure, every node restarts from the committed checkpoint and repeats its output
since, so each key converges on its latest value, except for the MongoDB case below.

- **PostgreSQL**: each flush is one transaction, and a process sends its `COMMIT` only after every
  statement returned and only while its lease is live. A stale writer therefore cannot overwrite
  the keys its successor took over: its uncommitted rows hold their row locks until PostgreSQL
  ends the transaction. In a cluster the sink's sessions end a transaction left idle for half of
  `statement.timeout.ms` (`idle_in_transaction_session_timeout`), so a frozen process releases
  those locks before its successor's statements time out. A
  `changelog.mode` target may have no unique or exclusion constraint other than the primary key:
  one node defers such a constraint to the end of its flush, but two nodes apply the keys they own
  in separate transactions, so a value moving between their keys could collide.
- **MongoDB** at at-least-once applies each write as it arrives, without a transaction. A write
  sent just before a process's lease expired can reach the server after its successor's write of
  the same key, and the key keeps the older value until its next change. In a cluster the
  collection must keep one document per key: it needs a unique index on exactly the key fields,
  with the simple collation and no partial filter, so two upserts of a new key racing at a takeover
  cannot both insert, and no non-simple default collation. MongoDB stores timestamps in
  milliseconds, so in a cluster an upsert key may not be a microsecond or nanosecond timestamp,
  also at exactly-once: two keys that differ below a millisecond would share one document.
- **Kafka**: librdkafka keeps retrying what a process queued, for up to its delivery timeout, after
  the process's lease ended. In a cluster each process therefore writes through its own
  transactional producer, one transaction per written batch, under the `transactional.id`
  `laminardb-writer-<sink>-<node>-<boot id>`. Before a recovery hands a failed process's keys to a
  successor, the leader initialises transactions under that id: the broker aborts the process's
  open transaction and rejects anything it still sends, so none of it can land after the
  successor's record. A restarted node is a new boot with a new id, so the fence never reaches a
  live process.
  - The brokers must support transactions, and the sink's principal needs `Write` and `Describe`
    on transactional ids with the prefix `laminardb-writer-`.
  - Each written batch pays one transaction commit. A frozen process's open transaction holds back
    `read_committed` consumers on the partitions it wrote until the fence or
    `transaction.timeout.ms` (default 60000), whichever comes first.
  - While the brokers are unreachable the leader cannot fence, so a recovery that removes a
    process, a cold start of the cluster included, waits for them.
- Delta `write.mode = 'upsert'` stays rejected in a cluster: concurrent MERGEs from several nodes
  conflict.

## Key Modules

| Module | Purpose |
|--------|---------|
| `connector` | Core traits: `SourceConnector`, `SinkConnector`, `SourceBatch`, `WriteResult` |
| `config` | `ConnectorConfig`, `ConfigKeySpec`, `ConnectorInfo`, `ConnectorState` |
| `registry` | `ConnectorRegistry` for registering and looking up connectors by name |
| `kafka` | Kafka source/sink, Avro serde, schema registry, partitioner, backpressure |
| `postgres` | PostgreSQL durable at-least-once sink (COPY BINARY, upsert/changelog) |
| `postgres/cdc` | PostgreSQL CDC source: catalogue contract, snapshot, `pgoutput` decoding, typed rows, slot feedback |
| `mongodb` | Change-stream CDC source (history and document modes, initial snapshot), lookup reads and durable at-least-once majority-journalled sink |
| `otel` | OpenTelemetry OTLP/gRPC receiver for traces, metrics, and logs (tonic server) |
| `websocket` | WebSocket client source and client/server sinks (fan-out, backpressure, reconnect) |
| `lakehouse` | Delta Lake source and sink (buffering, epoch, changelog, recovery, schema evolution) and Apache Iceberg source and sink (REST catalogue) |
| `files` | File source (auto-loader, glob, watch) and sink (rolling, CSV/JSON/Parquet) |
| `reference` | Finite startup snapshots for reference tables |
| `storage` | Cloud storage: provider detection, credential resolver, config validation, secret masking |
| `serde` | Record formats: `json`, `csv`, `raw` (alias `bytes`), `debezium` (alias `debezium-json`), `avro` (alias `confluent-avro`) and `fpml`; the JSON, CSV, raw and Debezium codecs live here, Avro in `kafka` and FpML in `fpml` |
| `schema` | Schema framework: inference, resolution, evolution, decoders (JSON/CSV/Avro/Parquet) |
| `testing` | Mock connectors for unit testing (`testing` feature) |

## Schema Framework

| Sub-module | Description |
|------------|-------------|
| `schema::traits` | Format codec traits and schema inference/evolution types |
| `schema::resolver` | Schema resolution and merge engine |
| `schema::inference` | Format inference registry |
| `schema::json` | JSON format decoder with type inference |
| `schema::csv` | CSV format decoder with header/type sampling |
| `schema::avro` | Avro decoder with Schema Registry integration |
| `schema::parquet` | Parquet metadata-driven decoder |
| `schema::evolution` | Schema evolution engine (additive columns) |
| `schema::bridge` | Format bridge functions (JSON-to-Avro, etc.) |

## Feature Flags

Default features of this crate: `kafka`, `postgres-cdc`, `postgres-sink`, `mongodb-cdc`, `nats`,
`delta-lake` with `delta-lake-s3`, `delta-lake-azure`, `delta-lake-gcs`, `delta-lake-unity` and
`delta-lake-glue`, `iceberg`, `files`, `otel` and `parquet-lookup`. `laminar-db` and
`laminar-server` also turn on `websocket` by default.

| Flag | Purpose |
|------|---------|
| `kafka` | rdkafka, Avro serde, schema registry (reqwest) |
| `kafka-zstd` | zstd record compression in librdkafka; implies `kafka` |
| `postgres-cdc` | PostgreSQL CDC source; also builds the `postgres` lookup source |
| `postgres-sink` | PostgreSQL sink via tokio-postgres |
| `mongodb-cdc` | MongoDB CDC source, sink, and lookup |
| `nats` | NATS Core and JetStream source/sink via async-nats |
| `rabbitmq` | RabbitMQ AMQP 0-9-1 source/sink via lapin (pure Rust, rustls) |
| `ibmmq` | IBM MQ source/sink via the `mqi` binding; IBM's client library is loaded at run time, so builds need no IBM software |
| `changelog-collapse` | Sink-agnostic Z-set/CDC changelog collapse for upsert sinks (pulled in by `kafka`, `postgres-sink`, `mongodb-cdc` and `delta-lake`) |
| `delta-lake` | Delta Lake sink/source via deltalake crate |
| `delta-lake-s3` | S3 storage backend for Delta Lake |
| `delta-lake-azure` | Azure storage backend for Delta Lake |
| `delta-lake-gcs` | GCS storage backend for Delta Lake |
| `delta-lake-unity` | Databricks Unity Catalog for Delta Lake |
| `delta-lake-glue` | AWS Glue Data Catalog for Delta Lake |
| `iceberg` | Apache Iceberg source and sink with REST, S3, and filesystem support |
| `iceberg-gcs` / `iceberg-azure` | REST Iceberg with GCS / experimental Azure ADLS storage |
| `iceberg-catalog-rest` | REST catalogue; other typed catalogue features fail with an explicit capability error |
| `iceberg-storage-s3` / `iceberg-storage-gcs` / `iceberg-storage-azure` / `iceberg-storage-fs` | Isolated OpenDAL storage backends for Iceberg |
| `otel` | OpenTelemetry OTLP/gRPC source (traces, metrics, logs) |
| `parquet-lookup` | Parquet schema and codec helpers; no standalone connector |
| `websocket` | WebSocket source and sink (tokio-tungstenite) |
| `files` | File source (auto-loader) over a local or object-store directory, and local sink (rolling files); object-store providers come from the `aws`, `gcs` and `azure` features of `laminar-db` or `laminar-server` |
| `fix` | FIX TagValue source over a QuickFIX initiator session; builds the vendored QuickFIX C++ engine with CMake |
| `fpml` | FpML format for the files, Kafka, RabbitMQ, and IBM MQ sources and FIX fields; builds a vendored libxml2 with CMake |
| `testing` | Exposes the `testing` module's mock connectors outside this crate's tests |

## Custom Connectors

Build custom connectors by implementing the `SourceConnector` or `SinkConnector` trait and registering with the `ConnectorRegistry`:

```rust
use laminar_connectors::connector::{SourceConnector, SinkConnector};
use laminar_connectors::registry::ConnectorRegistry;

// Register a custom source
let registry = ConnectorRegistry::new();
registry.register_source("my-source", info, factory_fn);
```

## Related Crates

- [`laminar-core`](../laminar-core) -- Streaming channels, sink abstractions, and checkpoint manifest types
- [`laminar-db`](../laminar-db) -- Connector manager and checkpoint coordinator
