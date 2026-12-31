### PostgreSQL CDC source {#postgres-cdc}

Follows one PostgreSQL table through logical replication (`pgoutput`) and delivers typed rows,
with no broker or Debezium in between. Declare the columns you want and the table's primary key:
`CREATE SOURCE orders (id BIGINT NOT NULL, ..., PRIMARY KEY (id)) FROM "postgres-cdc" (...)`.
`output.mode = 'upsert'` (the default) keeps the current row per key: a change is a full-row put,
a delete is a key-only delete, and a primary-key change deletes the old key before writing the
new row. `output.mode = 'changelog'` adds a trailing `__weight BIGINT NOT NULL` column: `+1` for
an inserted or updated-to row, `-1` for a deleted or updated-from row, so filters and
`COUNT`/`SUM`/`AVG`/`MIN`/`MAX` totals stay exact as rows change or disappear.

**Runs in:** embedded, single-node server, cluster (one node at a time: the owner of the source's home vnode; a survivor resumes from the committed slot position).
**Delivery:** at-least-once only, with checkpointing enabled; best effort and exactly-once are rejected at startup.
**Build:** `postgres-cdc` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- PostgreSQL 17 or newer, with `wal_level = logical` and a free replication slot (`max_replication_slots`, `max_wal_senders`). An older server fails with "requires PostgreSQL 17 or newer".
- A role with `REPLICATION` and `SELECT` on every declared column that can execute `pg_catalog.pg_control_system()` and `pg_catalog.pg_control_checkpoint()`. Stock PostgreSQL 17 allows this; where an administrator or a managed service has revoked them, grant `pg_monitor` or `EXECUTE` on both. The source reads the server's system identifier and timeline to bind its checkpoints to that server, and fails if it cannot.
- A publication created `FOR TABLE` exactly this one table, publishing `insert, update, delete, truncate` (the default), with no row filter. A column list is allowed. `FOR ALL TABLES` is rejected.
- An ordinary table (not partitioned, a view or a foreign table) with `REPLICA IDENTITY FULL` and a primary key that is not `DEFERRABLE`.
- With `snapshot.mode = 'initial'`: a primary server, not a standby; row-level security must not filter the role's reads (use a role with `BYPASSRLS`, or the table owner without `FORCE ROW LEVEL SECURITY`); primary-key columns with deterministic collations, the column's own collation in the index, and default operator classes.

```sql title="Prepare PostgreSQL"
ALTER TABLE public.orders REPLICA IDENTITY FULL;
CREATE PUBLICATION orders_pub FOR TABLE public.orders;
CREATE ROLE laminar LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders TO laminar;
-- Only where EXECUTE on pg_control_system() and pg_control_checkpoint() was revoked:
-- GRANT pg_monitor TO laminar;
```

#### Connection

| Option | Default | Description |
|---|---|---|
| `host` | required | Server host name. |
| `port` | `5432` | Server port, greater than 0. |
| `database` | required | Database that holds the table. |
| `username` | `postgres` | Role used for replication and the initial copy. |
| `password` | none | Role password. When checkpointing is on, write it as a `${VAR}` reference; a literal secret is rejected. |
| `ssl.mode` | `verify-full` | `verify-full` (TLS with certificate and host-name verification) or `disable` (plaintext). No other values. |
| `ssl.ca.cert.path` | none | PEM file of CA certificates that replaces the bundled public roots. Rejected with `ssl.mode = 'disable'`. Client certificates are not supported. |

#### Capture

| Option | Default | Description |
|---|---|---|
| `publication` | required | Publication name: at most 63 bytes of lower-case letters, digits and `_`, not starting with a digit. |
| `slot.name` | required | Slot prefix: at most 46 bytes of lower-case letters, digits and `_`. The source creates the slot `<slot.name>_<16 hex digits>`. Give every source its own prefix. |
| `table` | required | Captured table as `schema.table`, matched exactly as stored (case-sensitive). |
| `snapshot.mode` | `initial` | `initial` copies the table, then streams every later change. `never` streams only changes committed after the slot is created. |
| `output.mode` | `upsert` | `upsert` or `changelog`. `changelog` requires `snapshot.mode = 'initial'` and a trailing `__weight BIGINT NOT NULL` column; `__weight` is reserved in `upsert`. |
| `change.time.column` | none | A declared non-key `TIMESTAMP NOT NULL` column that the table does not have. Each row receives its transaction's commit time, deletes included. Requires `snapshot.mode = 'never'`. With a watermark on it, an `upsert` source can be the right side of a temporal join. |
| `max.buffered.bytes` | `268435456` (256 MiB) | All source memory, from 1 MiB to 4 GiB. One third holds raw WAL, one third decoded transactions, and the rest Arrow batches being built. |

Removed keys fail with a reason: `table.include`, `table.exclude` (one table per source), `start.lsn` (positions come from checkpoints and the slot), `max.buffered.events` (use `max.buffered.bytes`), `max.poll.records`, `poll.timeout.ms`, `keepalive.interval.ms`, `wal.sender.timeout.ms`, `backpressure.high.watermark`. Any other unknown key is rejected.

#### Columns and types

The declared `PRIMARY KEY` must equal the table's primary key. Declared columns may be a subset of the table's columns, matched by name; a column declared `NOT NULL` must be `NOT NULL` in PostgreSQL. In `upsert` mode a delete carries only the key, so declare non-key columns nullable (the change-time column excepted).

| PostgreSQL | Declare as |
|---|---|
| `bool` | `BOOLEAN` |
| `int2`, `int4`, `int8` | `SMALLINT`, `INT`, `BIGINT` |
| `float4`, `float8` | `REAL`, `DOUBLE` |
| `numeric(p,s)` with p at most 38 and s from 0 | `DECIMAL(p,s)`, exact; unconstrained `numeric` is rejected |
| `text`, `varchar`, `char`, `name`, `json`, `jsonb`, `uuid` | `VARCHAR` |
| `bytea` | `BYTEA` |
| `date`, `time` | `DATE`, `TIME` (microseconds) |
| `timestamp`, `timestamptz` | `TIMESTAMP` (microseconds; `timestamptz` as UTC) |

Other types, including arrays and `interval`, fail at startup.

#### Production notes

- The source records a claim in a checkpoint before it touches PostgreSQL, and creates its slot only after that checkpoint commits. Rows start flowing about two checkpoint intervals after the source starts. Creating a slot waits, without a deadline, for every running transaction that has written something; the source logs the blocking sessions every 30 seconds.
- LaminarDB never drops a slot. The slot advances only after a checkpoint commits, so WAL accumulates while a pipeline is stopped or slow, and an abandoned slot keeps WAL indefinitely. Set `max_slot_wal_keep_size`, watch `postgres_cdc_replication_lag_bytes`, and drop orphans that `postgres_cdc_orphaned_slots` reports (the log names each one with its drop statement). A slot that has lost WAL cannot resume.
- `TRUNCATE`, a change to the table's columns, types, primary key or replica identity, or a changed publication stops the source. To reset: stop the pipeline, run the `SELECT pg_drop_replication_slot('<slot>')` that the error names, delete the pipeline's checkpoints, empty the targets, and start again.
- One transaction must fit in the decoded third of `max.buffered.bytes`. A larger transaction fails the source with a message to raise `max.buffered.bytes`.
- The initial copy reads primary-key chunks of at most 65,536 rows, each in a short read-only transaction that waits at most 5 s for its `ACCESS SHARE` lock, runs each statement for at most 20 s and retries an attempt after 30 s. Keep the checkpoint timeout above 60 s while a copy runs. A restart resumes the copy from the last checkpoint; in `changelog` mode it fails closed instead when an at-least-once sink that applies changes by key reads the source.
- Checkpoints bind the server's system identifier, timeline, database, publication, table and exact slot; resuming against another server, a promoted replica or a changed publication fails.
- In a cluster, an `upsert` source may only be the right side of a temporal join (watermark on `change.time.column`) or an interval join's input whose `PRIMARY KEY` holds every join column and the watermarked column. A sink that reads the source directly is rejected: put a `CREATE STREAM` between them. Adding a source with `snapshot.mode = 'initial'` to a running cluster is rejected.
- Metrics: `postgres_cdc_events_received_total`, `postgres_cdc_bytes_received_total`, `postgres_cdc_batches_produced_total`, `postgres_cdc_inserts_total`, `postgres_cdc_updates_total`, `postgres_cdc_deletes_total`, `postgres_cdc_transactions_total`, `postgres_cdc_snapshot_rows_total`, `postgres_cdc_confirmed_flush_lsn`, `postgres_cdc_replication_lag_bytes`, `postgres_cdc_orphaned_slots`.

```sql title="Example"
CREATE SOURCE orders (
    id BIGINT NOT NULL, status VARCHAR, amount DECIMAL(12,2), updated_at TIMESTAMP,
    PRIMARY KEY (id)
) FROM "postgres-cdc" (
    'host' = 'pg', 'port' = '5432', 'database' = 'shop',
    'username' = 'laminar', 'password' = '${PG_PASSWORD}', 'ssl.mode' = 'verify-full',
    'publication' = 'orders_pub', 'slot.name' = 'laminar_orders', 'table' = 'public.orders'
);
```

### PostgreSQL sink {#postgres-sink}

Writes a stream to one PostgreSQL table: `CREATE SINK orders_mirror FROM orders INTO "postgres-sink" (...)`. `write.mode = 'append'` writes every row with binary `COPY`. `write.mode = 'upsert'` inserts or updates by `primary.key`; with `changelog.mode = 'true'` it also applies deletes and retractions, so a keyed copy or a running aggregate stays equal to its input. Each flush is one PostgreSQL transaction.

**Runs in:** embedded, single-node server, cluster (every node writes the rows it produces; `upsert` only on input placed by the sink's key).
**Delivery:** at-least-once, or best effort outside a cluster; exactly-once is rejected. A replay after a crash can repeat appended rows; keyed writes converge.
**Build:** `postgres-sink` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- The target table exists, or `auto.create.table = 'true'` and the role may create it.
- Existing tables must match the input exactly: the same column names, compatible types and nullability, no `GENERATED ALWAYS` or identity-always columns, and no required column without a default that the input does not supply. Timestamp columns use the default precision or 6.
- `upsert` needs a valid unique index (not partial, not on expressions) on exactly the `primary.key` columns.
- With `changelog.mode`, other unique or exclusion constraints must be `DEFERRABLE`; the sink defers them to the end of each flush. In a cluster no unique or exclusion constraint other than the primary key is allowed.
- The role needs `INSERT`, plus `UPDATE` and `DELETE` for `upsert`, and must be able to take a `ROW EXCLUSIVE` lock on the table.

#### Connection

| Option | Default | Description |
|---|---|---|
| `hostname` | required | Server host name. |
| `port` | `5432` | Server port, greater than 0. |
| `database` | required | Target database. |
| `username` | required | Role that writes. |
| `password` | none | Role password; a `${VAR}` reference when checkpointing is on. |
| `ssl.mode` | `verify-full` | `verify-full` or `disable`. |
| `ssl.ca.cert.path` | none | PEM file of CA certificates that replaces the bundled public roots. Rejected with `ssl.mode = 'disable'`. |
| `connect.timeout.ms` | `10000` | Connection deadline in milliseconds, greater than 0; also bounds the wait for a pooled connection. |
| `statement.timeout.ms` | `30000` | Session `statement_timeout`, from 1000 to 2147483647 milliseconds. |

#### Writes

| Option | Default | Description |
|---|---|---|
| `table.name` | required | Target table; at most 63 bytes. |
| `schema.name` | `public` | Target schema; at most 63 bytes. |
| `write.mode` | `append` | `append` (binary `COPY`) or `upsert` (`INSERT ... ON CONFLICT DO UPDATE`). `copy` is accepted for `append` and `insert` for `upsert`. |
| `primary.key` | none | Comma-separated key columns, required for `upsert`. Duplicates and empty entries are rejected; key columns must be non-nullable in the input. |
| `changelog.mode` | `false` | `true` applies changelog input: rows with `_op` (`I`, `U`, `U+`, `R`, `r` upsert; `D`, `U-` delete) or a `__weight` column. Requires `write.mode = 'upsert'`. Without it, input carrying `_op` or `__weight` is rejected. |
| `auto.create.table` | `false` | `true` creates a missing table with `NOT NULL` columns and the primary key. Any value other than `true` means false. |
| `flush.interval.ms` | `250` | Longest time rows wait before a flush, greater than 0. |

`batch.size` and `pool.size` were removed: batching follows the runtime and a fixed retained-byte limit. `sink.write.timeout.ms` is not accepted by this sink; the write deadline is `statement.timeout.ms` plus 5 s, or twice `statement.timeout.ms` plus 5 s with `changelog.mode`. Any other unknown key is rejected.

Input types: `BOOLEAN`; `TINYINT`/`SMALLINT` as `int2`; `INT` as `int4`; `BIGINT` as `int8` (unsigned values range-checked); `REAL`, `DOUBLE`; strings as `text`; binary as `bytea`; `DATE`; `DECIMAL(p,s)` as `numeric(p,s)`; `TIMESTAMP` up to microsecond precision as `timestamp`, or `timestamptz` when the type carries a zone. Other types are rejected.

#### Production notes

- The sink keeps at most 16 MiB of rows and one connection. One input batch larger than 16 MiB fails with a message to split it upstream.
- The sink paces itself by the target's measured apply rate: it flushes before a flush would take more than half of `statement.timeout.ms` and splits a flush into statements of about a quarter of it, all in one transaction. A batch is never split, so one source transaction read directly must apply within the write deadline and the checkpoint timeout.
- `upsert` and `changelog.mode` keep only the last change per key in each flush. A failed or timed-out flush stops the sink, and the pipeline replays from the last checkpoint.
- In a cluster an `upsert` sink is admitted (otherwise LDB-5035) only when each key is produced on one node at a time: input partitioned by columns that are all in `primary.key`, a global aggregate, or projections and filters over one source that runs on one node. A sink that reads a source directly is rejected; put a `CREATE STREAM` between them. Shared targets end transactions left idle for half of `statement.timeout.ms`, so a frozen node releases its row locks.
- A target that was dropped and recreated after the sink first bound it is refused at the next start.
- Metrics: `postgres_sink_records_written_total`, `postgres_sink_bytes_written_total`, `postgres_sink_batches_flushed_total`, `postgres_sink_copy_operations_total`, `postgres_sink_upsert_operations_total`, `postgres_sink_changelog_deletes_total`, `postgres_sink_errors_total`.

The example keeps per-status totals over `order_changes`, a `postgres-cdc` source declared with `output.mode = 'changelog'` and `status VARCHAR NOT NULL`. The aggregate is keyed by the sink's key, so the same SQL also runs in a cluster.

```sql title="Example"
CREATE STREAM status_totals AS
    SELECT status, SUM(qty) AS total, COUNT(*) AS orders
    FROM order_changes GROUP BY status EMIT CHANGES;

CREATE SINK status_totals_pg FROM status_totals INTO "postgres-sink" (
    'hostname' = 'pg', 'port' = '5432', 'database' = 'reporting',
    'username' = 'laminar', 'password' = '${PG_PASSWORD}',
    'table.name' = 'status_totals', 'auto.create.table' = 'true',
    'write.mode' = 'upsert', 'primary.key' = 'status', 'changelog.mode' = 'true'
);
```

### PostgreSQL lookup table {#postgres-lookup}

Enriches a stream with rows from a PostgreSQL table through a lookup join. With `strategy = 'replicated'` (the default) LaminarDB loads one consistent snapshot of the table when the pipeline starts. With `strategy = 'on-demand'` it fetches missing keys from PostgreSQL in one query per probe and keeps hot rows in a byte-bounded cache. The same connector also loads a reference table: `CREATE TABLE ... WITH ('connector' = 'postgres', ...)`. Columns come from the table's catalogue when you declare only the key.

**Runs in:** embedded, single-node server; a cluster rejects lookup joins.
**Delivery:** a replicated table works under every guarantee and keeps the rows it loaded across a restart from a checkpoint; on-demand lookups are rejected under exactly-once, because lookup results are not checkpointed.
**Build:** `postgres-cdc` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- The role needs `SELECT` on the table; a snapshot load also takes an `ACCESS SHARE` lock.
- `on-demand` needs exactly one key column, backed by a valid, ready, non-partial unique index whose only column is that key. Key types: `SMALLINT`, `INT`, `BIGINT`, `REAL`, `DOUBLE`, `BOOLEAN`, `VARCHAR`.
- A replicated snapshot maps `bool`, `int2`/`int4`/`int8`, `float4`/`float8`, `text`/`varchar`/`char`/`name`, `bytea`, `date`, `timestamp` and `timestamptz` (as UTC); declare any other column as `VARCHAR` to read its text form. `numeric` is not mapped.

| Option | Default | Description |
|---|---|---|
| `connector` | required | `postgres`. |
| `strategy` | `replicated` | `replicated` or `on-demand`, for `CREATE LOOKUP TABLE`. |
| `table` | required | `name` (schema `public`) or `schema.name`. |
| `connection` | none | PostgreSQL connection string, for example `host=pg dbname=ref user=reader`. Alias `connection_string`; set one of them, not both. It cannot be combined with `host`, `port`, `database`, `dbname`, `user`, `username`, `password` or `options`. For `on-demand` it must name a user and a database. With checkpoints, a URL's `user@host` part counts as a credential and is refused; name the role with `?user=` or `user=` in the key-value form. |
| `host` | `localhost` for `on-demand` | Server host name. |
| `port` | `5432` | Server port, greater than 0. |
| `database` | none | Database; alias `dbname`, not both. Required for `on-demand`. |
| `user` | none | Role; alias `username`, not both. Required for `on-demand`. |
| `password` | none | Role password. Accepted only in an embedded database without checkpoints: with checkpoints, as in every server, any password is refused, even a `${VAR}` reference. |
| `options` | none | PostgreSQL `options` startup string. |
| `ssl.mode` | `verify-full` | `verify-full` or `disable`. The libpq key `sslmode` is rejected. |
| `ssl.ca.cert.path` | none | PEM file of CA certificates; rejected with `ssl.mode = 'disable'`. Client certificates are not supported. |
| `pool_size` | `4` | `on-demand` connection pool size, from 1 to 64. |
| `cache.memory` | `64mb` | `on-demand` cache size in bytes, with an optional `b`, `kb`, `mb`, `gb` or `tb` suffix. |
| `cache.ttl` | none | `on-demand` cache entry lifetime in seconds. |
| `pushdown` | `auto` | `auto`, `enabled` or `disabled`. |

`cache.*` options require `strategy = 'on-demand'`, and `cache.disk` is rejected. `CREATE TABLE` rejects `refresh` and every `cache.*` option: a reference table loads one snapshot at startup.

#### Production notes

- A snapshot is read in one `REPEATABLE READ READ ONLY` transaction through a cursor, 4,096 rows and at most 64 MiB per batch, with a 10 s connect and 30 s query deadline. It is not refreshed while the pipeline runs.
- An `on-demand` fetch takes at most 4,096 keys and 4 MiB of key bytes, returns at most 64 MiB, waits at most 5 s for a pooled connection and runs for at most 30 s. A source error holds the stream back rather than dropping rows.
- Unknown keys are not rejected by this connector, so check option names carefully.
- A server stores lookup definitions with its checkpoints and refuses any secret in them, so a
  lookup table there cannot carry a password. Use a role that the PostgreSQL server admits without
  one from the LaminarDB host, or run the lookup in an embedded database without checkpoints.

```sql title="Example"
CREATE LOOKUP TABLE customers (id INT NOT NULL, name VARCHAR, PRIMARY KEY (id)) WITH (
    'connector' = 'postgres', 'strategy' = 'on-demand',
    'host' = 'pg', 'database' = 'crm', 'user' = 'reader',
    'table' = 'public.customers', 'cache.memory' = '64mb'
);
```

### MongoDB CDC source {#mongodb-cdc}

Reads one collection's change stream with the official MongoDB driver: `CREATE SOURCE users (...) FROM "mongodb-cdc" (...)`. `output.mode` chooses the row shape:

| `output.mode` | Rows |
|---|---|
| `history` (default) | One immutable record per change event, deletes and lifecycle events included, in a fixed schema. No `PRIMARY KEY` or column list is needed. |
| `document` | The current version of each document: the post-image as a keyed put, a delete as a key-only delete. |
| `changelog` | The old version (`-1`) and the new version (`+1`) of each change, with a trailing `__weight BIGINT NOT NULL`, for exact aggregates and views. |
| `insert` | One appended row per inserted document. Deletes are skipped; an update or replace stops the source. |

The `history` schema is `event_id`, `event_version`, `operation`, `database`, `collection`, `collection_uuid`, `document_key`, `full_document`, `update_description`, `event_details`, `resume_token`, `cluster_time_seconds`, `cluster_time_increment`, `wall_time`, `txn_number`, `lsid`, `snapshot_id`. Document values are canonical Extended JSON v2, and `event_id` stays the same when an event is replayed.

**Runs in:** embedded, single-node server, cluster (one node at a time; `change.time.idle.advance` only with `document` and `snapshot.mode = 'never'`, and `event.time.idle.column` is rejected).
**Delivery:** exactly-once in every mode the source runs in, on a replica set or on a sharded cluster running MongoDB 8.0 or later; otherwise at-least-once; best effort only with `snapshot.mode = 'never'`; `snapshot.mode = 'initial'` requires checkpointing. After the copy of a sharded collection, [two kinds of transaction](https://github.com/laminardb/laminardb/blob/main/crates/laminar-connectors/README.md#the-copy-of-a-sharded-collection) can still repeat rows in an append sink: one that leaves its documents as they were, and one that only inserts documents and changes their shard key.
**Build:** `mongodb-cdc` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- A replica set or sharded cluster running MongoDB 6.0 or later; a standalone server is rejected. Atlas M0 and Flex tiers are not supported, because they refuse `replSetGetConfig`.
- The collection must exist and must not be a view or a time series collection.
- Privileges: `changeStream` and `find` on the collection, `listCollections` on the database, and `replSetGetConfig` (replica set) or read on `config.version` (sharded cluster), and on `config.collections` for `snapshot.mode = 'initial'` there.
- `document`, `changelog` and `full.document.mode = 'required'` need pre- and post-images on the collection: `db.runCommand({ collMod: "users", changeStreamPreAndPostImages: { enabled: true } })`. `changelog` reads the pre-image too, so images must outlive the source's lag (`expireAfterSeconds` in the server's `changeStreamOptions`).
- `snapshot.mode = 'initial'` on a sharded cluster needs `_id` values that are unique in the whole collection; numbers of equal value count as one, whatever their type. Exactly-once `history` also needs pre-images there.

#### Connection and capture

| Option | Default | Description |
|---|---|---|
| `connection.uri` | required | MongoDB connection string. TLS is on unless the URI sets `tls=false` or `ssl=false`; `tlsInsecure=true` and `tlsAllowInvalidCertificates=true` are rejected. Credentials in the URI must be `${VAR}` references when checkpointing is on. |
| `database` | required | Database name. |
| `collection` | required | One collection; `*` is rejected. |
| `output.mode` | `history` | `history`, `document`, `changelog` or `insert`. |
| `snapshot.mode` | `never` | `never` reads changes made after the source first opens. `initial` copies the collection at a majority snapshot time, then streams every later change. `changelog` requires `initial`. |
| `full.document.mode` | `delta` | `delta` sends the update description only. `required` delivers the post-image of every change and needs pre- and post-images on the collection. `document` and `changelog` require `required`. |
| `pipeline` | none | JSON array of at most 64 stages, each exactly one `$match`, at most 256 KiB, for example `[{"$match": {"operationType": "insert"}}]`. Only with `output.mode = 'history'` and `snapshot.mode = 'never'`. |
| `max.buffered.bytes` | `67108864` (64 MiB) | Retained BSON across the reader queue and the poll buffer, from 1 MiB to 4 GiB. |

#### Columns and event time

These options apply to `document`, `changelog` and `insert`.

| Option | Default | Description |
|---|---|---|
| `objectid.columns` | none | Comma-separated `VARCHAR` columns that hold ObjectIds as lower-case hex. ObjectIds in other columns fail the batch. |
| `document.json.column` | none | A `VARCHAR` column that receives the whole document as canonical Extended JSON, for nested or mixed values. |
| `change.time.column` | none | A non-key `TIMESTAMP NOT NULL` column that receives each change's server wall time (`wallTime`). `document`, or `insert` with `snapshot.mode = 'never'`. With a watermark on it, a `document` source can be the right side of a temporal join. |
| `change.time.idle.advance` | `false` | `true` moves event time on while the collection is quiet, from the change stream's cluster time; each change's time is lifted to its cluster-time second. Requires `change.time.column`. |
| `event.time.idle.column` | none | A `TIMESTAMP` column of the document whose floor advances with the cluster time less `event.time.idle.max.lag.ms`. `insert` with `snapshot.mode = 'never'` only; not with `change.time.idle.advance`; embedded and single-node only. |
| `event.time.idle.max.lag.ms` | none | The most a document's time trails the cluster time when it is written, up to 86400000. Set together with `event.time.idle.column`. |

Declared columns name top-level fields; `_op`, `__op`, `_ts_ms`, `__ts_ms`, `__weight` and `__source_*` are reserved. `document` and `changelog` need a `PRIMARY KEY` that includes `_id` (plus every shard-key field on a sharded collection), with non-null key columns that are not `DOUBLE`, and nullable non-key columns. `insert` takes no `PRIMARY KEY`. Each column type accepts one BSON type family and never coerces: `VARCHAR` from string, `INT` from int32, `BIGINT` from int32 or int64, `DOUBLE` from double or int32, `BOOLEAN`, `DECIMAL(p,s)` from decimal128 or integers without rounding, `TIMESTAMP` from date, `BYTEA` from generic binary.

Removed keys fail with a reason: `batch.size`, `max.buffered.events`, `max.await.time.ms`, `resume.token.store`, `split.large.events`, `max.poll.records`. Any other unknown key is rejected.

#### Production notes

- A checkpointed resume token does not reserve oplog history. Size the oplog for the longest outage: a position the oplog no longer holds stops the source, and recovery means rebuilding the targets from a new snapshot.
- A missing pre- or post-image stops the source and is never treated as a delete. A drop, rename or recreate of the collection, or a different deployment behind the URI, stops the source, because checkpoints bind the deployment identity and the collection UUID.
- On a sharded cluster, keep every source running while a shard is removed. When `removeShard` reports `completed`, insert a document that passes the source's `pipeline` filter (an update would stop an `insert` source), and stop the pipeline only after a checkpoint has committed that change. On MongoDB 8.0 a restart from an older checkpoint stops the source with an error. On 6.0 and 7.0 it can skip the removed shard's unread changes without an error.
- `reshardCollection`, `unshardCollection` and `moveCollection` give the collection a new UUID and stop the source; recovery means rebuilding the targets with fresh pipeline state. Adding a shard and moving chunks are safe.
- With `snapshot.mode = 'never'`, targets rebuilt with fresh pipeline state hold only the changes made after the source first opens or, for a source added to a running cluster, after the topology change was sealed.
- While a sharded collection is copied, turn balancing off for it (`sh.disableBalancing("app.users")`): with three or more shards, a chunk that moves twice stops the copy. Do not remove a shard or change the shard key, the indexes or the collection options during the copy. The [connector guide](https://github.com/laminardb/laminardb/blob/main/crates/laminar-connectors/README.md#the-copy-of-a-sharded-collection) lists the other rules.
- A mongos returns a change only once every shard has reached its time, so a shard without writes can delay changes until its next no-op write, every 10 s by default (`periodicNoopIntervalSecs`).
- Network errors, elections and resumable server errors retry with bounded backoff. Authentication failures, rejected resume tokens, missing images and rejected options stop the source with a specific error.
- An event larger than 16 MiB, or one larger than `max.buffered.bytes`, fails the source; `$changeStreamSplitLargeEvent` is not supported.
- The initial copy reads in `_id` order at snapshot time T and must finish within the server's `minSnapshotHistoryWindowInSeconds`, on a sharded collection together with the second read that follows it; otherwise the source fails and the targets must be emptied. A restart during the copy resumes after the last checkpointed `_id`. Every output mode streams from just after T, so each write arrives once, apart from the two kinds of transaction on a sharded collection named under Delivery. Use new or empty targets.
- In a cluster a new source starts at the latest change when its first owner opens it, or copies the collection first with `snapshot.mode = 'initial'`. When the node copying it fails, another continues after the last checkpointed `_id` at the same snapshot time, within the same `minSnapshotHistoryWindowInSeconds`.
- A source added to a running cluster needs `snapshot.mode = 'never'` and starts at the position recorded when the topology change was sealed; that position must still be in the oplog.
- Metrics: `mongodb_cdc_events_received_total`, `mongodb_cdc_bytes_received_total`, `mongodb_cdc_batches_produced_total`, `mongodb_cdc_inserts_total`, `mongodb_cdc_updates_total`, `mongodb_cdc_replaces_total`, `mongodb_cdc_deletes_total`, `mongodb_cdc_lifecycle_events_total`, `mongodb_cdc_metadata_events_skipped_total`, `mongodb_cdc_reconnects_total`, `mongodb_cdc_errors_total`, `mongodb_cdc_snapshot_documents_total`, `mongodb_cdc_snapshot_in_progress`.

```sql title="Example"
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
```

### MongoDB sink {#mongodb-sink}

Writes a stream to one MongoDB collection: `CREATE SINK users_copy FROM users_history INTO "mongodb-sink" (...)`. `write.mode = 'insert'` appends documents. `write.mode = 'upsert'` replaces documents by `write.mode.key_fields`; when the input is a changelog with `__weight`, it keeps the last change per key and deletes retracted keys. `write.mode = 'cdc_replay'` applies MongoDB CDC `history` records to a copy: inserts, replaces and copied documents replace by document key, updates apply the post-image or the update description, deletes delete by key, metadata events write nothing, and destructive lifecycle events stop the sink. Time series collections take `insert` only.

**Runs in:** embedded, single-node server, cluster (`insert`, and `upsert` on input placed by its key; `cdc_replay` is rejected).
**Delivery:** exactly-once and at-least-once everywhere; best effort outside a cluster.
**Build:** `mongodb-cdc` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- MongoDB 8.0 or later, for the client-level `bulkWrite`.
- A standard collection must exist unless `auto.create = 'true'`. A collection that the sink creates has only the index on `_id`, so create it yourself, with its index, for an `upsert` that needs another one. A time series collection is created with the configured options when missing; an existing one must have the same options.
- A collection validator must be a flat `$jsonSchema` (`bsonType`, `properties`, `required`, `additionalProperties`) that the input provably satisfies; other validators are rejected.
- `cdc_replay` input must be MongoDB CDC `history` records, with no `_op` or `__weight` column.
- Input types: `BOOLEAN`, integers up to `BIGINT` (unsigned up to 32 bits), `REAL`, `DOUBLE`, strings, `DECIMAL` (exact, as `NumberDecimal`), `TIMESTAMP` (a BSON date in milliseconds), `DATE` (a BSON date at 00:00 UTC), `BYTEA` (generic binary), arrays, structs and maps with text keys (both as documents), and nulls. `TIME`, `INTERVAL` and unsigned 64-bit integers are rejected, also inside a nested value.
- A `DECIMAL` may have at most 34 digits, the most that BSON holds. A bare `DECIMAL` has 38 and `SUM` adds 10, so cast a wider value, for example `CAST(total AS DECIMAL(34, 2))`.
- A nested value cannot be an `upsert` key, and `_id` cannot be an array.

#### Connection and writes

| Option | Default | Description |
|---|---|---|
| `connection.uri` | required | MongoDB connection string, with the same TLS rules as the CDC source. |
| `database` | required | Target database. |
| `collection` | required | Target collection; `*` is rejected. |
| `write.mode` | `insert` | `insert`, `upsert` or `cdc_replay` (also `cdc-replay`), lower case. |
| `write.mode.key_fields` | none | Comma-separated top-level fields that identify a document; required for `upsert` and only valid with it. Fields must be unique, non-nullable in the input, must not start with `$` or contain `.`, and cannot be `_op` or `__weight`. |
| `replay.source.namespace` | the target `database.collection` | `<database>.<collection>` whose history records apply to this target. Only with `cdc_replay`. |
| `auto.create` | `false` | `true` creates a missing standard collection. |
| `flush.interval.ms` | `250` | Longest time rows wait before a flush, greater than 0. |
| `sink.write.timeout.ms` | `30000` | Deadline for one flush, at least 100 milliseconds. |

#### Time series

| Option | Default | Description |
|---|---|---|
| `timeseries.time_field` | none | Makes the target a time series collection. Names a non-nullable `TIMESTAMP` input column. |
| `timeseries.meta_field` | none | Metadata field; must be an input column and not `_id`. |
| `timeseries.granularity` | `seconds` | `seconds`, `minutes`, `hours` or `custom`. |
| `timeseries.bucket_max_span_seconds` | none | Required with `custom`, and only valid with it. From 1 to 31536000, equal to `timeseries.bucket_rounding_seconds`. |
| `timeseries.bucket_rounding_seconds` | none | Required with `custom`, and only valid with it. Equal to `timeseries.bucket_max_span_seconds`. |
| `timeseries.expire_after_seconds` | none | Automatic expiry of documents, in seconds. |

Every other `timeseries.*` key requires `timeseries.time_field`. `batch.size` and `write_concern.timeout_ms` were removed; any other unknown key is rejected.

#### Exactly-once {#mongodb-sink-exactly-once}

Under exactly-once delivery the documents of a checkpoint wait inside the checkpoint. They reach the collection after it commits, in a transaction that also advances the sink's record in `commit.collection`. Every write of the checkpoint is applied once, whatever fails, and readers see it one checkpoint later. `upsert` keeps only the last write of each key in a checkpoint, so readers and change streams do not see the ones before it. In a cluster the leader publishes the documents of every node. A checkpoint of more than 16 MiB, or more than the server's cache can hold, takes several transactions, so readers can see a part of it first.

| Option | Default | Description |
|---|---|---|
| `commit.collection` | `laminardb_commits` | Collection of the target database that records the last checkpoint of every sink. Created when missing; it must differ from `collection` and must not be capped. |
| `epoch.max.bytes` | `67108864` | Most output one node may add to a checkpoint, from 1 to 268435456 bytes of BSON, with 128 bytes added per write. `upsert` counts only the last write of each key. A checkpoint over the bound fails. |

Both options are rejected under a weaker guarantee. Exactly-once also needs:

- a replica set or a sharded cluster, because a standalone server has no transactions;
- an ordinary target collection: not a time series and not capped;
- for `upsert`, a simple default collation and an index that starts with the key fields (simple collation, no partial filter, not hidden);
- for `upsert`, all key fields and the simple collation in every unique index except the one on `_id`;
- for `upsert`, no `_id` column in the input unless `_id` is the only key field.

In production:

- A row that MongoDB refuses after its checkpoint has committed, for example by a new validator or a unique index, stops the pipeline. The log names the write, and so does the next start. The checkpoint keeps the row; make the collection accept it and start the pipeline again.
- Keep the documents of `commit.collection` as long as the pipeline exists. Without its record a sink stops, because it cannot tell what is published.
- `sink.write.timeout.ms` also bounds one attempt to publish a checkpoint. The next attempt continues after the transactions already committed. `flush.interval.ms` has no effect.
- A checkpoint also fails when its compressed output is over 16 MiB on one node, or over 64 MiB across all nodes for one sink. Checkpoint more often then.
- In a cluster only the leader's write metrics grow. Create the sink only when every node runs a release that supports it: 0.47.0 and earlier refuse it.

#### Production notes

- Writes use write concern `majority` with journaling; this is not configurable.
- Fixed limits: 16 MiB of buffered rows, a 64 MiB working set per bulk write, 16 MiB per document (4 MiB for time series collections) and 1,000 documents per flush. A flush is one ordered bulk write; `insert` and `upsert` documents that do not fit one working set go out in several. A row whose nested values hold more than about 400,000 numbers does not fit at all and stops the sink.
- A flush that exceeds `sink.write.timeout.ms` has an unknown outcome: the writer is retired and the pipeline replays from the last checkpoint. A `bulkWrite` already sent by a crashed process can still complete on the server after the restarted process writes.
- At-least-once writes are not transactional. In a cluster, a write sent shortly before a node's lease expired can land after its successor's write of the same key and leave the older value until that key's next change.
- In a cluster the input of `upsert` must produce each key on one node at a time (otherwise LDB-5035), and key fields with microsecond or nanosecond timestamps are rejected; cast them to milliseconds. At-least-once, the target also needs a simple default collation and a unique index on exactly the key fields with the simple collation and no partial filter (`_id` alone qualifies).
- The collection's identity and validator are checked before every flush, and before every checkpoint under exactly-once. A change of either stops the sink, also after a restart. Restore a changed validator and start the pipeline again. Under exactly-once, a collection that was recreated or resharded needs a new pipeline, with a new checkpoint location and an empty collection.
- Metrics: `mongodb_sink_records_written_total`, `mongodb_sink_bytes_written_total`, `mongodb_sink_batches_flushed_total`, `mongodb_sink_bulk_writes_total`, `mongodb_sink_inserts_total`, `mongodb_sink_upserts_total`, `mongodb_sink_deletes_total`, `mongodb_sink_errors_total`.

```sql title="Example"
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

### MongoDB lookup table {#mongodb-lookup}

Enriches a stream with documents from a MongoDB collection through a lookup join. Only `strategy = 'on-demand'` is available: missing keys are fetched with one `$in` query per probe and projected into the declared columns, and hot rows stay in a byte-bounded cache.

**Runs in:** embedded, single-node server; a cluster rejects lookup joins.
**Delivery:** at-least-once or best effort; rejected under exactly-once, because lookup results are not checkpointed.
**Build:** `mongodb-cdc` feature, on by default; included in every release binary and the Docker image.

#### Prerequisites

- Exactly one `PRIMARY KEY` column, backed by a unique index on that field that is not hidden, not partial and has no collation, or by the `_id` index.
- Column types `INT`, `BIGINT`, `DOUBLE`, `BOOLEAN` and `VARCHAR` only. Declare the columns, unless the collection has a flat, closed `$jsonSchema` validator to read them from. A field that the validator gives the type `decimal` needs a declared, nullable column of any of these types except `BOOLEAN`, so it cannot be the key.
- A sharded cluster reached through `mongos` is rejected.

| Option | Default | Description |
|---|---|---|
| `connector` | required | `mongodb`. |
| `strategy` | `replicated` | Set `on-demand`. MongoDB has no snapshot loader, so the default `replicated` fails. |
| `connection.uri` | required | MongoDB connection string, with the same TLS rules as the CDC source. With checkpoints, as in every server, credentials in the URI are refused, even as `${VAR}` references. |
| `database` | required | Database name. |
| `collection` | required | Collection name; `*` is rejected. |
| `cache.memory` | `64mb` | Cache size in bytes, with an optional `b`, `kb`, `mb`, `gb` or `tb` suffix. |
| `cache.ttl` | none | Cache entry lifetime in seconds. |
| `pushdown` | `auto` | `auto`, `enabled` or `disabled`. |

Other connector keys are rejected.

#### Production notes

- One fetch takes at most 4,096 keys and 4 MiB of key bytes, sends at most an 8 MiB command, returns at most 64 MiB and runs for at most 25 s on the server.
- Number keys match by value, whatever type of number the document stores, `NumberDecimal` included. An array never matches.
- A `NumberDecimal` value is read into `DOUBLE` as the nearest double, into `INT` or `BIGINT` if it is a whole number that fits, and into `VARCHAR` as text.
- A missing field, or a `NumberDecimal` that the column cannot hold, is NULL; in a `NOT NULL` column it fails the fetch.
- A source error holds the stream back rather than dropping rows.
- The cache holds at most `cache.memory` bytes (64 MiB unless set); with `cache.ttl` set, entries expire after that many seconds, otherwise they stay until evicted.

```sql title="Example"
CREATE LOOKUP TABLE customers (id VARCHAR NOT NULL, name VARCHAR, PRIMARY KEY (id)) WITH (
    'connector' = 'mongodb', 'strategy' = 'on-demand',
    'connection.uri' = 'mongodb://db1,db2,db3/?replicaSet=rs0',
    'database' = 'crm', 'collection' = 'customers', 'cache.memory' = '64mb'
);
```
