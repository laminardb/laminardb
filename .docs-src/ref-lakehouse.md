### Delta Lake source {#delta-source}

Reads a Delta table and turns it into a stream of changes. With `read.mode = 'changes'` (the
default) it emits the table's current rows and then follows the Delta change data feed, commit by
commit. With `read.mode = 'snapshot'` it emits one snapshot and finishes. Every row carries a
`__weight BIGINT NOT NULL` column: `+1` for an insert or the new image of an update, `-1` for a
delete or the old image of an update. The SQL shape is
`CREATE SOURCE orders FROM "delta-lake" ('table.path' = 's3://lake/orders')`; omit the columns to
take them from the table, or declare them, `__weight BIGINT NOT NULL` included, in which case
each declared column must exist in the table with the same type.

**Runs in:** embedded, single-node server, cluster (`read.mode = 'changes'` on an object-store or Unity Catalog table only, read by one node at a time: the owner of the source's home vnode, with a survivor resuming from the committed version).
**Delivery:** exactly-once, at-least-once or best effort with `read.mode = 'changes'`; at-least-once or best effort with `read.mode = 'snapshot'`. A cluster runs at-least-once or exactly-once only. The output is a changelog, so every sink downstream must accept retractions.
**Build:** `delta` feature, on by default; in every release binary and the Docker image.

#### Table and reading

| Option | Default | Description |
|---|---|---|
| `table.path` | required | Table location: a local path, an absolute `file://` URL, or `s3://`, `s3a://`, `gs://`, `gcs://`, `az://`, `abfs://`, `abfss://`, `wasb://` or `wasbs://` (see [object storage](#object-storage)). With `catalog.type = 'unity'`, the Unity Catalog name `uc://<catalog>.<schema>.<table>`. With `catalog.type = 'glue'`, the table name in the AWS Glue Data Catalog. |
| `read.mode` | `changes` | `changes` or `snapshot`, case-insensitive. `changes` emits the starting rows and then every later commit; `snapshot` emits one snapshot of the latest version and then finishes. |
| `starting.version` | none | `changes` only; rejected with `snapshot`. Unset: the first start emits the table as it is then (as inserts), followed by every later change. `latest`: only changes committed after the first start. A version number: the changes from that version on, inclusive, without a snapshot. After a restart the source always resumes from its checkpoint, whatever this says. |
| `poll.interval.ms` | `1000` | Milliseconds between checks for a new table version; greater than 0. |
| `storage.<key>` | none | Object-store option, passed with the `storage.` prefix removed, for example `storage.aws_region`. Any key the provider accepts; secret keys such as `storage.aws_secret_access_key` as `${VAR}` references. See [object storage](#object-storage). |

`cdf.enabled`, `partition.filter` and `schema.evolution.action` are rejected. Other unknown keys
are ignored, so check spelling.

#### Catalogues

| Option | Default | Description |
|---|---|---|
| `catalog.type` | `none` | `none`, `glue` (AWS Glue Data Catalog) or `unity` (Unity Catalog), case-insensitive. |
| `catalog.database` | none | Glue database. Required with `glue`. |
| `catalog.name` | none | Unity Catalog catalogue name; with Glue, the Glue catalogue id. Required with `unity`. |
| `catalog.schema` | none | Unity Catalog schema name. Required with `unity`. |
| `catalog.workspace_url` | none | Databricks workspace URL or open-source Unity Catalog server URL. Required with `unity`. Must be `https`; `http` is accepted only for a loopback host. |
| `catalog.access_token` | none | Unity Catalog personal access token or service principal token. Set this or the client id and secret, not both. When checkpointing is on, as in every server and cluster, write it as a `${VAR}` reference; a literal value is rejected. |
| `catalog.client_id` | none | Databricks OAuth machine-to-machine client id; goes with `catalog.client_secret`. The client fetches and renews tokens. |
| `catalog.client_secret` | none | Secret for `catalog.client_id`. When checkpointing is on, as in every server and cluster, write it as a `${VAR}` reference; a literal value is rejected. |
| `catalog.storage.credentials` | `vended` | `vended`: temporary table-scoped credentials from Unity Catalog, renewed 10 minutes before they expire (the metastore must allow external data access). `configured`: use the `storage.*` options or the platform identity. |

#### Production notes

- The change feed needs `delta.enableChangeDataFeed = true` on the table for every version it reads, and a table without column mapping. Snapshot reads also handle column mapping and deletion vectors.
- The source never skips history. If a commit or file it needs has been vacuumed or has expired from the log, the source stops. Keep `delta.logRetentionDuration` and `delta.deletedFileRetentionDuration` longer than the longest outage you plan to recover from.
- The column set is fixed when the source is created. A schema change on the table stops the source; drop and recreate the pipeline to take the new schema. A replaced table (a new table id) or a log that moves backwards also stops it.
- The source reads in units of one commit, or one data file of the starting snapshot, and a checkpoint waits for the current unit to finish. Set `[checkpoint] timeout` longer than the time to read the largest commit or file. One scan plans at most 64 commits.
- At most 256 MiB of decoded rows wait in the reader; a single decoded batch larger than that fails the read.
- Downstream sinks must accept retractions: the Delta Lake sink (`append` writes the `__weight` column into the table; `upsert` applies the changes), and the upsert forms of the PostgreSQL, MongoDB and Kafka sinks. The Iceberg and files sinks refuse this source.
- In a cluster, a local path is rejected (it lives on one node), a table addressed through the AWS Glue Data Catalog is rejected, `read.mode = 'snapshot'` is rejected, and the source cannot be added to a cluster that is already running.
- Unity Catalog: external Delta tables can be read; managed tables can be read only with `vended` credentials. Catalogue requests time out after 30 seconds.

The example follows changes committed from now on to a table that has the change data feed
turned on (`ALTER TABLE orders SET TBLPROPERTIES (delta.enableChangeDataFeed = true)` in Spark or
Databricks). Credentials come from the environment or the platform identity.

```sql title="Example"
CREATE SOURCE orders FROM "delta-lake" (
    'table.path' = 's3://lake/orders',
    'starting.version' = 'latest',
    'poll.interval.ms' = '1000',
    'storage.aws_region' = 'eu-west-1'
);
```

### Delta Lake sink {#delta-sink}

Writes a stream to a Delta table:
`CREATE SINK orders_lake FROM orders_clean INTO "delta-lake" ('table.path' = 's3://lake/orders')`.
`write.mode = 'append'` (the default) adds rows. `upsert` (alias `merge`) reduces the changes of
each flush to the last change per key and applies them with one Delta `MERGE`. `overwrite`
replaces the whole table at every flush. Under at-least-once each flush with data is one Delta
commit, at most about 5 seconds apart while data arrives; under exactly-once the sink stages
Parquet files during each checkpoint and publishes the files of every node in one Delta commit.

**Runs in:** embedded, single-node server, cluster (`append` to an object-store or Unity Catalog table only, every node writing its own rows; `upsert`, `overwrite`, local paths and AWS Glue Data Catalog tables are rejected).
**Delivery:** exactly-once with `write.mode = 'append'` (in a cluster only on an `s3://` or `s3a://` table); at-least-once and best effort in every write mode. A cluster runs at-least-once or exactly-once only.
**Build:** `delta` feature, on by default; in every release binary and the Docker image.

#### Table and writes

| Option | Default | Description |
|---|---|---|
| `table.path` | required | Table location, as for the [Delta Lake source](#delta-source): a local path, `file://`, an object-store URL, `uc://<catalog>.<schema>.<table>` with Unity Catalog, or a table name with the AWS Glue Data Catalog. |
| `write.mode` | `append` | `append`, `overwrite`, or `upsert` (alias `merge`), case-insensitive. Exactly-once accepts only `append`. |
| `merge.key.columns` | none | Comma-separated key columns. Required with `upsert`. Each key column must exist and be `NOT NULL`, because a `MERGE` never matches a null key. |
| `partition.columns` | none | Comma-separated partition columns for a table the sink creates. On an existing table a non-empty value must equal the table's partitioning exactly; leave it empty to use the table's own. |
| `auto.create` | `false` (`true` when `catalog.storage.location` is set) | `true` creates the table when it does not exist. Without it, `CREATE SINK` fails on a missing table. A table the sink has committed to once is never created again. |
| `schema.evolution` | `false` | `true` or `false`, lower case. When `true`, stream columns missing from the table are added, and nullable table columns missing from the stream are allowed; column types must still match. Ignored under exactly-once, which needs the stream and the table to have exactly the same columns. |
| `target.file.size` | `134217728` (128 MiB) | Target data file size in bytes, greater than 0. The sink also flushes when its buffer reaches this size, measured as in-memory Arrow bytes, so files are usually smaller. |
| `max.buffer.records` | `100000` | Flush when this many rows are buffered; greater than 0. |
| `max.buffer.duration.ms` | `60000` | Flush when the oldest buffered row is this old, checked as each batch arrives. |
| `write.timeout.ms` | `30000` | Limit for one write, including reopening the table and retrying a conflicting commit; at least 5000. |
| `storage.<key>` | none | Object-store option with the `storage.` prefix removed; secret keys as `${VAR}` references. See [object storage](#object-storage). |
| `sink.write.timeout.ms` | value of `write.timeout.ms` | Runtime limit for one write call, in milliseconds; greater than 0. |

#### Parquet

| Option | Default | Description |
|---|---|---|
| `parquet.compression` | `zstd` | `zstd`, `snappy`, `lz4` (written as LZ4_RAW), `gzip`, `none` or `uncompressed`, case-insensitive. |
| `parquet.compression.level` | `1` | Compression level for `zstd` and `gzip`; ignored by other codecs. Checked when the sink is created. |
| `parquet.dictionary.enabled` | `true` | `true` (any case) enables dictionary encoding; any other value disables it. |
| `parquet.statistics` | `page` | `none`, `chunk` or `page`. |
| `parquet.bloom.filter.columns` | none | Comma-separated columns that get Bloom filters. |
| `parquet.bloom.filter.fpp` | `0.01` | Bloom filter false-positive probability, strictly between 0 and 1. |
| `parquet.bloom.filter.ndv` | `0` | Expected distinct values per Bloom filter; `0` keeps the Parquet default. |
| `parquet.max.row.group.size` | `1000000` | Maximum rows (not bytes) per row group; greater than 0. |

#### Catalogues

| Option | Default | Description |
|---|---|---|
| `catalog.type` | `none` | `none`, `glue` or `unity`, case-insensitive. |
| `catalog.database` | none | Glue database. Required with `glue`. |
| `catalog.name` | none | Unity Catalog catalogue name (with Glue, the Glue catalogue id). Required with `catalog.storage.location`. |
| `catalog.schema` | none | Unity Catalog schema name. Required with `catalog.storage.location`. |
| `catalog.workspace_url` | none | Databricks workspace or Unity Catalog server URL. Required with `unity`; `https`, or `http` for a loopback host. |
| `catalog.access_token` | none | Unity Catalog token. Set this or the client id and secret, not both. When checkpointing is on, as in every server and cluster, write it as a `${VAR}` reference; a literal value is rejected. |
| `catalog.client_id` | none | Databricks OAuth machine-to-machine client id, with `catalog.client_secret`. Cannot register tables. |
| `catalog.client_secret` | none | Secret for `catalog.client_id`. When checkpointing is on, as in every server and cluster, write it as a `${VAR}` reference; a literal value is rejected. |
| `catalog.storage.credentials` | `vended` | `vended`: temporary table-scoped credentials from Unity Catalog (read and write), renewed before they expire. `configured`: use `storage.*` or the platform identity. |
| `catalog.storage.location` | none | Storage URL at which to register a Unity Catalog external table when it does not exist yet. Needs `catalog.name`, `catalog.schema` and `catalog.access_token`. Registering an existing table is not an error. |

With the AWS Glue Data Catalog, the table location is resolved with the AWS SDK's default
credential chain; `storage.*` options apply to the table's files.

#### Delivery by configuration

| `write.mode` and table | Embedded and single-node | Cluster |
|---|---|---|
| `append` on `s3://` or `s3a://` | exactly-once, at-least-once, best effort | exactly-once, at-least-once |
| `append` on `gs://`, Azure or `uc://` | exactly-once, at-least-once, best effort | at-least-once |
| `append` on a local path or a Glue table | exactly-once, at-least-once, best effort | rejected |
| `upsert` | at-least-once, best effort | rejected |
| `overwrite` | at-least-once, best effort; input must be append-only | rejected |

#### Production notes

- Exactly-once requirements: `write.mode = 'append'`; the stream's columns equal the table's exactly; a deleted-file retention (`delta.deletedFileRetentionDuration`) of at least 7 days; no `delta.setTransactionRetentionDuration` property; no CHECK constraints, column invariants or generated columns; at most 4096 data files per checkpoint. Single-node and embedded exactly-once also need a local `file://` checkpoint (LDB-0014).
- On S3 commits use S3 conditional writes, not a lock table: DynamoDB locking (`aws_s3_locking_provider`, `dynamodb_table_name`, `AWS_S3_LOCKING_PROVIDER`, `DELTA_DYNAMO_TABLE_NAME`) is rejected on every S3 Delta table. Exactly-once also needs `aws_conditional_put` unset or `etag` and `aws_s3_allow_unsafe_rename` off, and a custom S3 endpoint (MinIO, SeaweedFS, R2) must pass a conditional-create test when the sink starts.
- Exactly-once publication sets its own HTTP limits (30 s per request, 10 s to connect, no HTTP retries); `timeout`, `connect_timeout`, `max_retries`, `retry_timeout` and `max_backoff` storage options are replaced for it.
- `overwrite` replaces the entire table at every flush, and flushes happen at least every 5 seconds, so the table holds only the rows of the last flush.
- With changelog input (a Delta Lake source, or an aggregate with `EMIT CHANGES`), `append` writes each change as a row that keeps its `__weight` column, so the table becomes a change log; the table and the stream must both have `__weight BIGINT NOT NULL` or both lack it. Use `upsert` to keep current rows instead.
- Under at-least-once the in-memory backlog is capped at four times `max.buffer.records` rows or four times `target.file.size` bytes (or one batch, if larger). A write past the cap fails with "delta sink buffer full", and the pipeline recovers from its last checkpoint (best effort drops those rows). Under exactly-once a full buffer is written as a staged file that becomes visible at the next checkpoint.
- Column-mapped tables (`delta.columnMapping.mode` other than `none`) are rejected. A nullable stream column cannot write a `NOT NULL` table column; cast types in the query that feeds the sink.
- The sink does not compact, `OPTIMIZE` or `VACUUM`; it writes Delta checkpoints when the table's `checkpointInterval` falls due. Run maintenance outside LaminarDB. Files from an aborted exactly-once epoch are left for `VACUUM`.

```sql title="Example"
CREATE SINK trades_lake FROM trades_enriched INTO "delta-lake" (
    'table.path' = 's3://lake/trades',
    'write.mode' = 'append',
    'partition.columns' = 'trade_date',
    'auto.create' = 'true',
    'parquet.compression' = 'zstd',
    'storage.aws_region' = 'eu-west-1'
);
```

### Delta Lake lookup table {#delta-lookup}

Enriches a stream from a Delta table through a lookup join. With `strategy = 'replicated'` (the
default) LaminarDB loads the latest version of the table when the pipeline starts. With
`strategy = 'on-demand'` it fetches missing keys with one key-filtered read per probe, pruned by
partition and file statistics, and keeps hot rows in a byte-bounded cache. The same connector
loads a reference table:
`CREATE TABLE instruments (isin VARCHAR PRIMARY KEY, ...) WITH (connector = 'delta-lake', "table.path" = 's3://lake/instruments')`.

**Runs in:** embedded, single-node server; a cluster rejects `CREATE LOOKUP TABLE` and connector-backed `CREATE TABLE`.
**Delivery:** a replicated table works under every guarantee; on-demand lookups are rejected under exactly-once, because lookup results are not checkpointed.
**Build:** `delta` feature, on by default; in every release binary and the Docker image.

| Option | Default | Description |
|---|---|---|
| `connector` | required | `delta-lake`. |
| `strategy` | `replicated` | `replicated` or `on-demand`. |
| `table.path` | required | Table location, as for the [Delta Lake source](#delta-source). |
| `catalog.type`, `catalog.database`, `catalog.name`, `catalog.schema`, `catalog.workspace_url`, `catalog.access_token`, `catalog.client_id`, `catalog.client_secret`, `catalog.storage.credentials` | as for the source | As for the [Delta Lake source](#delta-source). `on-demand` rejects `catalog.storage.credentials = 'vended'`, because it cannot renew vended credentials; set `configured`, or use `replicated`. |
| `storage.<key>` | none | Object-store option. See [object storage](#object-storage). |
| `cache.memory` | `64mb` | `on-demand` cache size in bytes, with an optional `b`, `kb`, `mb`, `gb` or `tb` suffix (multiples of 1024). |
| `cache.ttl` | none | `on-demand` cache entry lifetime in whole seconds. Without it entries stay until evicted. |
| `pushdown` | `auto` | `auto`, `enabled` (`true`, `on`) or `disabled` (`false`, `off`): whether filters on the lookup table go to the connector. |

Declare exactly one primary-key column, `NOT NULL`. Declare the columns you need (each must exist
in the table with the same type), or declare only `PRIMARY KEY (...)` to take every column from
the table. `cache.*` options need `strategy = 'on-demand'`, and `cache.disk` is rejected.
`CREATE TABLE` rejects `refresh`, `storage` and every `cache.*` option, and in `CREATE TABLE` a
dotted option name is written as a double-quoted identifier such as `"table.path"`.

#### Production notes

- A replicated table is read once, when the pipeline starts, and is not refreshed while it runs.
- An on-demand table runs at most 16 fetches at a time, and a fetch reads every file whose partition values and statistics may hold a requested key. LaminarDB logs a warning when the table is not partitioned on the lookup key.
- In a database with checkpointing, which includes every server, a lookup or reference table cannot carry a secret-named option (for example `catalog.access_token`, `catalog.client_secret` or `storage.aws_secret_access_key`), not even as a `${VAR}` reference. Give storage credentials through the environment or the platform identity. Unity Catalog authentication has no environment fallback, so Unity Catalog tables can back a lookup only in an embedded database without checkpointing.
- Option names are not checked against a list; a misspelt key is ignored.

```sql title="Example"
CREATE LOOKUP TABLE instruments (
    isin VARCHAR NOT NULL, issuer VARCHAR, currency VARCHAR, PRIMARY KEY (isin)
) WITH (
    'connector' = 'delta-lake', 'strategy' = 'on-demand',
    'table.path' = 's3://lake/instruments', 'storage.aws_region' = 'eu-west-1',
    'cache.memory' = '128mb', 'cache.ttl' = '300'
);
```

### Apache Iceberg source {#iceberg-source}

Reads one Iceberg table through an Iceberg REST catalogue:
`CREATE SOURCE events (id BIGINT NOT NULL) FROM ICEBERG (...)`. `read.mode = 'snapshot'` (the
default) reads one snapshot and finishes. `read.mode = 'append'` reads a starting snapshot and
then follows each new append-only snapshot, data file by data file. Omit the columns to take them
from the table, list them in `projection`, or declare them; declared columns must exist in the
table with the same type, and a column declared `NOT NULL` must be required in the table.

**Runs in:** embedded, single-node server, cluster (`read.mode = 'append'` with `read.splits` only; each split is read by the owner of its vnode).
**Delivery:** `append`: exactly-once, at-least-once or best effort, and in a cluster exactly-once or at-least-once. `snapshot` (the default): best effort only, so it is rejected under the server's default `at_least_once`; set `read.mode = 'append'` for a durable pipeline.
**Build:** `iceberg` feature, on by default: REST catalogue with S3 and local storage, in every release binary and the Docker image. Google Cloud Storage needs the `iceberg-gcs` feature and Azure needs `iceberg-azure`; of the published builds only the x86_64 Linux (glibc) binary has them.

#### Catalogue

These options apply to the source, the [sink](#iceberg-sink) and [lookup tables](#iceberg-lookup).

| Option | Default | Description |
|---|---|---|
| `catalog.uri` | required | REST catalogue base URL: absolute `http` or `https`, without credentials, query or fragment. |
| `catalog.warehouse` | required | Warehouse location (`s3://bucket/path`, `gs://...`, `abfss://filesystem@account.dfs.core.windows.net/path`, `file:///path`) or a warehouse name, as Apache Polaris and Lakekeeper use. Alias `warehouse`; set one, not both. Azure warehouses must be fully qualified `abfs[s]://` or `wasb[s]://` URLs. |
| `namespace` | required | Namespace; dots separate levels, as in `analytics.raw`. |
| `table.name` | required | Table name. |
| `catalog.type` | `rest` | Only `rest` works. `glue`, `hms`, `s3tables` and `sql` are accepted as names but fail in every build. |
| `catalog.prefix` | none | REST path prefix, sent as the `prefix` property. |
| `catalog.auth.type` | `none` | `none`, `bearer` (alias `token`) or `oauth2` (alias `oauth`). Unset, it is `bearer` when `catalog.property.token` is set and `oauth2` when `catalog.property.credential` is set. `bearer` needs `catalog.property.token` and no `credential`; `oauth2` needs `catalog.property.credential` and no `token`. |
| `catalog.oauth2.server_uri` | `<catalog.uri>/v1/oauth/tokens` | OAuth2 token endpoint; `oauth2` only. No embedded credentials. |
| `catalog.oauth2.client_id` | none | OAuth2 client id; `oauth2` only. Without it, `catalog.property.credential` is read as `client_id:client_secret`. |
| `catalog.oauth2.scope` | `catalog` | OAuth2 scope; `oauth2` only. LaminarDB uses the client-credentials grant and accepts bearer tokens only. |
| `catalog.access_delegation` | `false` | `true` is rejected: vended credentials and remote signing are not supported. |
| `catalog.connect_timeout` | `10s` | Catalogue connection limit, at most 86400 s. |
| `catalog.request_timeout` | `30s` | Limit for one catalogue request, including loading and creating a table; at most 86400 s. |
| `catalog.commit_timeout` | `120s` | Limit for one catalogue commit, retries included; at most 86400 s. |
| `catalog.property.<key>` | none | REST client property: `token`, `credential`, `header.<name>` (an extra HTTP header), `scope`, `audience`, `resource`. At most 256 entries and 1 MiB. `header.authorization`, `header.idempotency-key`, `header.x-iceberg-access-delegation`, `disable-header-redaction = true` and `s3.remote-signing-enabled = true` are rejected. When checkpointing is on, as in every server and cluster, `token` and `credential` must be `${VAR}` references. |
| `table.ref` | `main` | Branch or tag to read. The source fails if the ref disappears. |

Durations are an integer with `ms`, `s` or `m`; a bare number means milliseconds. Enumerated
values are case-insensitive.

#### Storage

| Option | Default | Description |
|---|---|---|
| `storage.type` | from the warehouse URL | `s3` (alias `s3a`), `gcs` (`gs`), `azure` (`azdls`, `adls`, `blob`, `abfs`, `abfss`, `wasb`, `wasbs`) or `fs` (`file`, `filesystem`). Required when the warehouse is a name; without it the connector fails with LDB-5100 "cannot infer storage backend from catalog warehouse". |
| `storage.endpoint` | none | S3 endpoint (MinIO, SeaweedFS, R2) or GCS service URL. Rejected for Azure, whose endpoint comes from the URL, and for `fs`. No embedded credentials. |
| `storage.region` | none | S3 region; S3 only. |
| `storage.path_style` | `false` | `true` for path-style S3 addressing (MinIO, SeaweedFS); S3 only. |
| `storage.encryption` | `none` | `none`, `sse` (`sse-s3`) or `kms` (`sse-kms`); S3 only. |
| `storage.kms_key` | none | KMS key id. Required with `kms`, rejected otherwise. |
| `storage.request_timeout` | `30s` | Limit for one storage request, at most 86400 s. |
| `storage.connect_timeout` | `10s` | Storage connection limit, at most 86400 s. |
| `storage.property.<key>` | none | Storage client property, for example `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `client.assume-role.arn`, `gcs.credentials-json`, `adls.account-name`, `adls.account-key`, `adls.sas-token`, `adls.tenant-id`, `adls.client-id`, `adls.client-secret`. At most 256 entries and 1 MiB. Keys that belong to the catalogue (`token`, `credential`, `uri`, `warehouse`, `prefix`, `header.*`) are rejected. When checkpointing is on, as in every server and cluster, secret values (`s3.secret-access-key`, `s3.session-token`, `gcs.credentials-json`, `adls.account-key`, `adls.sas-token`, `adls.client-secret`) must be `${VAR}` references. |

Without `storage.property.*` credentials the storage client reads its environment, profile and
instance metadata; `s3.disable-config-load`, `s3.disable-ec2-metadata`, `gcs.disable-config-load`
and `gcs.disable-vm-metadata` turn that off. Storage credentials that the catalogue server returns
are rejected with LDB-ICEBERG-VENDED-CREDENTIALS-UNSUPPORTED: configure them locally.

#### Reading

| Option | Default | Description |
|---|---|---|
| `read.mode` | `snapshot` | `snapshot` or `append` (alias `incremental`). `changelog` (alias `cdc`) is rejected with LDB-ICEBERG-CHANGELOG-UNSUPPORTED. |
| `read.bootstrap` | `initial` | `append` only. `initial` (aliases `snapshot`, `current`) emits the starting snapshot first; `none` (alias `skip`) starts after it. |
| `read.splits` | none | `append` only. 1 to 65535: data files are spread over this many splits by path. In a cluster each split is read by the owner of its vnode. Not the Iceberg split size. |
| `start.snapshot.id` | current snapshot | Snapshot to read in `snapshot` mode, or to start from in `append` mode. Alias `snapshot.id`; set one, not both. |
| `poll.interval` | `60s` | `append` metadata poll interval. Alias `poll.interval.ms`, in milliseconds. |
| `projection` | all columns | Comma-separated column names, at most 1024. Alias `select.columns`. |
| `filter` | none | Row filter for the scan, written as a predicate in the Iceberg Rust library's JSON form (not SQL). Invalid JSON fails with LDB-ICEBERG-FILTER-SYNTAX, and a predicate that does not fit the snapshot's schema with LDB-ICEBERG-FILTER-BIND. A `WHERE` clause in the stream that reads the source is usually simpler. |
| `read.max.snapshots.per.poll` | `1024` | Snapshots processed per poll; more fails with LDB-ICEBERG-APPEND-SNAPSHOT-LIMIT. |
| `read.max.planned.files` | `65536` | Data files one plan may hold; more fails with LDB-ICEBERG-APPEND-FILE-LIMIT. |
| `read.max.manifest.list.bytes` | `67108864` | Largest manifest list, in bytes. |
| `read.max.manifest.bytes` | `67108864` | Largest manifest, in bytes. |
| `read.max.manifests.per.snapshot` | `65536` | Manifests per snapshot. |
| `read.channel.capacity` | `2` | Batches queued between scan and ingestion, 1 to 64. |
| `read.scan.concurrency` | `4` | Manifests and data files read at the same time, 1 to 64. |

Every numeric limit must be greater than 0. Unknown option keys are ignored.

#### Production notes

- `append` accepts only append snapshots. An overwrite, delete or replace snapshot, such as compaction with `rewrite_data_files` or a row-level delete, stops the source with LDB-ICEBERG-APPEND-NON-APPEND, as do added delete files. Do not compact a table that a source follows.
- Expiring the snapshot the source last committed stops it with LDB-ICEBERG-CURSOR-EXPIRED, and dropping its ref with LDB-ICEBERG-CURSOR-REF-MISSING. Keep snapshot expiry longer than the longest outage you plan to recover from.
- Columns are matched by Iceberg field id: renames and safe type promotions are followed, but a column dropped and added again under the same name fails with LDB-ICEBERG-SCHEMA-EVOLUTION.
- A checkpoint waits for at most one data file. A data file larger than the table property `read.split.target-size` (default 128 MiB) is read in ranges of whole row groups.
- Without `read.splits` the source is read by one node and a cluster rejects it; with `read.splits`, changing the number later makes earlier checkpoints unusable.

```sql title="Example"
CREATE SOURCE events (id BIGINT NOT NULL, amount DOUBLE) FROM ICEBERG (
    'catalog.uri' = 'http://iceberg-rest:8181',
    'catalog.warehouse' = 's3://warehouse/wh',
    'namespace' = 'analytics',
    'table.name' = 'events',
    'storage.endpoint' = 'http://minio:9000',
    'storage.region' = 'us-east-1',
    'storage.path_style' = 'true',
    'storage.property.s3.access-key-id' = 'laminar',
    'storage.property.s3.secret-access-key' = '${S3_SECRET_KEY}',
    'read.mode' = 'append',
    'read.splits' = '8',
    'poll.interval' = '10s'
);
```

### Apache Iceberg sink {#iceberg-sink}

Appends a stream to an Iceberg table through an Iceberg REST catalogue:
`CREATE SINK orders_lake FROM orders_clean INTO ICEBERG (...)`. Each commit is an atomic append
of new Parquet data files. Under at-least-once every flush with data commits one snapshot. Under
exactly-once the sink stages files during each checkpoint and publishes the files of every node
in one catalogue commit. The input must be append-only: there is no upsert, overwrite or delete.

**Runs in:** embedded, single-node server, cluster (S3, GCS or Azure warehouse, every node writing its own rows; a local `fs` warehouse is rejected).
**Delivery:** exactly-once, at-least-once or best effort on one node. In a cluster, exactly-once needs a direct `s3://` or `s3a://` warehouse, `catalog.auth.type` `none` or `bearer`, and no secret catalogue property other than `catalog.property.token`; otherwise at-least-once.
**Build:** `iceberg` feature, on by default (REST catalogue with S3 and local storage), in every release binary and the Docker image. GCS needs `iceberg-gcs` and Azure `iceberg-azure`, available only in the x86_64 Linux (glibc) binary.

Takes every option in the [Catalogue](#iceberg-source) and [Storage](#iceberg-source) tables of
the Iceberg source; `table.ref` must be `main`.

#### Writes

| Option | Default | Description |
|---|---|---|
| `write.mode` | `append` | `append` only. `merge-on-read` and `copy-on-write` are rejected (LDB-ICEBERG-MOR-UNSUPPORTED, LDB-ICEBERG-COW-UNSUPPORTED). |
| `target.file.size.bytes` | `134217728` (128 MiB) | A data file is closed once its written size passes this; greater than 0. Alias `target.file.size`. |
| `parquet.row.group.size.bytes` | `134217728` | Row group size in bytes, greater than 0. The size used is the smallest of this, `target.file.size.bytes`, and `max.buffer.bytes` divided by `max.open.partitions`. |
| `parquet.compression` | `zstd` | `zstd`, `snappy`, `lz4`, `none` or `uncompressed`. Alias `compression`. |
| `max.buffer.rows` | `65536` | Most rows in one incoming batch; a larger batch fails the write. Not a flush threshold. |
| `max.buffer.bytes` | `67108864` (64 MiB) | Most in-memory bytes in one incoming batch; a larger batch fails the write. |
| `max.open.partitions` | `64` | Partitions written at the same time; with `fanout` the least recently used file is closed. At most `max.files.per.checkpoint`. |
| `max.files.per.checkpoint` | `4096` | Data files one node may stage per checkpoint, at most 4096. |
| `max.descriptor.bytes` | `16777216` (16 MiB) | Largest description of one node's staged files per checkpoint, at most 16 MiB. |
| `max.flush.age` | `300s` | Longest time a data file stays open. The flush timer runs every `max.flush.age` or 5 seconds, whichever is shorter. |
| `write.distribution.mode` | `fanout` | `fanout` (alias `hash`): rows for many partitions may arrive interleaved. `clustered`: rows must arrive grouped by partition; returning to a closed partition is an error. |
| `identifier.fields` | none | Comma-separated identifier fields, at most 128, distinct. On an existing table it must equal the table's identifier fields (LDB-ICEBERG-IDENTIFIER-FIELDS). |
| `schema.evolution.mode` | `strict` | `strict` (aliases `none`, `disabled`). `safe` (`additive`) is rejected. |
| `sink.write.timeout.ms` | value of `catalog.commit_timeout` | Runtime limit for one write call, in milliseconds; greater than 0. |

`max.flush.age`, like every Iceberg duration, takes `ms`, `s` or `m`.

#### Table creation

| Option | Default | Description |
|---|---|---|
| `auto.create` | `false` | `true` creates the table (and its namespace) when it does not exist. |
| `format.version` | `2` | `1`, `2` or `3`; only with `auto.create = 'true'`. Identifier fields need 2 or 3. |
| `partition.spec` | none | JSON array of `{"source": "<column>", "name": "<partition field>", "transform": "<transform>"}`. Transforms: `identity`, `bucket[N]`, `truncate[N]`, `year`, `month`, `day`, `hour`, `void`. At most 128 fields and 1 MiB; only with `auto.create`. |
| `sort.order` | none | JSON array of `{"source": "<column>", "transform": "<transform>", "direction": "asc" or "desc", "null_order": "nulls-first" or "nulls-last"}`; only with `auto.create`. |
| `table.property.<key>` | none | Extra table property for a table the sink creates. Must not repeat a writer option or carry credentials. |

A created table also gets `write.target-file-size-bytes`, `write.parquet.row-group-size-bytes` and
`write.parquet.compression-codec` from the sink's options.

#### Production notes

- Only the REST catalogue works, and catalogue-vended storage credentials and remote signing are rejected. Configure storage credentials with `storage.property.*` or the environment.
- Under at-least-once the sink commits about every 5 seconds per node while data arrives, which builds up small files and snapshots. Plan compaction and snapshot expiry outside LaminarDB, and remember that compacting a table stops an [Iceberg source](#iceberg-source) reading it in `append` mode.
- Exactly-once progress lives in table properties named `laminardb.commit.*` and in snapshot summaries; do not remove them. Staged files sit in a `laminardb` directory under the table's data location, and files of an aborted checkpoint are deleted by the sink.
- A stream with retractions (an aggregate with `EMIT CHANGES`, a Delta Lake source) is rejected; use a windowed aggregate that emits on close, or another sink.
- Stream types may widen into the table: 8-bit to 16-, 32- or 64-bit integers, 16-bit to 32- or 64-bit, 32-bit to 64-bit, `REAL` to `DOUBLE`, and strings to large or view strings. Other differences are errors.
- When the catalogue server advertises an idempotency key lifetime, commits carry an idempotency key, so a retried commit is not applied twice.
- Single-node and embedded exactly-once also need a local `file://` checkpoint (LDB-0014). Unknown option keys are ignored.

```sql title="Example"
CREATE SINK orders_lake FROM orders_clean INTO ICEBERG (
    'catalog.uri' = 'https://catalog.example.com/api/catalog',
    'catalog.warehouse' = 's3://lake/warehouse',
    'catalog.auth.type' = 'bearer',
    'catalog.property.token' = '${ICEBERG_TOKEN}',
    'namespace' = 'sales',
    'table.name' = 'orders',
    'storage.region' = 'eu-west-1',
    'auto.create' = 'true',
    'partition.spec' = '[{"source": "order_date", "name": "order_date_day", "transform": "day"}]',
    'target.file.size.bytes' = '268435456'
);
```

### Apache Iceberg lookup table {#iceberg-lookup}

Enriches a stream from an Iceberg table through a lookup join. With `strategy = 'replicated'` (the
default) LaminarDB loads one snapshot when the pipeline starts. With `strategy = 'on-demand'` it
fetches missing keys with a key-filtered scan, pruned by manifest statistics, reloading table
metadata for each fetch, and keeps hot rows in a byte-bounded cache. The same connector loads a
reference table: `CREATE TABLE ... WITH (connector = 'iceberg', ...)`.

**Runs in:** embedded, single-node server; a cluster rejects `CREATE LOOKUP TABLE` and connector-backed `CREATE TABLE`.
**Delivery:** a replicated table works under every guarantee; on-demand lookups are rejected under exactly-once, because lookup results are not checkpointed.
**Build:** `iceberg` feature, on by default; storage features as for the [Iceberg source](#iceberg-source).

| Option | Default | Description |
|---|---|---|
| `connector` | required | `iceberg`. |
| `strategy` | `replicated` | `replicated` or `on-demand`. |
| `catalog.*`, `namespace`, `table.name`, `storage.*` | as for the source | The [Catalogue](#iceberg-source) and [Storage](#iceberg-source) options of the Iceberg source. |
| `start.snapshot.id`, `projection`, `filter` | as for the source | `replicated` and reference tables only. `read.mode` must stay `snapshot`. |
| `cache.memory` | `64mb` | `on-demand` cache size, with an optional `b`, `kb`, `mb`, `gb` or `tb` suffix. |
| `cache.ttl` | none | `on-demand` cache entry lifetime in whole seconds. |
| `pushdown` | `auto` | `auto`, `enabled` or `disabled`. |

Declare exactly one primary-key column, `NOT NULL`. `cache.*` options need
`strategy = 'on-demand'`; `cache.disk` is rejected. `CREATE TABLE` rejects `refresh`, `storage`
and `cache.*`; write dotted option names there as double-quoted identifiers.

#### Production notes

- A replicated table is read once, at pipeline start, and is not refreshed while it runs.
- An on-demand table runs at most 16 fetches at a time.
- In a database with checkpointing, which includes every server, a lookup or reference table cannot carry a secret-named option (`catalog.property.token`, `catalog.property.credential`, `storage.property.s3.secret-access-key` and similar), not even as a `${VAR}` reference. Use a catalogue with `catalog.auth.type = 'none'` and give storage credentials through the environment or the platform identity.

```sql title="Example"
CREATE LOOKUP TABLE customers (
    customer_id BIGINT NOT NULL, segment VARCHAR, PRIMARY KEY (customer_id)
) WITH (
    'connector' = 'iceberg', 'strategy' = 'on-demand',
    'catalog.uri' = 'http://iceberg-rest:8181', 'catalog.warehouse' = 's3://warehouse/wh',
    'namespace' = 'crm', 'table.name' = 'customers', 'storage.region' = 'eu-west-1',
    'cache.memory' = '64mb'
);
```

### Files source {#file-source}

Reads whole files from one directory and emits their rows:
`CREATE SOURCE trades (...) FROM FILES ('path' = '/data/in') FORMAT CSV`. The directory is a
local path, watched through file-system events (or polled on network and FUSE mounts on Linux),
or an object-store directory (`s3://`, `s3a://`, `gs://`, `gcs://`, `az://`, `abfs[s]://`,
`wasb[s]://`) listed every `poll_interval`. Only files directly in the directory are read; there
is no recursion. Every file is read once: the paths already read are part of each checkpoint.
The format comes from the `FORMAT` clause, or from the file extension in `path`; writing a
`'format'` option is an error.

**Runs in:** embedded, single-node server, cluster (an object-store directory with `splits` only; each split is read by the owner of its vnode).
**Delivery:** exactly-once, at-least-once or best effort, for local and object-store directories; in a cluster exactly-once or at-least-once. Exactly-once also needs an exactly-once sink.
**Build:** `files` feature, on by default; in every release binary and the Docker image. `FORMAT FPML` needs the `fpml` feature, in every release binary except the musl one and not in the Docker image.
**Formats:** CSV, TSV, JSON (one or more top-level objects per file, JSON Lines included), text (one `line` column), Parquet, Arrow IPC file format and [FpML](#fpml). Object-store directories accept CSV, JSON and text only. See [formats](#formats).

#### Discovery

| Option | Default | Description |
|---|---|---|
| `path` | required | A local directory; a local directory with a glob in its last part, such as `/data/in/*.csv`; an absolute `file://` URL; or an object-store directory URL, optionally ending in a file-name glob. Object-store URLs must not contain credentials, a query, a fragment or a port. |
| `glob_pattern` | none (every file) | File-name glob, matched against the file name only; overrides a glob written in `path`. On an object-store path an invalid glob is an error; on a local path it is ignored and every file is read. |
| `poll_interval` | `10s` | An integer with `ms`, `s`, `m`, `h` or `d`; a bare number means seconds. Object-store listing interval, greater than 0. For a local directory it applies only where the directory is polled (Linux NFS, SMB, FUSE and similar mounts). |
| `stabilisation_delay` | `1s` | Local directories only: a file is read once it has been unchanged this long and is not empty. |
| `max_files_per_poll` | `100` | Files moved into the read queue at a time; greater than 0. |
| `max_file_bytes` | `268435456` (256 MiB) | Largest file accepted. A larger file stops the source; it is not skipped. With `FORMAT FPML` it is lowered to `fpml.max.document.bytes`. Greater than 0. |
| `splits` | none | Object-store directories only. 1 to 65535: object keys are spread over this many splits by hash. One node reads every split; in a cluster each split is read by the owner of its vnode. Adding, removing or changing it makes earlier checkpoints unusable. |
| `storage.<key>` | none | Object-store option with the `storage.` prefix removed. An unknown key is an error. See [object storage](#object-storage). |

#### Decoding

| Option | Default | Description |
|---|---|---|
| `csv.delimiter` | `,` (tab for `TSV`) | Field delimiter: the first byte of the value. Give it here or in the `FORMAT` options, not both. |
| `csv.has_header` | `true` | Whether the first row of each CSV file is a header. |
| `schema.inference` | `false` | `true` or `false`. Local CSV or JSON only: sample at most 4 files, 1 MiB and 1,000 rows to find the columns. Otherwise CSV and JSON sources need declared columns. |
| `include_metadata` | `false` | `true`, `1` or `yes` adds a `_metadata` column with `file_path`, `file_name`, `file_size` and `file_modification_time` (for a local file, the time it was found). |
| `fpml.*` | see [FpML](#fpml) | Profile, schema and size limits for `FORMAT FPML`. |

CSV uses `"` as the quote character, reads an empty field as `NULL`, and parses timestamps as
`%Y-%m-%d %H:%M:%S%.f` and dates as `%Y-%m-%d`; these are not configurable, and nor are quote,
escape, comment or skipped rows. Declared CSV columns may be integers, floating point,
timestamps, `DATE`, `BOOLEAN` or strings. Parquet and Arrow IPC take their columns from the files.
`allow_overwrites`, `manifest_retention_count` and `manifest_retention_age_days` are rejected; other
unknown keys are ignored.

#### Production notes

- Files must be complete when they appear. Write locally under another name and rename into the directory; an object-store upload is already atomic. A file that changes size after it is found holds the source back; a partly read file whose content changed stops it.
- A file is known by its path alone. A file written again under a name already read is never read again, at any delivery level. Use unique names.
- A file that cannot be decoded is retried at every poll and holds back every file behind it; there is no skip or dead-letter option. Remove or fix the file and restart.
- The list of files already read is kept in every checkpoint and never shrinks, so checkpoints grow with the number of files.
- Each file is read into memory whole and decoded as one batch, so a source needs roughly `max_file_bytes` plus the decoded size in memory.
- Object-store discovery lists the whole directory every `poll_interval` (60 s limit per listing); five failed listings in a row stop the source. With `splits`, every node lists the whole directory. Keep the directory small, for example one prefix per day.
- Parquet and Arrow IPC schema discovery reads at most 4,096 directory entries and 64 matching files; narrow `glob_pattern` or declare the columns. An empty directory has no schema to read.
- Local zero-byte files are never read; an empty object is read and gives no rows.

```sql title="Example"
CREATE SOURCE events (id BIGINT NOT NULL, amount DOUBLE) FROM FILES (
    'path' = 's3://landing/events',
    'glob_pattern' = '*.json',
    'poll_interval' = '30s',
    'splits' = '16',
    'storage.aws_region' = 'eu-west-1'
) FORMAT JSON;
```

### Files sink {#file-sink}

Writes an append-only stream to immutable files in one local directory:
`CREATE SINK out FROM forwarded INTO FILES ('path' = '/data/out') FORMAT JSON`. Rows go to
temporary `.tmp` files, which are synced and then renamed into place at each flush; an existing
file is never overwritten. Each flush with data publishes a new generation of files named
`<prefix>_<generation>_<segment>.<extension>`, for example `part_000042_000.jsonl`. The runtime
flushes every 5 seconds, at every checkpoint and at shutdown.

**Runs in:** embedded, single-node server; a cluster rejects it.
**Delivery:** at-least-once or best effort; exactly-once is rejected. A failure can repeat rows in a later generation.
**Build:** `files` feature, on by default; in every release binary and the Docker image.
**Formats:** CSV (comma-separated, no header row), JSON (one object per line, `.jsonl`), text (`.txt`, each row written as a JSON object), Parquet and Arrow IPC file format (`.arrow`). FpML is rejected.

| Option | Default | Description |
|---|---|---|
| `path` | required | Local output directory or absolute `file://` URL; created if missing. Object-store URLs are rejected. |
| `prefix` | `part` | File-name prefix: one non-empty name component, not `.` or `..`, without a slash or backslash. Only one sink at a time may write a prefix in a directory (it holds a lock file `.<prefix>.schema.lock`). |
| `max_file_size` | none | CSV, JSON and text only: bytes written to one file before the next segment of the same generation starts. `0` starts a new file for every batch. |
| `compression` | `snappy` | Parquet only: `snappy`, `gzip`, `zstd`, `lz4`, `none` or `uncompressed`. An unknown value fails when the sink is created or opened. |
| `max_buffered_batches` | `10000` | Parquet and Arrow IPC only: batches held in memory between flushes; greater than 0. When full, the write fails with "bulk batch buffer full" and the pipeline recovers from its last checkpoint (best effort drops the rows). |
| `sink.write.timeout.ms` | `30000` | Runtime limit for one write call, in milliseconds; greater than 0. |

`mode` and `max_epoch_batches` are rejected. There is no partitioning, CSV delimiter or header
option, or compression for CSV, JSON or text.

#### Production notes

- Parquet and Arrow IPC sinks read the schema of every file already in the directory each time they open, and fail to open once the directory holds more than 64 such files or 4,096 entries in all. At one file per 5-second flush that is about five minutes of output: move published files away or rotate the directory well before then. CSV, JSON and text are not affected.
- Every flush with data creates at least one file, so a busy sink makes a file at least every 5 seconds. Compact downstream.
- Parquet and Arrow IPC hold every batch between flushes in memory and write one file per flush; memory is bounded only by `max_buffered_batches` times the batch size.
- After a crash, `.tmp` files are left in place; remove them once no sink is writing the directory.
- Input with retractions (an aggregate with `EMIT CHANGES`, a Delta Lake source) is rejected.

```sql title="Example"
CREATE SINK trades_archive FROM trades_enriched INTO FILES (
    'path' = '/var/lib/laminardb/out/trades',
    'prefix' = 'trades',
    'max_file_size' = '134217728'
) FORMAT JSON;
```

### Object storage {#object-storage}

Delta Lake tables, Iceberg warehouses, files source directories and checkpoints can live on S3 or
an S3-compatible store, Google Cloud Storage or Azure Blob Storage and ADLS Gen2. Delta Lake, the
files source and checkpoints share one set of URL rules and option names; Iceberg uses its own
`storage.*` options, listed with the [Iceberg source](#iceberg-source).

**Runs in:** embedded, single-node server, cluster. A cluster keeps its checkpoints and control state in an object store.
**Build:** `aws`, `gcs` and `azure` features, on by default in the server and in every release binary and the Docker image. An embedded build with default features reaches Google Cloud Storage through Delta Lake; enable the `aws` or `azure` feature for checkpoints or files directories on S3 or Azure.

#### URL schemes

| Store | URL | Notes |
|---|---|---|
| Amazon S3 and S3-compatible stores | `s3://bucket/prefix`, `s3a://bucket/prefix` | Set an endpoint for MinIO, SeaweedFS, Cloudflare R2 or LocalStack. |
| Google Cloud Storage | `gs://bucket/prefix`, `gcs://bucket/prefix` | `gcs://` is read as `gs://`. |
| Azure Blob Storage and ADLS Gen2 | `az://container/prefix`, `abfss://filesystem@account.dfs.core.windows.net/prefix`, `wasbs://container@account.blob.core.windows.net/prefix` | A qualified URL supplies the account, container and endpoint. `abfs://` and `wasb://` (no `s`) use plain HTTP. An unqualified `az://` URL needs the account name from an option or the environment. |
| Local disk | `file:///absolute/path` | Host empty or `localhost`. |

Schemes are case-insensitive. A query string, fragment, credentials or port in the URL is
rejected; put a port in the endpoint option. `http://`, `https://` and `s3n://` URLs are not
storage locations.

#### Credentials

Explicit options win. For Delta Lake and the files source these are `storage.<key>` options in the
`CREATE` statement; for checkpoints, the `[checkpoint.storage]` table. Otherwise each cloud client
reads its standard environment variables (`AWS_*`; `GOOGLE_*` and `SERVICE_ACCOUNT`; `AZURE_*` and
`IDENTITY_ENDPOINT`) and then its default chain: web identity, container and instance credentials
on AWS; Application Default Credentials, including workload identity federation, on Google Cloud;
managed identity on Azure.

| Store | Common keys |
|---|---|
| S3 | `aws_access_key_id` with `aws_secret_access_key`, `aws_session_token`, `aws_region`, `aws_endpoint`, `aws_allow_http`, `aws_virtual_hosted_style_request`, `aws_web_identity_token_file` with `aws_role_arn`, `aws_skip_signature` |
| Google Cloud Storage | `google_service_account` (key file path), `google_service_account_key` (key JSON), `google_application_credentials`, `google_base_url`, `google_allow_http` |
| Azure | `azure_storage_account_name`, `azure_storage_account_key`, `azure_storage_sas_key`, `azure_storage_client_id` with `azure_storage_client_secret` and `azure_storage_tenant_id`, `azure_federated_token_file`, `azure_use_azure_cli`, `azure_storage_endpoint`, `azure_allow_http`, `azure_storage_use_emulator` |

Keys are case-insensitive. For checkpoints and the files source, a key the store does not know,
or two keys for one setting, is an error. Checkpoints and the files source do not read AWS shared
profile files (`AWS_PROFILE`); use environment variables, web identity, or container or instance
credentials. Delta Lake checks pairs: an access key needs its secret, a web identity token file
needs a role ARN, an Azure client secret needs a client id and tenant id, and anonymous access
needs an endpoint. A direct Google OAuth token is rejected for Delta Lake.

Secrets in SQL: in a database with checkpointing, which includes every server, and in a cluster,
an option whose name marks it as secret (containing `password`, `secret`, `credential`,
`private_key`, `api_key`, `account_key` or `session_key`, or named `token` or ending in `_token`)
must be exactly a `${VAR}` reference without a default, and a URL option must not embed
credentials. In `laminardb.toml`, write `$${VAR}` so the reference reaches the SQL unexpanded.
Lookup and reference tables cannot carry secret options at all.

#### Endpoint overrides

| Store | Delta Lake and files source (`storage.` before each key), checkpoints (`[checkpoint.storage]`) | Iceberg |
|---|---|---|
| MinIO, SeaweedFS, LocalStack | `aws_endpoint = 'http://minio:9000'`, `aws_allow_http = 'true'`, `aws_region` | `storage.endpoint`, `storage.region`, `storage.path_style = 'true'` |
| Cloudflare R2 | `aws_endpoint = 'https://<account id>.r2.cloudflarestorage.com'`, `aws_region = 'auto'` | `storage.endpoint`, `storage.region = 'auto'` |
| Azurite | `azure_storage_use_emulator = 'true'`, or `azure_storage_endpoint` with `azure_allow_http` | no endpoint option: the endpoint comes from the warehouse URL |
| GCS emulator | `google_base_url`, `google_allow_http = 'true'` | `storage.endpoint` |

`aws_endpoint` also has the aliases `aws_endpoint_url`, `aws_endpoint_url_s3`, `endpoint` and
`endpoint_url`, and the environment variables `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` and
`AWS_ENDPOINT`. `AZURE_STORAGE_ENDPOINT` and `GOOGLE_BASE_URL` work the same way. An endpoint must
be an `http` or `https` URL without credentials, query or fragment, and an `http` endpoint needs
the matching `*_allow_http` option set to `true`.

#### Checkpoint storage

| Key | Default | Description |
|---|---|---|
| `[checkpoint] url` | `file://` in the OS temporary directory | Checkpoint location: `file:///absolute/path` or any object-store URL above; the path becomes a key prefix. The Docker image sets `file:///var/lib/laminardb/checkpoints` on a volume. |
| `[checkpoint.storage]` | empty | Object-store options as strings, with the key names above. Applied after the environment, so they win. |

The other `[checkpoint]` keys are described under [checkpoint](#checkpoint-config). Which store
each mode accepts:

| Mode | Best effort | At-least-once | Exactly-once |
|---|---|---|---|
| Embedded and single-node | any URL | `file://` only (LDB-0014 otherwise) | `file://` only (LDB-0014 otherwise) |
| Cluster | rejected | object store only | object store only |

#### Production notes

- At startup the checkpoint store must prove conditional writes within 10 seconds: a create that fails when the object exists, and for object stores an update that fails when the object has changed (ETag or version). An S3-compatible store without `If-None-Match` and `If-Match` support fails startup.
- Delta Lake commits on S3 use the same conditional writes; DynamoDB locking options are rejected. Under exactly-once, a custom S3 endpoint must also pass a conditional-create test when a Delta sink starts.
- A cluster keeps leases, vnode assignment, the catalogue and the topology journal in the checkpoint store, so give it a bucket or prefix of its own.
- Option values whose names suggest a secret (`secret`, `password`, `token`, `access_key`, `account_key`, `credential` and similar) are masked in logs.

```toml title="Example"
# Cluster checkpoints on MinIO. A single-node server under at-least-once or
# exactly-once needs a file:// URL instead.
[checkpoint]
url = "s3://laminardb-state/prod"
interval = "10s"
timeout = "120s"

[checkpoint.storage]
aws_endpoint = "http://minio:9000"
aws_allow_http = "true"
aws_region = "us-east-1"
aws_access_key_id = "laminar"
aws_secret_access_key = "${CHECKPOINT_SECRET_KEY}"
```
