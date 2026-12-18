### Kafka source {#kafka-source}

Reads one or more Kafka topics and turns each message value into one row, for example
`CREATE SOURCE trades (...) FROM KAFKA ('bootstrap.servers' = '...', 'topic' = 'trades', 'group.id' = '...', 'startup.mode' = 'earliest') FORMAT JSON`.
Under at-least-once and exactly-once the source assigns partitions itself and keeps the next offset
of every partition in the checkpoint, so recovery resumes from the checkpoint and not from the
consumer group.

**Runs in:** embedded, single-node server, cluster (each partition is read by the node that owns its vnode).
**Delivery:** exactly-once with an exactly-once sink, `isolation.level = read_committed` and a fixed start position; at-least-once under the same start rules; best effort in embedded and single-node mode only (a cluster refuses best effort).
**Build:** `kafka` feature, on by default in the embedded library and the server; included in every release binary and the Docker image.
**Formats:** JSON (default), CSV, RAW, DEBEZIUM, AVRO, and FPML in builds with the `fpml` feature (see [Formats](#formats)).

Options are given in the `FROM KAFKA (...)` list, or in a server TOML `[source.properties]`
table. The format is the `FORMAT` clause (TOML `format`); a `'format'` option is refused. Keys
the connector does not recognise are ignored without an error, so check spelling against the
tables below. Values may use `${VAR}` and `${VAR:-default}`.

#### Connection

| Option | Default | Description |
|---|---|---|
| `bootstrap.servers` | required | Comma-separated `host:port` broker list. Must not be empty. |
| `group.id` | required | Consumer group. Under best effort the source subscribes through this group and resumes from its committed offsets. Under at-least-once and exactly-once it is used only for the offset commits described under `broker.commit.on.checkpoint`. |
| `topic` | none | Comma-separated topic list. One of `topic` and `topic.pattern` is required. At-least-once, exactly-once and cluster mode need this list. |
| `topic.pattern` | none | Regular expression of topics to subscribe to; `^` is added when it is missing. Takes precedence over `topic`. Best effort on one node only: refused under at-least-once, exactly-once and in a cluster. A view that reads a pattern source cannot serve `recent` reads. |

#### Start position

| Option | Default | Description |
|---|---|---|
| `startup.mode` | `group-offsets` | `group-offsets` (also `group`), `earliest` or `latest`. Under at-least-once and exactly-once `group-offsets` is refused, because another group member could move that cursor, and `latest` is refused until the source has a saved position. Set `earliest`, or use one of the two keys below. `startup.mode = 'timestamp'` is refused; use `startup.timestamp.ms`. |
| `startup.specific.offsets` | none | Start offsets as `partition:offset` pairs, for example `0:100,1:200`. The same pairs apply to every listed topic, and only the listed partitions are read. Takes precedence over `startup.timestamp.ms` and `startup.mode`. Offsets and partitions must not be negative. Needs a `topic` list; refused in a cluster. Changing the value between restarts is refused. |
| `startup.timestamp.ms` | none | Start every partition of the listed topics at the first offset whose timestamp is at or after this many milliseconds since the Unix epoch. Takes precedence over `startup.mode`. Needs a `topic` list; refused in a cluster. |
| `auto.offset.reset` | `earliest` | `earliest` (also `beginning`), `latest` (also `end`) or `none` (also `error`): where a best-effort group subscription starts when the group has no committed offset. `startup.mode = 'earliest'` or `'latest'` overrides it. Under at-least-once and exactly-once, and for offset or timestamp starts, it is forced to fail, so a position removed by retention stops the source instead of skipping records. |

#### Consumer group and isolation

| Option | Default | Description |
|---|---|---|
| `isolation.level` | `read_committed` | `read_committed` or `read_uncommitted`. At-least-once and exactly-once require `read_committed`. |
| `group.protocol` | `classic` | `classic` or `consumer` (the KIP-848 protocol). `consumer` refuses `session.timeout.ms`, `heartbeat.interval.ms` and `partition.assignment.strategy`. |
| `partition.assignment.strategy` | `range` | `range`, `roundrobin` or `cooperative-sticky`. Classic protocol only; affects best-effort subscriptions only. |
| `session.timeout.ms` | `45000` | Classic protocol only. Must be more than three times `heartbeat.interval.ms`. |
| `heartbeat.interval.ms` | `10000` | Classic protocol only. |
| `max.poll.interval.ms` | `600000` | Must be at least `60000`. |
| `broker.commit.on.checkpoint` | `true` | After each completed checkpoint, commit its offsets to `group.id` asynchronously, so external lag tools see progress. Recovery never reads these commits under at-least-once or exactly-once. Set `false` to stop committing. |

#### Fetching and memory

| Option | Default | Description |
|---|---|---|
| `latency.profile` | `balanced` | `low_latency`, `balanced` or `throughput`. Supplies the defaults listed under Latency profiles below; explicit options win. |
| `max.poll.records` | `1000` (`256` under `low_latency`, `8192` under `throughput`) | Records per poll. Must be greater than 0 and not more than `reader.channel.capacity`. |
| `max.poll.bytes` | `16777216` | Bytes staged by one poll; a poll always takes at least one record. Must be greater than 0. |
| `fetch.min.bytes` | Kafka client default (`1`); `1` under `low_latency`, `65536` under `throughput` | Smallest fetch response the broker waits to fill. |
| `fetch.max.wait.ms` | Kafka client default (`500`); `10` under `low_latency`, `100` under `throughput` | Longest time the broker waits for `fetch.min.bytes`. |
| `fetch.max.bytes` | Kafka client default (`52428800`) | Largest fetch response. |
| `max.partition.fetch.bytes` | Kafka client default (`1048576`) | Largest fetch per partition. |
| `queued.max.messages.kbytes` | `16384` | Client prefetch per partition, in KiB. |
| `reader.channel.capacity` | `8192` | Records the internal reader queue may hold. Must be at least `max.poll.records`. |
| `reader.channel.max.bytes` | `67108864` | Bytes the internal reader queue may hold. Must be at least `record.max.bytes` and at most 4294967295. |
| `record.max.bytes` | `16777216` | Largest accepted record, counting the value and, when the `key` metadata column is selected, the key. A larger record stops an at-least-once or exactly-once source and is skipped by a best-effort one. |
| `backpressure.high.watermark` | `0.8` | Reader queue fill ratio at which fetching pauses. Between 0 and 1, above the low mark. |
| `backpressure.low.watermark` | `0.25` | Reader queue fill ratio at which fetching resumes. Between 0 and 1. |

#### Decoding and metadata

| Option | Default | Description |
|---|---|---|
| `metadata.columns` | none | Comma-separated list of `key`, `topic`, `partition`, `offset`, `timestamp`, `timestamp_type`, `headers`. Each selected item adds a column after the value columns, always in this order: `_key` (BYTEA, nullable), `_topic` (VARCHAR), `_partition` (INT), `_offset` (BIGINT), `_timestamp` (TIMESTAMP in milliseconds, nullable), `_timestamp_type` (`create_time`, `log_append_time` or `not_available`), `_headers` (list of `key` VARCHAR and `value` BYTEA pairs, in record order, duplicates kept). A value column with one of these names is refused, ignoring case. Columns cannot be added to a source that was created without them; recreate the source. |
| `max.deser.error.rate` | `0.5` | Best effort only: the share of a batch, from 0.0 to 1.0, that may fail to decode before the whole batch fails. Under at-least-once and exactly-once any undecodable record stops the source. |
A message with a NULL value produces no row and still advances the position.

These keys are refused: `include.metadata` and `include.headers` (use `metadata.columns`),
`envelope` (use `FORMAT DEBEZIUM` for keyed changes), `replay.order`, and
`broker.commit.interval.ms` (offsets are committed when a checkpoint completes; set
`broker.commit.on.checkpoint = 'false'` to stop committing).

#### Schema registry

Used with `FORMAT AVRO` only; a registry option with another format is refused. See also
[Formats](#formats).

| Option | Default | Description |
|---|---|---|
| `schema.registry.url` | none | Required for `FORMAT AVRO`. The service URL, `http` or `https`, for example `http://localhost:8081`. It must not contain credentials, a query or a fragment, and must not point at a `/subjects/...` or `/schemas/...` resource. |
| `schema.registry.username` | none | Basic authentication user. Set together with `schema.registry.password`. |
| `schema.registry.password` | none | Basic authentication password. Set together with `schema.registry.username`. |
| `schema.registry.ssl.ca.location` | none | CA bundle for the registry; without it the default trust roots are used. |
| `schema.registry.ssl.certificate.location` | none | Client certificate for registry mTLS, with `schema.registry.ssl.key.location`. |
| `schema.registry.ssl.key.location` | none | Client key for registry mTLS. |
| `schema.registry.value.subject` | derived | Value subject to read. Required when the source reads several topics. |
| `schema.registry.subject.name.strategy` | `topic-name` | How the subject is derived when `schema.registry.value.subject` is not set: `topic-name` gives `<topic>-value`, `record-name` gives `<record name>`, `topic-record-name` gives `<topic>-<record name>`. The two record strategies need `schema.registry.record.name`. |
| `schema.registry.record.name` | none | Record name for the record-based strategies. |
| `schema.registry.value.version` | latest | Pin a subject version (a positive number). Without a version or id, the latest version is resolved once, when the source is created, and kept. Not together with `schema.registry.value.id`. |
| `schema.registry.value.id` | none | Pin a schema id (a positive number). Not together with `schema.registry.value.version`. |
| `schema.compatibility` | `BACKWARD` | `BACKWARD`, `BACKWARD_TRANSITIVE`, `FORWARD`, `FORWARD_TRANSITIVE`, `FULL`, `FULL_TRANSITIVE` or `NONE`. The rule the source applies when a message arrives with a new writer schema. It does not change the registry. |
| `schema.evolution.strategy` | `log` | What the source does with a new writer schema that breaks `schema.compatibility`: `log` logs it and continues, `reject` stops the source, `ignore` skips the check. |
| `schema.registry.discovery.timeout.ms` | `10000` | Accepted for compatibility; it currently has no effect. Registry requests time out after 3 seconds. |

`schema.registry.key.subject` is refused: registry key schemas are not supported.

#### Security

The same options apply to the [Kafka sink](#kafka-sink).

| Option | Default | Description |
|---|---|---|
| `security.protocol` | `plaintext` | `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl`. |
| `sasl.mechanism` | none | Required with `sasl_plaintext` and `sasl_ssl`: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `GSSAPI` (also `KERBEROS`). `GSSAPI` works only where the Kafka client library was built with Kerberos support, which the connector checks at start. `OAUTHBEARER` is refused: there is no token provider. |
| `sasl.username` | none | Required with `PLAIN` and the `SCRAM` mechanisms. |
| `sasl.password` | none | Required with `PLAIN` and the `SCRAM` mechanisms. Shown as `***` in logs. |
| `ssl.ca.location` | none | CA bundle file for the brokers. An empty value is refused. |
| `ssl.certificate.location` | none | Client certificate file for mutual TLS. |
| `ssl.key.location` | none | Client private key file for mutual TLS. |
| `ssl.key.password` | none | Password of an encrypted client key. |

Inline PEM certificates, Java keystores, Kerberos keytab and principal settings, and switches that
turn off certificate or host name verification cannot be set, either directly or through
`kafka.*`.

#### Client passthrough

Any option written `kafka.<name>` is passed to the Kafka client (librdkafka) as `<name>`, for
example `'kafka.client.id' = 'orders-reader'` or `'kafka.socket.keepalive.enable' = 'true'`. A
passthrough key is refused, with "overrides a setting the Kafka connector owns; use the connector
option for it instead", when:

- the connector already sets that key, or one of its librdkafka aliases, in this configuration
  (for example `kafka.bootstrap.servers`, `kafka.group.id`, `kafka.enable.auto.commit`,
  `kafka.auto.offset.reset`, `kafka.fetch.wait.max.ms` when a profile sets it); use the option
  above instead;
- it is a security key: `security.protocol`, `sasl.mechanisms`, `sasl.username`,
  `sasl.password`, any `ssl.*` location, PEM, keystore or password key,
  `ssl.endpoint.identification.algorithm`, `enable.ssl.certificate.verification`, or any
  `sasl.kerberos.*` or `sasl.oauthbearer.*` key;
- it controls delivery: `isolation.level`, `group.protocol`, `enable.auto.offset.store`,
  `auto.commit.enable`, `auto.commit.interval.ms`, `enable.idempotence`,
  `enable.gapless.guarantee`, `transactional.id`, `transaction.timeout.ms` or `partitioner`.

Under at-least-once and exactly-once, `kafka.group.instance.id` (static membership) is also
refused, because the source does not join the group. Effective client settings are logged at
start with secrets replaced by `***`.

#### Latency profiles

| Profile | `max.poll.records` | `fetch.min.bytes` | `fetch.max.wait.ms` |
|---|---|---|---|
| `low_latency` | 256 | 1 | 10 |
| `balanced` (default) | 1000 | client default (1) | client default (500) |
| `throughput` | 8192 | 65536 | 100 |

A profile changes batching only, never isolation or delivery.

#### Production notes

- Under the server default `at_least_once` set `startup.mode = 'earliest'`, `startup.specific.offsets` or `startup.timestamp.ms`; the default `group-offsets` fails at start. A source added to a running cluster needs `startup.mode` `earliest` or `latest` (resolved once to the current first or last offset), an explicit list of at most 64 topics and at most 4096 partitions in all.
- At-least-once and exactly-once refuse a topic whose `cleanup.policy` includes `compact` for every format except `DEBEZIUM`, because compaction can remove records the checkpoint still needs. The check needs `DescribeConfigs` on the topics; when it is denied the source starts and logs a warning, except a source added to a running cluster, which fails.
- Keep topic retention longer than the longest outage you plan to recover from. If retention has removed records after the checkpointed position, the source stops with "Kafka retention advanced partition ... past the durable next-to-read position" instead of skipping them.
- On one node, under at-least-once and exactly-once, adding partitions to a source topic stops recovery with "Kafka input-channel inventory changed across recovery". Plan partition counts before the pipeline starts.
- Under at-least-once and exactly-once one undecodable record, or one record over `record.max.bytes`, stops the source at that offset. There is no source dead-letter topic.
- Broker ACLs for the source principal: `Read` and `Describe` on each topic; `DescribeConfigs` on each topic for the compaction check; `Read` on the consumer group named by `group.id`.
- Idle partitions are handled by the engine, not by the connector. Each partition is a separate input; set `[server] source_idle_timeout` (no default, so idle detection is off) to let the watermark advance past partitions that stop receiving data.
- Metrics include `laminardb_kafka_source_records_polled_total`, `laminardb_kafka_source_errors_total`, `laminardb_kafka_source_commit_failures_total` and, per topic and partition, `laminardb_kafka_source_reader_lag_offsets`.

```sql title="Example"
CREATE SOURCE orders (
    id BIGINT NOT NULL,
    customer BIGINT NOT NULL,
    amount BIGINT NOT NULL
) FROM KAFKA (
    'bootstrap.servers' = 'broker:9092',
    'topic' = 'orders',
    'group.id' = 'orders-app',
    'startup.mode' = 'earliest',
    'latency.profile' = 'low_latency'
) FORMAT JSON;
```

### Kafka sink {#kafka-sink}

Writes each row of a stream or materialised view to a Kafka topic, for example
`CREATE SINK totals_out FROM totals INTO KAFKA ('bootstrap.servers' = '...', 'topic' = '...') FORMAT JSON`.
It writes an append log (`envelope = 'append'`) or a keyed changelog with delete tombstones
(`envelope = 'upsert'`). The producer is always idempotent with `acks=all`.

**Runs in:** embedded, single-node server, cluster (every node writes the rows it produces; an upsert sink needs input placed by its key).
**Delivery:** exactly-once with `commit.topic` (and `partition.count` in a cluster); at-least-once otherwise; best effort in embedded and single-node mode only.
**Build:** `kafka` feature, on by default; included in every release binary and the Docker image. `compression.type = 'zstd'` needs the `kafka-zstd` feature, which only the x86_64 Linux (glibc) release binary has; the Docker image and the other binaries do not.
**Formats:** JSON (default), CSV, RAW, AVRO. DEBEZIUM and FPML are source-only (see [Formats](#formats)).

Keys the connector does not recognise are ignored without an error. The delivery guarantee is set
for the whole pipeline (`[server] delivery`, or `delivery_guarantee` when embedded), not on the
sink; a `delivery.guarantee` option is refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `bootstrap.servers` | required | Comma-separated `host:port` broker list. |
| `topic` | required | Output topic. It must exist: the sink reads its metadata when it opens and fails if the topic is missing or has no partitions. |

#### Keys, partitions and envelopes

| Option | Default | Description |
|---|---|---|
| `key.column` | none | Column whose value becomes the record key, or several comma-separated columns with `key.format = 'json'`. The column must exist in the sink's input. Required for `envelope = 'upsert'`. Without it records have no key. |
| `key.format` | `native` | How the key column becomes bytes. `native`: text as UTF-8 and binary as is; other types are refused. `kafka`: `native` plus SMALLINT, INT, BIGINT, REAL and DOUBLE as big-endian bytes, matching Kafka's Java serialisers. `text`: the SQL text form of any type. `json`: a JSON object of the key columns, NULLs written out, never a NULL key. A NULL value in a single key column writes a record without a key. Not allowed with `FORMAT AVRO`. |
| `envelope` | `append` | `append` or `upsert`. `upsert` writes the newest value of each key and a record with a NULL value (a tombstone) when a key is deleted. It needs `key.column`, `partition.count` and the `key-hash` partitioner, and cannot be combined with `dlq.topic`. An append sink cannot take input that carries retractions (LDB-1300); use `upsert`. |
| `partition.count` | the topic's partition count | Number of partitions keys are hashed over. Required for `upsert` and for exactly-once in a cluster. Must be greater than 0. The topic must have at least this many partitions; with more, the extra partitions receive no keyed records. |
| `partitioner` | `key-hash` | `key-hash` (Kafka's murmur2 hash of the key bytes, as the Java client computes it), `round-robin`, or `sticky` (one partition for 100 records, then the next). The sink sets each record's partition itself. With `key-hash`, rows without a key share one partition per batch, which moves to the next partition with each batch. |

#### Exactly-once

Used only when the pipeline runs exactly-once. Each checkpoint's output is staged in the
checkpoint and published after the checkpoint commits, in one Kafka transaction together with a
marker in `commit.topic`, so `read_committed` consumers see it once. In a cluster the leader
publishes every node's rows for a checkpoint in one transaction.

| Option | Default | Description |
|---|---|---|
| `commit.topic` | none | Required under exactly-once and refused otherwise. An existing topic whose `cleanup.policy` is exactly `compact` (`compact,delete` is refused), different from `topic`. Several sinks may share one commit topic. |
| `transaction.timeout.ms` | `60000` | From 1 to 900000. Bounds one publication; the per-record delivery deadline is capped to it. Also the transaction timeout of the per-node writers of a cluster at-least-once upsert sink. |
| `epoch.max.bytes` | `67108864` | From 1 to 268435456. Largest key and value bytes staged for one checkpoint; a write beyond it fails with "checkpoint more often or raise the bound". |
| `kafka.message.max.bytes` | `1000000` | Largest record. Under exactly-once a larger record fails when it is staged rather than when it is published. Must be a positive whole number. |

`dlq.topic` is refused under exactly-once. A checkpoint whose compressed staged output exceeds
16 MiB on one node, or 64 MiB across all nodes for one sink, fails; checkpoint more often or lower
`epoch.max.bytes`.

#### Producer tuning

| Option | Default | Description |
|---|---|---|
| `latency.profile` | `balanced` | `low_latency`, `balanced` or `throughput`; see Latency profiles below. Explicit options win. |
| `linger.ms` | `5` (`0` under `low_latency`, `50` under `throughput`) | How long the producer waits to fill a batch. |
| `batch.size` | `16384` (`1048576` under `throughput`) | Largest batch in bytes. |
| `batch.num.messages` | Kafka client default (`10000`) | Largest batch in records. |
| `compression.type` | `none` (`lz4` under `throughput`) | `none`, `gzip`, `snappy`, `lz4` or `zstd`. The codec must be built in; `zstd` needs the `kafka-zstd` feature. |
| `max.in.flight.requests` | `5` | Unacknowledged requests per broker connection, from 1 to 5. |
| `delivery.timeout.ms` | `120000` | Per-record delivery deadline, from 1 to 300000. |

`acks` is refused: the sink always uses `acks=all` with idempotence.

#### Dead-letter topic

| Option | Default | Description |
|---|---|---|
| `dlq.topic` | none | Topic for records the broker definitely did not store for a reason that retrying cannot fix. Each dead-lettered record carries the headers `__dlq.error`, `__dlq.topic` and `__dlq.timestamp`. Append sinks under best effort or at-least-once only. A record that cannot be serialised fails the batch instead. |

#### Schema registry

Used with `FORMAT AVRO` only.

| Option | Default | Description |
|---|---|---|
| `schema.registry.url` | none | Required for `FORMAT AVRO`; same rules as the [source](#kafka-source). |
| `schema.registry.username` | none | Basic authentication user. Set together with `schema.registry.password`. |
| `schema.registry.password` | none | Basic authentication password. Set together with `schema.registry.username`. |
| `schema.registry.ssl.ca.location` | none | CA bundle for the registry; without it the default trust roots are used. |
| `schema.registry.ssl.certificate.location` | none | Client certificate for registry mTLS, with `schema.registry.ssl.key.location`. |
| `schema.registry.ssl.key.location` | none | Client key for registry mTLS. |
| `schema.registry.value.subject` | derived | Subject to write under. |
| `schema.registry.subject.name.strategy` | `topic-name` | How the subject is derived when `schema.registry.value.subject` is not set: `topic-name` gives `<topic>-value`, `record-name` gives `<record name>`, `topic-record-name` gives `<topic>-<record name>`. The two record strategies need `schema.registry.record.name`. |
| `schema.registry.record.name` | none | Record name for the record-based strategies. |
| `schema.registry.auto.register` | `false` | `true` registers the sink's Avro schema under the subject when the sink is created. With `false` the sink uses a schema already registered under the subject and fails with "writer has no concrete schema ID; schema registration is disabled" if there is none. |
| `schema.registry.value.version` | latest | Pin the existing writer schema by subject version (a positive number). Not together with `schema.registry.value.id`. |
| `schema.registry.value.id` | none | Pin the existing writer schema by schema id (a positive number). Not together with `schema.registry.value.version`. |
| `schema.compatibility` | none | Sets the subject's compatibility level in the registry before registering. Same values as the source. Requires `schema.registry.auto.register = 'true'`. |

In upsert mode the internal change columns are left out of the registered schema.

#### Security

| Option | Default | Description |
|---|---|---|
| `security.protocol` | `plaintext` | `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl`. |
| `sasl.mechanism` | none | Required with `sasl_plaintext` and `sasl_ssl`: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `GSSAPI` (also `KERBEROS`). `GSSAPI` works only where the Kafka client library was built with Kerberos support, which the connector checks at start. `OAUTHBEARER` is refused. |
| `sasl.username` | none | Required with `PLAIN` and the `SCRAM` mechanisms. |
| `sasl.password` | none | Required with `PLAIN` and the `SCRAM` mechanisms. Shown as `***` in logs. |
| `ssl.ca.location` | none | CA bundle file for the brokers. An empty value is refused. |
| `ssl.certificate.location` | none | Client certificate file for mutual TLS. |
| `ssl.key.location` | none | Client private key file for mutual TLS. |
| `ssl.key.password` | none | Password of an encrypted client key. |

#### Client passthrough

`kafka.<name>` options are passed to the producer as `<name>`, under the same rules as the
[source](#kafka-source). Everything the sink sets itself is refused through passthrough,
including `acks`, `enable.idempotence`, `linger.ms`, `batch.size`, `compression.type`,
`max.in.flight.requests.per.connection`, `message.timeout.ms`, `transactional.id` and
`transaction.timeout.ms`. The dead-letter producer and the clients that read the commit topic
receive only the connection and security settings, not the passthrough.

#### Latency profiles

| Profile | `linger.ms` | `batch.size` | `compression.type` |
|---|---|---|---|
| `low_latency` | 0 | 16384 | none |
| `balanced` (default) | 5 | 16384 | none |
| `throughput` | 50 | 1048576 | lz4 |

A profile never changes acks, idempotence or transactions.

#### Production notes

- Create the output topic, the commit topic (`cleanup.policy=compact`) and any dead-letter topic before the pipeline starts. Give upsert output topics `cleanup.policy=compact` so tombstones remove deleted keys; the sink does not check this.
- Do not reduce a topic's partitions below `partition.count`. Under exactly-once the sink also refuses an output topic with fewer partitions than its committed output was routed over.
- Keep `transaction.timeout.ms` at or below the broker's `transaction.max.timeout.ms` (Kafka's default is 900000). Transactions must be enabled on the brokers for exactly-once and for cluster upsert sinks.
- In a cluster an upsert sink needs each key produced on one node at a time: key the sink by every column its input is partitioned by (aggregate by the sink key first), or read one placed source through projections. Other inputs are refused with LDB-5035. Each node then writes through its own transactional producer, and the leader fences a failed node's producer before another node takes over its keys; unreachable brokers hold up that recovery.
- Broker ACLs for the sink principal: `Write` and `Describe` on the output topic and any dead-letter topic. Exactly-once: the committer's transactional id is `laminardb-ldb-c3-` followed by a digest of the pipeline and sink, so grant `Write` and `Describe` on the transactional id prefix `laminardb-ldb-c3-` to every node (any node can lead), and `Read`, `Write`, `Describe` and `DescribeConfigs` on the commit topic. Cluster at-least-once upsert: each node's writer id is `laminardb-writer-<sink>-<node>-<boot>`, so grant `Write` and `Describe` on the transactional id prefix `laminardb-writer-`. One prefix ACL on `laminardb-` covers both.
- Under exactly-once, output becomes visible when its checkpoint commits, so consumers that need it once must read with `isolation.level=read_committed`; `read_uncommitted` consumers can see aborted attempts.
- Size `epoch.max.bytes` as output bytes per second multiplied by the checkpoint interval.
- Metrics include `laminardb_kafka_sink_records_written_total`, `laminardb_kafka_sink_errors_total`, `laminardb_kafka_sink_dlq_records_total` and `laminardb_kafka_sink_produce_latency_max_us`.

```sql title="Example"
CREATE MATERIALIZED VIEW customer_totals AS
SELECT customer, SUM(amount) AS total, COUNT(*) AS orders FROM orders GROUP BY customer;

CREATE SINK customer_totals_out FROM customer_totals INTO KAFKA (
    'bootstrap.servers' = 'broker:9092',
    'topic' = 'customer-totals',
    'key.column' = 'customer',
    'key.format' = 'text',
    'envelope' = 'upsert',
    'partition.count' = '6'
) FORMAT JSON;
```

Under exactly-once, add `'commit.topic' = 'laminardb-commits'` to the same sink.

### Formats {#formats}

The `FORMAT` clause names the codec: `FROM KAFKA (...) FORMAT JSON`, or `format = "json"` in a
server TOML `[[source]]` or `[[sink]]`. Format names are case-insensitive. A `'format'` connector
option is refused with "option 'format' is unsupported; declare the format with the FORMAT
clause". Format-specific options may be written in the connector options or in
`FORMAT AVRO WITH (...)`, but not in both; `WITH (...)` after `FORMAT` needs an explicit format.
When the clause is left out the connector's own default applies (JSON for Kafka). Each
connector's section lists the formats it accepts.

| Format | Also written | Kafka source | Kafka sink |
|---|---|---|---|
| `JSON` | | yes (default) | yes (default) |
| `CSV` | | yes | yes |
| `RAW` | `BYTES` | yes | yes |
| `DEBEZIUM` | `DEBEZIUM-JSON` | yes | no |
| `AVRO` | `CONFLUENT-AVRO` | yes | yes |
| `FPML` | | builds with the `fpml` feature, one node only | no |

#### JSON

One JSON object per message, one row per object. Fields are matched to columns by name, and fields
that are not columns are ignored. Values of another type are converted where possible, for
example `"123"` into a BIGINT column. TIMESTAMP columns accept ISO 8601 text, `YYYY-MM-DD HH:MM:SS`
with optional fractional seconds, or a number of milliseconds since the Unix epoch. A JSON source
needs declared columns. A JSON sink writes one object per row, named by the query's columns.

#### CSV

One comma-separated line per message, without a header row. Fields map to the declared columns by
position; fields containing commas or line breaks are quoted with double quotes, and a quote
inside a quoted field is doubled. Missing trailing fields become NULL and extra fields are
ignored. A CSV source needs declared columns. A CSV sink writes one line per row in column order.

#### RAW

The message value as one column named `value`. Leave the columns out to get a VARCHAR `value`
(the bytes must be valid UTF-8), or declare `value` as BYTEA to keep the bytes exactly. A RAW
sink writes one column, text or binary, as the record value; the query must produce exactly one
such column.

#### DEBEZIUM

Debezium JSON change events: an envelope with `before`, `after`, `source`, `op` and `ts_ms`.
`op` values `c` (create), `u` (update) and `r` (snapshot read) upsert the `after` row and `d`
deletes the row; any other `op` is an error. The source is keyed, so it must declare a
`PRIMARY KEY` (LDB-5038 otherwise), and it may read compacted
topics. The tombstone that follows a delete produces no row. Source only.

#### AVRO

Confluent Schema Registry Avro: each message starts with a zero byte and a four-byte schema id,
followed by the Avro body. Requires `schema.registry.url`; the registry options are listed under
the [Kafka source](#kafka-source) and the [Kafka sink](#kafka-sink).

- A source may leave out its columns; they are read from the selected schema when the source is
  created, and that schema is saved and reused on restart. `DESCRIBE` shows where each column
  came from.
- Each message's schema id selects the schema it was written with, which is then resolved into
  the saved reader schema, so older messages decode correctly. The registry must keep every
  schema that replay may meet.
- Only Avro schemas are supported; a subject holding a JSON Schema or Protobuf schema fails.
- Keys are not registry-encoded: `key.format` and `schema.registry.key.subject` are refused with
  Avro, and an Avro sink's `key.column` must be a text or binary column (cast it in the query
  otherwise).
- A sink registers its schema only with `schema.registry.auto.register = 'true'`; otherwise it
  writes with the schema already registered under its subject.

#### Kafka key formats

The Kafka sink's `key.format` decides the bytes of the record key:

| `key.format` | Accepted key column types | Key bytes |
|---|---|---|
| `native` (default) | VARCHAR, BYTEA | UTF-8 text, or the binary value unchanged |
| `kafka` | `native` types plus SMALLINT, INT, BIGINT, REAL, DOUBLE | As Kafka's Java serialisers write them (big-endian numbers) |
| `text` | any | The SQL text form of the value |
| `json` | any, one or more columns | A JSON object of the key columns, with NULLs written out |

Several key columns need `json`. A NULL key value writes a record without a key, except with
`json`, which always writes an object. Upsert sinks refuse a NULL key and suggest `json`.

```sql title="Example"
CREATE SOURCE events FROM KAFKA (
    'bootstrap.servers' = 'localhost:19092',
    'topic' = 'events',
    'group.id' = 'schema-example',
    'startup.mode' = 'earliest',
    'schema.registry.url' = 'http://localhost:8081'
) FORMAT AVRO;
```
