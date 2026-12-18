### NATS source {#nats-source}

Reads a core NATS subject or a JetStream stream, one row per message: `CREATE SOURCE events (...) FROM NATS (...) FORMAT JSON`. In JetStream mode the source either reads through a named durable pull consumer, where the broker keeps the position, or with `consumer.mode = 'replay'` keeps the stream sequence in the LaminarDB checkpoint so that it can replay after a failure.

**Runs in:** embedded, single-node server, cluster (replay mode only: an unsplit source runs on one node at a time and moves at a rebalance; with `splits` each channel is read by its vnode owner).
**Delivery:** exactly-once, at-least-once or best effort with `consumer.mode = 'replay'`; best effort only in core mode and with a durable consumer, because the broker owns the read position and a checkpoint cannot rewind it.
**Build:** in every build (`nats` feature, on by default), including the Docker image and every release binary.
**Formats:** `JSON` (default), `CSV`, `RAW` (alias `BYTES`), `DEBEZIUM` (not in replay mode). `AVRO` and `FPML` are refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `servers` | required | Comma-separated server URLs. An empty list is refused (`LDB-5030`). The connect timeout is 5 s and the request timeout 10 s. |
| `mode` | `jetstream` | `jetstream` or `core`. |
| `auth.mode` | `none` | `none`, `user_pass`, `token` or `creds_file`. Credentials given with `none` are refused (`LDB-5063`). |
| `user` | none | User name; required with `user_pass`, together with `password` (`LDB-5060`). |
| `password` | none | Password; required with `user_pass`. |
| `token` | none | Token; required with `token` (`LDB-5061`). |
| `creds.file` | none | Path to a NATS `.creds` file, read when the source connects; required with `creds_file` (`LDB-5064`). |
| `tls.enabled` | `false` | `true` makes the connection require TLS. Setting `tls.ca.location` or `tls.cert.location` also requires TLS. |
| `tls.ca.location` | none | PEM file of CA certificates added to the trusted roots. |
| `tls.cert.location` | none | Client certificate for mutual TLS; set it together with `tls.key.location` or not at all (`LDB-5062`). |
| `tls.key.location` | none | Private key for the client certificate. |

#### Stream and read position

| Option | Default | Description |
|---|---|---|
| `stream` | none | JetStream stream name. Required in `jetstream` mode (`LDB-5040`); ignored in core mode. |
| `subject` | none | Subject or wildcard, for example `orders.>`. Required in core mode (`LDB-5045`). In JetStream mode set `subject` or `subject.filters` (`LDB-5042`). |
| `subject.filters` | none | Comma-separated JetStream filter subjects (NATS server 2.10 or later). When set they replace `subject` as the consumer filter. |
| `consumer.mode` | `durable` | `durable` (a named pull consumer; the broker keeps the position) or `replay` (the checkpoint keeps the stream sequence). `replay` needs `mode = 'jetstream'` (`LDB-5047`), refuses `consumer`, `ack.policy`, `ack.wait.ms`, `max.deliver` and `max.ack.pending` (`LDB-5046`) and refuses `FORMAT DEBEZIUM` (`LDB-5048`). |
| `splits` | none | Replay mode only (`LDB-5058`): read the stream as this many channels, 1 to 65535. The stream's subject transform must write exactly one `{{partition(n, ...)}}` token with `n` equal to `splits`. |
| `deliver.policy` | `all` | `all`, `new`, `by_start_sequence` or `by_start_time`. In replay mode it sets only the first start; a restart resumes from the checkpoint. |
| `start.sequence` | none | Stream sequence to start at; required with `by_start_sequence` (`LDB-5043`). |
| `start.time` | none | RFC 3339 timestamp to start at; required with `by_start_time` (`LDB-5044`). |
| `queue.group` | none | Core mode only: subscribe in this queue group so that several subscribers share the messages. |
| `fetch.batch` | `500` | Messages per pull request, 1 to 65536. The source buffers up to twice this number per channel. |
| `fetch.max.wait.ms` | `500` | Longest wait for one pull request; greater than 0. |
| `lag.poll.interval.ms` | `10000` | How often the source asks the server for consumer lag, for the `nats_source_consumer_lag` metric; `0` turns the poll off. |

#### Durable consumer

These options apply only with `consumer.mode = 'durable'`.

| Option | Default | Description |
|---|---|---|
| `consumer` | none | Durable consumer name; required (`LDB-5041`). |
| `ack.policy` | `explicit` | `explicit` acknowledges each message after the batch that holds it decodes; `none` sends no acknowledgements. |
| `ack.wait.ms` | `60000` | How long the broker waits for an acknowledgement before it redelivers; greater than 0. |
| `max.deliver` | `5` | Delivery attempts per message; greater than 0, or `-1` for no limit. |
| `max.ack.pending` | `10000` | Unacknowledged messages the server allows; greater than 0, or `-1` for no limit. |

#### Production notes

- Only `consumer.mode = 'replay'` survives a failure without loss: it is the only NATS mode admitted under at-least-once, under exactly-once and in a cluster. Core mode and the durable consumer need `[server] delivery = "best_effort"` on a server, whose default is `at_least_once`.
- Replay refuses a stream that can drop messages other than from its head (`LDB-5049`): `interest` or `workqueue` retention, `max_msgs_per_subject`, rollup, per-message TTL, or a `max_age` of 20 s or less on a replicated stream.
- On a replicated stream with `max_age`, each server expires messages by its own clock, so replay stops when its oldest unread message is within 10 s of expiry, and `deliver.policy = 'all'` starts at the oldest message more than 20 s from expiry. Size `max_age` well above the longest outage you need to recover from.
- A replay source stops, rather than skipping, when retention has passed its committed position, when the stream was deleted and recreated, or when a message does not decode to exactly one row. The same message stops it again after every recovery until it is removed from the stream.
- Replay creates a new ephemeral consumer each time it opens, which the server deletes after 30 s without use. The NATS account needs permission to read stream information and messages and to create consumers.
- A topology migration can add an unsplit replay source to a running cluster; `deliver.policy = 'by_start_time'`, and `all` on a replicated stream with `max_age`, are refused for that start (`LDB-5057`). A source with `splits` cannot be added to a running cluster.
- For `splits`, the stream must not mirror or source another stream, every stream subject must lie inside the transform's source, `max_consumers` must be unlimited or at least `splits`, and `subject` or `subject.filters` must cover every partition (`LDB-5059`).
- Options are not checked against a list of known keys, so a misspelt key is ignored without an error. Metrics: `nats_source_records_total`, `nats_source_bytes_total`, `nats_source_fetch_errors_total`, `nats_source_acks_total`, `nats_source_ack_errors_total`, `nats_source_pending_acks` and `nats_source_consumer_lag`, with the `laminardb_` prefix on the server's `/metrics` endpoint.

```sql title="Example"
-- Stream ORDERS: subjects ["orders.*"], subject transform
--   orders.*  ->  orders.{{partition(4,1)}}.{{wildcard(1)}}
CREATE SOURCE orders (
    id BIGINT NOT NULL,
    amount DOUBLE,
    event_time TIMESTAMP NOT NULL,
    WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
) FROM NATS (
    'servers' = 'nats://nats-1:4222,nats://nats-2:4222',
    'stream' = 'ORDERS',
    'subject' = 'orders.>',
    'consumer.mode' = 'replay',
    'splits' = '4'
) FORMAT JSON;
```

### NATS sink {#nats-sink}

Publishes one NATS message per row: `CREATE SINK out FROM enriched INTO NATS (...) FORMAT JSON`. In JetStream mode (the default) each publish is acknowledged by the stream, and a checkpoint completes only after every outstanding acknowledgement has arrived. In core mode messages are published without acknowledgement.

**Runs in:** embedded, single-node server, cluster (JetStream mode only; every node publishes its own share).
**Delivery:** at-least-once or best effort in JetStream mode; best effort only in core mode. Exactly-once is refused. With `dedup.id.column`, the server drops replayed duplicates that arrive inside the stream's duplicate window.
**Build:** in every build (`nats` feature, on by default), including the Docker image and every release binary.
**Formats:** `JSON` (default), `CSV` (no header), `RAW` (the query must have exactly one `VARCHAR` or `BYTEA` column). `DEBEZIUM`, `AVRO` and `FPML` are refused.

#### Target and publishing

| Option | Default | Description |
|---|---|---|
| `servers` | required | Comma-separated server URLs (`LDB-5030` when empty). |
| `mode` | `jetstream` | `jetstream` or `core`. |
| `stream` | none | Target stream. Required in `jetstream` mode and refused in `core` mode (`LDB-5071`). Every publish carries it as `Nats-Expected-Stream`. When the sink opens, the stream must use file storage (`LDB-5072`), have at least 3 replicas (`LDB-5073`) and acknowledge publishes (`LDB-5074`). |
| `subject` | none | Subject for every row. Set exactly one of `subject` and `subject.column` (`LDB-5050` when both are set, `LDB-5051` when neither is). |
| `subject.column` | none | `VARCHAR` column holding each row's subject. A null value fails the batch before anything is published. |
| `dedup.id.column` | none | `VARCHAR` column sent as the `Nats-Msg-Id` header. Needs `mode = 'jetstream'` (`LDB-5053`) and `stream` (`LDB-5055`). |
| `min.duplicate.window.ms` | `120000` | With `dedup.id.column`, the smallest stream `duplicate_window` the sink accepts when it opens (`LDB-5056`); greater than 0. |
| `max.pending` | `4096` | Publish acknowledgements outstanding at once, 1 to 4096. |
| `ack.timeout.ms` | `30000` | Timeout for each publish acknowledgement and for setup, 1 to 300000. It is also the default write deadline. |
| `header.columns` | none | Comma-separated `VARCHAR` columns sent as message headers. Names must be printable ASCII without `:` (`LDB-5066`) and cannot be `Nats-Msg-Id` or `Nats-Expected-Stream` (`LDB-5065`). |
| `sink.write.timeout.ms` | `ack.timeout.ms` | Deadline for one write, in milliseconds; a positive integer. |

#### Authentication and TLS

These options behave as for the [NATS source](#nats-source).

| Option | Default | Description |
|---|---|---|
| `auth.mode` | `none` | `none`, `user_pass`, `token` or `creds_file`. Credentials given with `none` are refused (`LDB-5063`). |
| `user` | none | User name; required with `user_pass`, together with `password` (`LDB-5060`). |
| `password` | none | Password; required with `user_pass`. |
| `token` | none | Token; required with `token` (`LDB-5061`). |
| `creds.file` | none | Path to a NATS `.creds` file; required with `creds_file` (`LDB-5064`). |
| `tls.enabled` | `false` | `true` makes the connection require TLS. Setting `tls.ca.location` or `tls.cert.location` also requires TLS. |
| `tls.ca.location` | none | PEM file of CA certificates added to the trusted roots. |
| `tls.cert.location` | none | Client certificate for mutual TLS; set it together with `tls.key.location` or not at all (`LDB-5062`). |
| `tls.key.location` | none | Private key for the client certificate. |

#### Production notes

- The checks on the target stream are deliberate: one replica survives a process restart but not the loss of a server, so the sink refuses a stream with fewer than 3 replicas or with memory storage.
- `dedup.id.column` removes duplicates only inside the stream's `duplicate_window`. Make the window longer than the checkpoint interval plus the time a recovery takes; the sink refuses to open below `min.duplicate.window.ms`.
- Subject, header and deduplication columns are also written into the payload. With `FORMAT RAW` there is no room for them, so build the payload in a `CREATE STREAM` first and keep the routing columns out of the raw column.
- Each message, headers included, must fit the server's `max_payload`.
- The sink is append-only: input that carries deletes or retractions is refused. In a cluster it must read a `CREATE STREAM`, not a source directly.
- In core mode a publish only proves that the client queued the message, so messages can be lost when a connection drops; use JetStream mode for anything that must arrive.
- Metrics: `nats_sink_records_total`, `nats_sink_bytes_total`, `nats_sink_publish_errors_total`, `nats_sink_ack_errors_total`, `nats_sink_dedup_total` and `nats_sink_pending_futures`, with the `laminardb_` prefix on the server's `/metrics` endpoint.

```sql title="Example"
CREATE STREAM enriched AS
SELECT CAST(id AS VARCHAR) AS event_id, id, amount FROM orders;

CREATE SINK enriched_out FROM enriched INTO NATS (
    'servers' = 'nats://nats-1:4222,nats://nats-2:4222',
    'stream' = 'ENRICHED',
    'subject' = 'orders.enriched',
    'dedup.id.column' = 'event_id'
) FORMAT JSON;
```

### RabbitMQ source {#rabbitmq-source}

Consumes one classic or quorum queue over AMQP 0-9-1 with manual acknowledgements, for example `CREATE SOURCE orders (...) FROM RABBITMQ (...) FORMAT JSON`. A message is acknowledged only after the checkpoint that contains it is durable; the step-by-step guide is [RabbitMQ](https://github.com/laminardb/laminardb/blob/main/docs/RABBITMQ.md).

**Runs in:** embedded, single-node server, cluster (one node at a time, the owner of the source's home vnode; not with `FORMAT FPML`).
**Delivery:** at-least-once only, with checkpointing enabled; best effort is refused, and the embedded default is best effort, so set at-least-once explicitly; exactly-once is refused (LDB-5037).
**Build:** `rabbitmq` feature; not in the Docker image; of the release binaries only x86_64 Linux (glibc) includes it.
**Formats:** JSON (default), CSV (one message may hold several rows), RAW (alias BYTES; `value BYTEA` keeps bytes exactly), and FPML with the `fpml` feature. Avro and Debezium are refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `url` | required | One or more comma-separated AMQP URIs, `amqp[s]://[user:pass@]host[:port]/vhost`. They are failover endpoints of one broker or cluster, tried once each in order at every start, and must name the same virtual host. The query parameters `heartbeat`, `frame_max`, `channel_max`, `connection_timeout` and `auth_mechanism` are passed to the client. |
| `username` | URI userinfo | SASL user. Refused when any `url` also carries credentials. |
| `password` | none | SASL password. Requires `username`. Use a `${ENV}` reference. |
| `connection.name` | `laminardb-rabbitmq-source` | Connection name shown by the broker. |
| `connect.timeout.ms` | `10000` | Per-endpoint bound for TCP, TLS and AMQP negotiation, 1 to 300000. Refused when a `url` sets `connection_timeout`. |
| `tls.ca.location` | none | PEM CA bundle trusted in addition to the Web PKI roots. Every `url` must use `amqps`. |
| `tls.cert.location` | none | PEM client certificate for mutual TLS. Set together with `tls.key.location`; `amqps` only. |
| `tls.key.location` | none | PKCS#8 PEM client key for mutual TLS. Set together with `tls.cert.location`. |

#### Queue and consumer

| Option | Default | Description |
|---|---|---|
| `queue` | required | Queue to consume. |
| `queue.declare` | `false` | `true` declares the queue idempotently. `false` only checks that it exists. |
| `queue.durable` | `true` | Durable flag of the declaration. Only with `queue.declare = 'true'`. |
| `queue.type` | broker default | Sent as `x-queue-type`, for example `classic` or `quorum`. `stream` is refused. Only with `queue.declare = 'true'`; excludes an `x-queue-type` entry in `queue.arguments`. |
| `queue.arguments` | none | JSON object of declaration arguments. Numbers become signed 64-bit integers or doubles, strings become long strings, booleans stay booleans. Only with `queue.declare = 'true'`. |
| `queue.bind.exchange` | none | Exchange to bind the queue to at start. |
| `queue.bind.routing.keys` | one empty key | Comma-separated binding keys, one binding each. Requires `queue.bind.exchange`. |
| `queue.bind.arguments` | none | JSON object of binding arguments, for example a headers-exchange match. Requires `queue.bind.exchange`. |
| `prefetch.count` | `1000` | Most unacknowledged deliveries the broker sends, 1 to 65535. `0` is refused. |
| `consumer.tag` | broker-generated | Consumer tag. |
| `consumer.exclusive` | `false` | Exclusive consumer. |
| `consumer.arguments` | none | JSON object of consume arguments, for example `{"x-priority": 10}`. |
| `max.message.bytes` | `16777216` | Largest accepted message body. |
| `max.batch.bytes` | `33554432` | Payload bytes decoded per batch. Must be at least `max.message.bytes`. |
| `on.decode.error` | `fail` | `fail` stops the source and leaves the message unacknowledged. `reject` rejects it without requeue, so the queue's dead-letter exchange receives it or the broker discards it. Also applies to messages over `max.message.bytes`. |
| `metadata.columns` | none | Comma-separated list of `exchange`, `routing_key`, `redelivered`, `delivery_count`, `message_id`, `correlation_id`, `timestamp`, `content_type`, `content_encoding`, `delivery_mode`, `priority`, `expiration`, `reply_to`, `type`, `user_id`, `app_id` and `headers`. |

Metadata columns are appended after the payload in the order listed above, whatever order you give, each named with a leading underscore (`_routing_key`, `_headers`). `_redelivered` is Boolean, `_delivery_count` is Int64 (the quorum-queue `x-delivery-count` header, NULL otherwise), `_timestamp` is a millisecond timestamp, `_delivery_mode` and `_priority` are UInt8, `_headers` is a list of `{key, value}` with the value as bytes, and the rest are text. With `FORMAT FPML`, see [FpML](#fpml) for the `fpml.*` options.

#### Production notes

- Every unacknowledged delivery waits for a checkpoint, so throughput is at most about `prefetch.count` messages per checkpoint interval. Keep the checkpoint interval well below the broker's `consumer_timeout`; a timed-out consumer ends the source.
- A lost connection or channel, a cancelled consumer, a decode failure under `fail` or a failed acknowledgement ends the source. The broker requeues every unacknowledged message and the pipeline restarts from its last checkpoint, so duplicates are expected (`_redelivered` is true) and loss is not.
- The server restarts a failed pipeline 5 times in 60 seconds by default, with backoff up to 30 seconds. For brokers that may be down longer, widen `[supervision]` (`max_restarts`, `window_secs`, `initial_backoff_ms`, `max_backoff_secs`). An embedded application must enable supervision or restart the pipeline itself.
- Stream queues are refused, at declaration and at run time, because they do not redeliver unacknowledged messages.
- Without `queue.declare`, the queue must already exist. A conflicting declaration fails at start with `406 PRECONDITION_FAILED`. The connector never deletes or redeclares broker objects, so keep TTL, dead-lettering and delivery limits in broker policies.
- Quorum queues count deliveries, and every restart raises the count of all uncommitted messages. Set the queue's delivery limit well above the restarts you expect.
- TLS options require `amqps` on every URL. The CA bundle is added to the Web PKI roots, not to the operating system store.
- A database with a durable catalogue refuses a literal password, including one inside `url`. Use `${ENV}` references.

```sql title="Example"
CREATE SOURCE events (id BIGINT, label VARCHAR) FROM RABBITMQ (
    'url' = 'amqps://broker.example.com:5671/sales',
    'username' = 'laminar',
    'password' = '${RABBITMQ_PASSWORD}',
    'queue' = 'events',
    'prefetch.count' = '500',
    'metadata.columns' = 'routing_key,redelivered'
) FORMAT JSON;
```

### RabbitMQ sink {#rabbitmq-sink}

Publishes each row as one message to one exchange with publisher confirms, for example `CREATE SINK alerts FROM high_value INTO RABBITMQ (...) FORMAT JSON`. Each flush, and so each checkpoint, waits until the broker has confirmed every publish; the guide is [RabbitMQ](https://github.com/laminardb/laminardb/blob/main/docs/RABBITMQ.md).

**Runs in:** embedded, single-node server, cluster (every node publishes its own share; the sink must read a `CREATE STREAM`, not a source).
**Delivery:** at-least-once with `delivery.mode = 'persistent'` (the default); best effort in embedded and single-node mode; `delivery.mode = 'transient'` allows best effort only and is refused in a cluster; exactly-once is refused (LDB-5035).
**Build:** `rabbitmq` feature; not in the Docker image; of the release binaries only x86_64 Linux (glibc) includes it.
**Formats:** JSON (default), CSV and RAW. FPML, Avro and Debezium are refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `url` | required | AMQP URIs, as for the source. |
| `username` | URI userinfo | SASL user, as for the source. |
| `password` | none | SASL password; requires `username`. Use a `${ENV}` reference. |
| `connection.name` | `laminardb-rabbitmq-sink` | Connection name shown by the broker. It is also the `sink` label of the sink's metrics. |
| `connect.timeout.ms` | `10000` | Per-endpoint connect bound, 1 to 300000, as for the source. |
| `tls.ca.location` | none | PEM CA bundle; `amqps` only. |
| `tls.cert.location` | none | PEM client certificate; set together with `tls.key.location`. |
| `tls.key.location` | none | PKCS#8 PEM client key; set together with `tls.cert.location`. |

#### Exchange and routing

| Option | Default | Description |
|---|---|---|
| `exchange` | `""` | Target exchange. Empty means the default exchange. A named exchange is checked at open unless it is declared. |
| `exchange.declare` | `false` | `true` declares the exchange idempotently. The default exchange cannot be declared. |
| `exchange.type` | required when declaring | `direct`, `fanout`, `topic`, `headers` or a plugin exchange type. Only with `exchange.declare = 'true'`. |
| `exchange.durable` | `true` | Durable flag of the declaration. Only with `exchange.declare = 'true'`. |
| `routing.key` | none | Literal routing key, up to 255 bytes. It may be empty. Set it or `routing.key.column`, not both. |
| `routing.key.column` | none | Text column holding each message's routing key. NULL values and values over 255 bytes fail the batch. |
| `mandatory` | `true` | A message that no queue receives is returned and fails the write. With `false` the broker confirms unroutable messages and discards them. |

#### Message properties

| Option | Default | Description |
|---|---|---|
| `delivery.mode` | `persistent` | `persistent` (or `2`) or `transient` (or `1`). A `transient` sink is best effort only. |
| `content.type` | by format | `content-type`. Defaults to `application/json`, `text/csv`, `text/plain; charset=utf-8` for RAW text, or `application/octet-stream` for RAW binary. |
| `content.encoding` | none | `content-encoding` property. |
| `message.id.column` | none | Text column for `message-id`, up to 255 bytes. NULL omits the property. |
| `correlation.id.column` | none | Text column for `correlation-id`, up to 255 bytes. NULL omits the property. |
| `priority` | none | Literal `priority`, 0 to 255. Set it or `priority.column`, not both. |
| `priority.column` | none | Integer column for `priority`. A value outside 0 to 255 fails the batch. |
| `expiration.ms` | none | Per-message TTL in milliseconds, enforced by the broker. |
| `reply.to` | none | `reply-to` property. |
| `type` | none | `type` property. |
| `app.id` | none | `app-id` property. |
| `header.columns` | none | Comma-separated columns written as typed headers: text and binary as long strings, Boolean, Int8 to Int64, UInt8 to UInt32, Float32 and Float64. NULL omits the header. |

#### Confirms and timeouts

| Option | Default | Description |
|---|---|---|
| `max.pending` | `4096` | Most publishes awaiting a broker confirm. Must be positive. |
| `max.pending.bytes` | `67108864` | Most payload bytes awaiting a broker confirm. Must be positive. |
| `confirm.timeout.ms` | `30000` | Bound for waiting on confirms within one write or flush, 1 to 300000. |
| `sink.write.timeout.ms` | `confirm.timeout.ms` | Engine write timeout for this sink, in milliseconds. Must be positive. |

A column can be mapped to only one message property. Columns used as the routing key or as properties are left out of the payload, so `FORMAT RAW` can carry one text or binary column alongside them.

#### Production notes

- A confirm means the broker accepted the message for every queue it routed to. The message is durable only when it is persistent and those queues are durable, and it survives the loss of a broker node only on replicated (quorum) queues. The connector cannot check this, so provision it.
- A nack, a returned mandatory message or a lost confirm ends the sink, and the pipeline restarts from its last checkpoint. Replay can then publish duplicates. A returned message is reported as a configuration error: bind a queue to the exchange for that routing key.
- Every property value in a batch is checked before the first publish, so a bad row never leaves a batch half published.
- A write can wait for confirms to free pending capacity. That wait is bounded by `confirm.timeout.ms`, which is also the default write timeout.
- The runtime user needs write permission on the target exchange, and configure permission only when it declares the exchange. It never needs administrator rights.

```sql title="Example"
CREATE STREAM doubled AS SELECT id, id * 2 AS doubled, label FROM events;

CREATE SINK out FROM doubled INTO RABBITMQ (
    'url' = 'amqps://broker.example.com:5671/sales',
    'username' = 'laminar',
    'password' = '${RABBITMQ_PASSWORD}',
    'routing.key' = 'events.doubled'
) FORMAT JSON;
```

### IBM MQ source {#ibmmq-source}

Gets messages from one local, alias or cluster queue through the MQI under syncpoint, for example `CREATE SOURCE payments (...) FROM IBMMQ (...) FORMAT JSON`. Each checkpoint's unit of work is committed (`MQCMIT`) only after the checkpoint is durable, and poison messages follow the queue's own `BOTHRESH` and `BOQNAME`; the guide is [IBM MQ](https://github.com/laminardb/laminardb/blob/main/docs/IBMMQ.md).

**Runs in:** embedded, single-node server, cluster (one node at a time, the owner of the source's home vnode; only with `queue.manager` set and not with `FORMAT FPML`).
**Delivery:** at-least-once only, with checkpointing enabled; best effort is refused, and the embedded default is best effort, so set at-least-once explicitly; exactly-once is refused (LDB-5037).
**Build:** `ibmmq` feature; not in the Docker image; of the release binaries only x86_64 Linux (glibc) includes it. The IBM MQ client library must be installed at run time; building needs no IBM software.
**Formats:** JSON (default), CSV (several rows per message), RAW (alias BYTES; `value BYTEA` keeps bytes exactly), and FPML with the `fpml` feature. Avro and Debezium are refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `queue.manager` | none | Queue manager name, up to 48 characters. Without it, whichever queue manager the channel definition reaches is accepted. Required in a cluster. |
| `channel` | none | Server-connection channel, up to 20 characters. Set together with `connection.name`; excludes `ccdt.url`. |
| `connection.name` | none | `CONNAME` list `host(port)[,host(port)]`, up to 264 characters, tried in order. Set together with `channel`. |
| `ccdt.url` | none | Client channel definition table URL (`file://`, `http(s)://` or `ftp://`). Excludes `channel`, `connection.name` and the `tls.*` options. With none of the three, the client environment (`MQSERVER`, `MQCCDTURL`, `mqclient.ini`) selects the channel. |
| `username` | none | MQCSP user. |
| `password` | none | MQCSP password. Requires `username`. Use a `${ENV}` reference. |
| `application.name` | `laminardb` | Application name, up to 28 characters. |
| `tls.cipher.spec` | none | `SSLCIPH` CipherSpec, for example `ANY_TLS13_OR_HIGHER`, up to 32 characters. Required by every other `tls.*` option. |
| `tls.key.repository` | none | Key repository stem (`.kdb`) or PKCS#12 file. |
| `tls.key.repository.password` | none | Key repository password. Use a `${ENV}` reference. |
| `tls.certificate.label` | none | Client certificate label in the key repository. |
| `tls.peer.name` | none | `SSLPEER` filter that the server certificate must match. |
| `reconnect` | `disabled` | The source accepts only `disabled`, because a client reconnect backs out the unit of work holding uncheckpointed messages. |
| `client.library` | none | Path to the IBM MQ client library (`libmqm_r.so`, `libmqm_r.dylib` or `mqm.dll`). |
| `operation.timeout.ms` | `30000` | How long to wait for one MQI operation, 1 to 300000. Expiry ends the source but does not cancel the call already running. |

#### Source

| Option | Default | Description |
|---|---|---|
| `queue` | required | Queue to get from. |
| `wait.interval.ms` | `100` | Wait for the first message of a poll, 1 to 5000; later gets in the same poll do not wait. |
| `max.message.bytes` | `4194304` | Receive buffer, at most 104857600. A longer message is never delivered partially. |
| `max.batch.bytes` | `16777216` | Payload bytes per poll. Must satisfy `max.message.bytes` <= `max.batch.bytes` <= `max.uow.bytes`. |
| `max.uow.messages` | `10000` | Messages one unit of work may hold before intake waits for a checkpoint. Keep it at or below the queue manager's `MAXUMSGS`. |
| `max.uow.bytes` | `67108864` | Payload bytes one unit of work may hold before intake waits for a checkpoint. |
| `on.decode.error` | `fail` | `fail` stops the source; the message is backed out and redelivered, or, when oversized, stays on the queue. `backout-queue` (or `backout_queue`) moves it to `BOQNAME` in the same unit of work. |
| `convert` | `false` | `true` asks MQ to convert convertible formats such as `MQSTR` to UTF-8. Otherwise the body is delivered byte for byte. |
| `metadata.columns` | none | Comma-separated list of `msg_id`, `correl_id`, `group_id`, `msg_seq_number`, `msg_flags`, `msg_type`, `format`, `ccsid`, `encoding`, `persistence`, `priority`, `expiry`, `backout_count`, `reply_to_queue`, `reply_to_queue_manager`, `put_timestamp`, `put_application_name`, `user_identifier` and `properties`. |

Metadata columns are appended in the order listed above, each named with a leading underscore (`_msg_id`, `_backout_count`). `_msg_id`, `_correl_id` and `_group_id` are 24-byte binary values. `_put_timestamp` is a millisecond timestamp, NULL when blank. `_properties` is a list of `{name, value}` with the value as bytes. The text fields are `_format`, `_reply_to_queue`, `_reply_to_queue_manager`, `_put_application_name` and `_user_identifier`, and the remaining fields are Int32. `_expiry` is the remaining tenths of a second, `-1` when unlimited. With `FORMAT FPML`, see [FpML](#fpml) for the `fpml.*` options.

#### Production notes

- The client library is found in this order: `client.library`, then `MQ_INSTALLATION_PATH` (`lib64`, or `bin64` on Windows), then the platform loader path. One process loads one client library, so a second connector that names a different library fails at start.
- Intake pauses from each checkpoint barrier until that checkpoint is durable. It also pauses when `max.uow.messages`, `max.uow.bytes` or the queue manager's `MAXUMSGS` is reached. The unit of work stays open for one checkpoint interval, so size the queue manager's recovery log for that much traffic. A full log rolls the unit back (`MQRC_BACKED_OUT`), the source ends, and the messages are redelivered.
- At start the source reads `BOTHRESH` and `BOQNAME`. Start fails if `BOTHRESH` is set without `BOQNAME`, if `BOQNAME` resolves to another queue manager, or if `backout-queue` has no usable route. The connector never falls back to the dead-letter queue.
- Every restart backs out the open unit of work, which raises the `BackoutCount` of every uncheckpointed message. Set `BOTHRESH` well above the restarts you expect, or set it to 0 and rely on `on.decode.error`.
- `MQDISC` commits an open unit of work, so the source backs out explicitly on every exit path. If the process is killed, the queue manager backs out instead.
- In a cluster every node that may own the source must reach the named queue manager. A source without `queue.manager` is refused with a generic singleton-placement error. An exclusive queue opens on the next owner only after the previous owner's connection has gone.
- Segmented messages stop the source.
- The runtime user needs connect authority, `+get` and `+inq` on the queue, and `+put` on `BOQNAME`. It does not need set-context authority.

```sql title="Example"
CREATE SOURCE events (id BIGINT, label VARCHAR) FROM IBMMQ (
    'client.library' = '/opt/mqm/lib64/libmqm_r.so',
    'queue.manager' = 'QM1',
    'channel' = 'DEV.APP.SVRCONN',
    'connection.name' = 'mq1.example.com(1414)',
    'username' = 'app',
    'password' = '${MQ_PASSWORD}',
    'queue' = 'EVENTS.IN',
    'metadata.columns' = 'backout_count,format'
) FORMAT JSON;
```

### IBM MQ sink {#ibmmq-sink}

Puts each row as one message on one queue (local, alias, remote definition or cluster queue) under syncpoint, for example `CREATE SINK settled FROM results INTO IBMMQ (...) FORMAT JSON`. Every `max.uow.messages` messages are committed with `MQCMIT` before the write returns; the guide is [IBM MQ](https://github.com/laminardb/laminardb/blob/main/docs/IBMMQ.md).

**Runs in:** embedded, single-node server, cluster (every node puts its own share; the sink must read a `CREATE STREAM`, not a source).
**Delivery:** at-least-once with `persistence = 'persistent'` (the default); best effort in embedded and single-node mode; `not-persistent` and `as-queue-definition` allow best effort only and are refused in a cluster; exactly-once is refused (LDB-5035).
**Build:** `ibmmq` feature; not in the Docker image; of the release binaries only x86_64 Linux (glibc) includes it. The IBM MQ client library must be installed at run time.
**Formats:** JSON (default), CSV and RAW. FPML, Avro and Debezium are refused.

#### Connection

| Option | Default | Description |
|---|---|---|
| `queue.manager` | none | Queue manager name, as for the source. |
| `channel` | none | Server-connection channel, set together with `connection.name`, as for the source. |
| `connection.name` | none | `CONNAME` list, set together with `channel`, as for the source. |
| `ccdt.url` | none | CCDT URL; excludes `channel`, `connection.name` and the `tls.*` options. |
| `username` | none | MQCSP user. |
| `password` | none | MQCSP password. Requires `username`. Use a `${ENV}` reference. |
| `application.name` | `laminardb` | Application name, up to 28 characters. |
| `tls.cipher.spec` | none | `SSLCIPH` CipherSpec. Required by every other `tls.*` option. |
| `tls.key.repository` | none | Key repository stem or PKCS#12 file. |
| `tls.key.repository.password` | none | Key repository password. Use a `${ENV}` reference. |
| `tls.certificate.label` | none | Client certificate label. |
| `tls.peer.name` | none | `SSLPEER` filter for the server certificate. |
| `reconnect` | `disabled` | `disabled`, `qmgr` (reconnect to the same queue manager only) or `any`. |
| `client.library` | none | Path to the IBM MQ client library. |
| `operation.timeout.ms` | `30000` | Bound on one complete write, including all of its units of work, 1 to 300000. It is also the default write timeout. |

#### Message

| Option | Default | Description |
|---|---|---|
| `queue` | required | Target queue. |
| `target.queue.manager` | none | Queue manager that owns the target queue, for a queue on another queue manager. |
| `persistence` | `persistent` | `persistent`, `not-persistent` or `as-queue-definition` (underscores are also accepted). Only `persistent` is durable at commit. |
| `priority` | queue default | Literal priority, 0 to 9. Set it or `priority.column`, not both. |
| `priority.column` | none | Integer column for the priority. A value outside 0 to 9 fails the batch. |
| `expiry` | unlimited | Expiry in tenths of a second. Must be positive; omit it for unlimited. |
| `message.id.column` | none | Binary or text column for `MsgId`, up to 24 bytes, zero-padded. NULL, or no column, gets a new id from the queue manager. |
| `correlation.id.column` | none | Binary or text column for `CorrelId`, up to 24 bytes, zero-padded. |
| `reply.to.queue` | none | `ReplyToQ`, up to 48 characters. |
| `reply.to.queue.manager` | none | `ReplyToQMgr`, up to 48 characters. |
| `message.format` | `MQSTR` | Message format, up to 8 characters. The default is blank (`MQFMT_NONE`) for RAW over a binary column. |
| `ccsid` | `1208` | Coded character set id of text payloads. |
| `property.columns` | none | Comma-separated columns written as typed message properties: text as strings, binary as byte strings, Boolean, signed integers and floating point. NULL omits the property. |
| `max.uow.messages` | `1000` | Messages per committed unit of work. A larger batch commits in several units. |
| `sink.write.timeout.ms` | `operation.timeout.ms` | Engine write timeout for this sink, in milliseconds. Must be positive. |

A column can feed only one message field or property. Mapped columns are left out of the payload.

#### Production notes

- A write returns after `MQCMIT`, so persistent messages are logged by the queue manager. `not-persistent` and `as-queue-definition` sinks count as best effort, because the connector does not check the queue's `DEFPSIST`.
- A failed put backs out its unit of work. If an earlier unit of the same batch had already committed, or the commit outcome is unknown, the error is reported as an unknown outcome. Either way the sink ends, and replay from the last checkpoint can put duplicates.
- A message longer than the queue's `MAXMSGL` is reported as a configuration error.
- `operation.timeout.ms` covers the whole batch, so raise it for very large sink batches.
- The sink passes no context, so the queue manager records the connector's own user. The runtime user needs connect authority and `+put` on the target queue.

```sql title="Example"
CREATE STREAM doubled AS SELECT id, id * 2 AS doubled, label FROM events;

CREATE SINK out FROM doubled INTO IBMMQ (
    'client.library' = '/opt/mqm/lib64/libmqm_r.so',
    'queue.manager' = 'QM1',
    'channel' = 'DEV.APP.SVRCONN',
    'connection.name' = 'mq1.example.com(1414)',
    'username' = 'app',
    'password' = '${MQ_PASSWORD}',
    'queue' = 'EVENTS.OUT'
) FORMAT JSON;
```

### FIX source {#fix-source}

Connects to a FIX counterparty as an initiator, journals the selected application messages durably on local disk and emits them as typed rows, for example `CREATE SOURCE fills (...) FROM FIX (...)`. One source owns one session; it sends only session messages (Logon, Heartbeat, ResendRequest, Reject, Logout). The [FIX source guide](https://github.com/laminardb/laminardb/blob/main/docs/FIX_SOURCE.md) has the step-by-step setup, the Binance profile and the recovery contract.

**Runs in:** embedded and single-node server. Cluster mode rejects the source before I/O, because its journal and session state live on one node's disk.
**Delivery:** exactly-once or at-least-once; best effort is refused. Exactly-once also needs every sink in the pipeline to support exactly-once; see each sink's **Delivery** line. Checkpointing must be enabled, because the journal is released only by committed checkpoints.
**Build:** `fix` feature, off by default. Not in the Docker image. Included in every release binary except x86_64 Linux (musl). Building from source needs CMake and a C++17 compiler, because QuickFIX C++ is vendored and compiled.
**Formats:** FIX TagValue, decoded natively. A `FORMAT` clause is rejected. Supported versions are `FIX.4.2`, `FIX.4.4` and `FIXT.1.1` with one FIX 5.0 application version per source.

Unknown options are rejected before I/O, and no other QuickFIX engine setting can be passed through. Boolean options take exactly `true` or `false`.

#### Session

| Option | Default | Description |
|---|---|---|
| `host` | required | Counterparty host. |
| `port` | required | Counterparty port. |
| `begin.string` | `FIX.4.4` | `FIX.4.2`, `FIX.4.4` or `FIXT.1.1`. Any other version is rejected as not qualified. |
| `sender.comp.id` | required | SenderCompID (49) sent by this source. |
| `target.comp.id` | required | TargetCompID (56) of the counterparty. |
| `session.qualifier` | none | Engine session qualifier, part of the session identity. |
| `appl.ver.id` | none | Required with `FIXT.1.1`, rejected otherwise: `FIX.5.0`, `FIX.5.0SP1` or `FIX.5.0SP2`, sent as DefaultApplVerID (1137). A message or Logon carrying another application version stops the source. |
| `venue` | none | Empty for standard FIX, or `binance` for a Binance Spot drop-copy session. Any other value is rejected. |
| `counterparty.resends` | `true` | Set `false` when the counterparty does not answer ResendRequest with the original messages; every gap fill and every new sequence series is then flagged as possible loss. Implied `false` with `venue = 'binance'`, where `true` is rejected. |

#### Transport and TLS

| Option | Default | Description |
|---|---|---|
| `transport` | `tls` | `tls` (certificate chain and hostname verification) or `tcp` (plaintext). |
| `tcp.allow.remote` | `false` | Must be `true` for `transport = 'tcp'` to a host other than `localhost` or a loopback address. |
| `tls.ca.file` | public web roots | PEM CA bundle used instead of the bundled public roots; must hold at least one certificate. |
| `tls.server.name` | value of `host` | Name sent as SNI and verified against the server certificate; must be a valid DNS name or IP address. |
| `tls.client.cert.file` | none | PEM client certificate chain for mutual TLS. Set together with `tls.client.key.file`. |
| `tls.client.key.file` | none | PEM client private key for mutual TLS. Set together with `tls.client.cert.file`. |

#### Logon

| Option | Default | Description |
|---|---|---|
| `username` | none | Logon Username (553). Required with `venue = 'binance'`, where it is the Ed25519 API key. |
| `password` | none | Logon Password (554). Pass it as an environment reference such as `${FIX_PASSWORD}`; durable DDL refuses a literal secret. Rejected with `venue = 'binance'`. |
| `logon.key.file` | none | PEM PKCS#8 private key that signs the Logon, read at start. Required with `venue = 'binance'` (Ed25519 key) and rejected without it. |
| `logon.field.<tag>` | none | Static Logon body field. The tag must be a positive integer that is not a header or trailer tag and not owned by the engine or another option (95, 96, 98, 108, 141, 383, 553, 554, 789, 1137, and 25035 and 9406 with `binance`). The value must be non-empty without control characters. Stored with the definition, so not for secrets. |

#### Dictionary and messages

| Option | Default | Description |
|---|---|---|
| `dictionary.path` | required | QuickFIX data dictionary XML, at most 16 MiB; the application dictionary under `FIXT.1.1`. Its SHA-256 is fixed when the source is created and a copy is kept under `journal.path`; a changed file fails the next start. |
| `transport.dictionary.path` | none | Required with `FIXT.1.1`, rejected otherwise: the FIXT.1.1 transport dictionary XML, pinned the same way. |
| `messages` | required | Comma-separated application MsgType values to capture, for example `8,N`. Administrative types `0`, `1`, `2`, `3`, `4`, `5` and `A` are rejected, and every type must exist in the dictionary. |

#### Journal and limits

| Option | Default | Description |
|---|---|---|
| `journal.path` | required | Directory of the receive journal, the session sequence numbers and the pinned dictionaries. One live source may hold it; a second fails to open it. |
| `journal.sync` | `fsync` | `fsync` (group-committed flushes; survives host and power failure) or `os` (operating-system buffering; survives process failure only). |
| `journal.max.bytes` | `1073741824` (1 GiB) | Retained journal bytes above which intake pauses until checkpoints commit. At least 1 MiB. |
| `journal.segment.bytes` | `67108864` (64 MiB) | Segment size, 1 MiB to 4 GiB, holding at least two messages of `max.message.bytes` plus 1 KiB each. Retention deletes whole segments. |
| `max.message.bytes` | `1048576` (1 MiB) | Largest accepted application message, 1024 bytes to 16 MiB. A larger message stops the source. Sent to the counterparty as MaxMessageSize (383), except with `binance`. |
| `max.rows.per.message` | `10000` | Most rows and list entries one message may expand into, 1 to 1,000,000. |

#### Timers and schedule

| Option | Default | Description |
|---|---|---|
| `heartbeat.interval.seconds` | `30` | HeartBtInt (108), 1 to 3600; 5 to 60 with `binance`. |
| `reconnect.interval.seconds` | `5` | Fixed engine reconnect interval, 1 to 3600. |
| `logon.timeout.seconds` | `10` | Logon response timeout, 1 to 600. |
| `logout.timeout.seconds` | `2` | Logout response timeout, 1 to 600. |
| `schedule.start.time` | `00:00:00` | Session start time, `HH:MM:SS`. |
| `schedule.end.time` | `00:00:00` | Session end time, `HH:MM:SS`. |
| `schedule.start.day` | none | Weekly session start day, passed unchanged to QuickFIX, for example `Monday`. Set together with `schedule.end.day`. |
| `schedule.end.day` | none | Weekly session end day. Set together with `schedule.start.day`. |
| `schedule.time.zone` | `utc` | `utc` or `local` (the host's local time). Other zones are rejected. |

#### Validation and sequence numbers

| Option | Default | Description |
|---|---|---|
| `reset.on.logon` | `false` | Reset sequence numbers at every Logon. Forced to `true` with `binance`, where `false` is rejected. |
| `reset.on.logout` | `false` | Reset sequence numbers after Logout. |
| `reset.on.disconnect` | `false` | Reset sequence numbers after a disconnect. |
| `validate.user.defined.fields` | `true` | Validate user-defined fields (tags 5000 and above). Defaults to `false` with `binance` unless set. |
| `validate.fields.out.of.order` | `true` | Reject header, body and trailer ordering errors. |
| `validate.fields.have.values` | `true` | Reject fields without values. |
| `allow.unknown.message.fields` | `false` | Accept fields the dictionary does not define for a message. Defaults to `true` with `binance` unless set. |
| `check.latency` | `true` | Reject messages whose SendingTime is older than `max.latency.seconds`. |
| `max.latency.seconds` | `120` | SendingTime accuracy bound, 1 to 86,400. |
| `on.sequence.reset` | `fail` | `fail` stops the source at a SequenceReset-Reset that skips sequence numbers; `continue` emits the following row with `gap_before = true`. |

#### Columns

| Option | Default | Description |
|---|---|---|
| `column.<name>` | required per column | Field path for a declared column (see the path table below). Columns named `_fix_<metadata>` map to connector metadata without an option. A mapping that names no declared column is rejected. |
| `column.<name>.<field>` | none | Member tag or nested group for one struct field of a `GROUP` list column. |
| `expand` | none | Repeating-group count tag whose entries become rows; required by `GROUP[].TAG` paths. |
| `expand.empty` | `row` | `row` keeps one row for a message without entries; `skip` drops the message. |
| `timestamp.precision` | `exact` | `exact` fails on digits finer than the column unit; `truncate` drops them. SQL `TIMESTAMP` columns are microseconds. |
| `fpml.field` | none | With the `fpml` feature: tag of a DATA or XMLDATA body field holding one FpML document, such as SecurityXML (1185). Adds a nullable `fpml` struct column; see [FpML format](#fpml). The other `fpml.*` options are accepted only with this one. |

| Path | Reads |
|---|---|
| `TAG` | Body field. |
| `header.TAG`, `trailer.TAG` | Header or trailer field. |
| `GROUP.TAG`, `GROUP.NESTED.TAG` | One member of every group entry, as an array in entry order. |
| `GROUP` | The whole group as a list of structs, fields mapped with `column.<name>.<field>`. |
| `GROUP[].TAG` | Field of the current `expand` entry. |
| `@name` | Metadata: `msg_type`, `seq_num`, `series`, `row`, `poss_dup`, `poss_resend`, `received_at`, `journal_index`, `session`, `message` or `gap_before`. |

Column types are `VARCHAR`, `BYTEA`, `BOOLEAN`, `INT`, `BIGINT`, `DECIMAL(p, s)`, `TIMESTAMP`, `DATE` and arrays of these. Values are converted exactly: a missing field in a `NOT NULL` column or a value that does not fit stops the source at that journal record.

#### Production notes

- The journal and session state are node-local. To move a source, stop the pipeline, copy the whole `journal.path` directory and start it on the new host; never run two copies.
- A full journal pauses intake: the session logs out and refuses Logon until committed checkpoints release segments (`fix_source_journal_paused` is 1 meanwhile). Watch `fix_source_journal_retained_bytes` against `journal.max.bytes` and the filesystem.
- TLS runs through a local bridge: the engine connects in plaintext to an ephemeral loopback port owned by the source. Run the server where untrusted local users cannot open loopback connections. Certificates and keys are read at start, so rotation needs a restart. Connect and handshake each time out after 10 seconds.
- Outbound messages are never persisted, so the Logon password is not written to disk. `username` is not treated as a secret, so pass a Binance API key as `${VAR}` yourself.
- With `on.sequence.reset = 'fail'` an unrecoverable reset stops the source until an operator reconciles the gap and sets `continue`. Gap rows carry `gap_before = true` and set `fix_source_feed_incomplete`; reconcile those intervals with the venue.
- A retransmission of an already journaled sequence number is compared by content and dropped; different content stops the source.
- Changing the session identity, dictionary content, `messages`, validation flags, `venue` or `counterparty.resends` invalidates the existing journal. To change only the column mapping, drop and recreate the source with the same `journal.path`; it replays from the oldest retained record.
- `venue = 'binance'` needs `begin.string = 'FIX.4.4'`, `target.comp.id = 'SPOT'`, a `sender.comp.id` of 1 to 8 letters, digits, `-` or `_`, `username` and `logon.key.file`. Binance answers no ResendRequest, so reports sent while no session is logged on are never delivered.

```sql title="Example"
CREATE SOURCE fills (
    exec_id VARCHAR NOT NULL,
    symbol VARCHAR NOT NULL,
    last_qty DECIMAL(18, 4) NOT NULL,
    transact_time TIMESTAMP NOT NULL,
    _fix_seq_num BIGINT NOT NULL,
    WATERMARK FOR transact_time AS transact_time - INTERVAL '1' SECOND
) FROM FIX (
    host = 'fix.venue.example',
    port = '9443',
    'tls.ca.file' = '/etc/laminardb/fix/venue-ca.pem',
    'sender.comp.id' = 'LAMINAR',
    'target.comp.id' = 'VENUE',
    username = 'laminar',
    password = '${FIX_PASSWORD}',
    'dictionary.path' = '/etc/laminardb/fix/venue-FIX44.xml',
    messages = '8',
    'journal.path' = '/var/lib/laminardb/fix/venue',
    'column.exec_id' = '17',
    'column.symbol' = '55',
    'column.last_qty' = '32',
    'column.transact_time' = '60'
);
```

### FpML format {#fpml}

Reads one complete FpML document per file or message, validates it against the pinned FpML 5.13 Recommendation 2 (build 8) confirmation-view schema, checks its internal references and projects it into typed rows through a profile, for example `CREATE SOURCE trades FROM FILES (...) FORMAT FPML` or `CREATE SOURCE messages FROM KAFKA (...) FORMAT FPML`. The profile defines the columns, so the source declares none (a watermark may be added). The [FpML guide](https://github.com/laminardb/laminardb/blob/main/docs/FPML_SOURCE.md) covers profiles, custom schemas and recovery in detail.

**Runs in:** embedded and single-node server, on these transports: the [files source](#file-source) with a local path only (one document per file); the [Kafka](#kafka-source), [RabbitMQ](#rabbitmq-source) and [IBM MQ](#ibmmq-source) sources (one document per message, one row per document); and `fpml.field` on the [FIX source](#fix-source). Every transport refuses FpML in a cluster: object-store directories refuse it, Kafka, RabbitMQ and IBM MQ refuse `FORMAT FPML` there, and the FIX source is node-local.
**Delivery:** set by the transport, with no extra FpML rule. A local files source or Kafka admits exactly-once, at-least-once and best effort; RabbitMQ and IBM MQ admit at-least-once only; a FIX field admits exactly-once and at-least-once.
**Build:** `fpml` feature, off by default. Not in the Docker image. Included in every release binary except x86_64 Linux (musl). Building from source needs CMake and a C compiler, because libxml2 is vendored and compiled.
**Formats:** `FORMAT FPML` on sources only; there is no FpML sink format, and the files sink rejects it. Kafka, RabbitMQ and IBM MQ built without the feature reject `FORMAT FPML`.

#### Profile and schema

| Option | Default | Description |
|---|---|---|
| `fpml.profile` | `fpml-5-13-confirmation-trade` on files; `fpml-5-13-confirmation-document` on Kafka, RabbitMQ, IBM MQ and FIX | Name of a bundled profile (table below). Cannot be set together with `fpml.profile.path`. On Kafka, RabbitMQ, IBM MQ and FIX the profile must produce one row per document. |
| `fpml.profile.path` | none | Path of your own profile TOML file, instead of a bundled profile. |
| `fpml.schema.path` | bundled closure | Directory holding a `closure.toml` and its schema files. `base` may name only the bundled `fpml-5-13-8-rec-2/confirmation`; at most 256 files of up to 16 MiB each, relative paths inside the directory, every file pinned by SHA-256. |
| `fpml.references` | `resolve` | `resolve` checks that every `href` points at an `id`; `schema` also checks the target's type. |
| `fpml.field` | none | FIX source only: tag of the DATA or XMLDATA body field that carries the document. See [FIX source](#fix-source). |

#### Limits

Every limit must be greater than zero. A document over any limit is rejected; limits never truncate a document.

| Option | Default | Description |
|---|---|---|
| `fpml.max.document.bytes` | `16777216` (16 MiB) | Largest document, at most 256 MiB. On the files source it also caps the file size. |
| `fpml.max.depth` | `64` | Element nesting depth. |
| `fpml.max.elements` | `250000` | Elements in one document. |
| `fpml.max.attributes.per.element` | `32` | Attributes, namespace declarations included, on one element. |
| `fpml.max.text.bytes` | `1048576` (1 MiB) | Bytes of one text node, CDATA section, comment or attribute value. |
| `fpml.max.namespace.declarations` | `64` | Namespace declarations in one document. |
| `fpml.max.ids` | `100000` | `id` attributes in one document. |
| `fpml.max.references` | `100000` | `href` attributes in one document. |
| `fpml.max.rows` | `10000` | Rows one document may produce. |
| `fpml.max.staged.bytes` | `67108864` (64 MiB) | Converted data held for one document before its rows are released. |

#### Bundled profiles

| Profile | One row per |
|---|---|
| `fpml-5-13-confirmation-trade` | Trade of any asset class, without product economics |
| `fpml-5-13-confirmation-rates` | Interest rate trade |
| `fpml-5-13-confirmation-fx` | FX trade or term deposit |
| `fpml-5-13-confirmation-credit` | Credit derivative trade |
| `fpml-5-13-confirmation-equity-options` | Equity option, forward or accumulator |
| `fpml-5-13-confirmation-equity-swaps` | Total return or dividend swap |
| `fpml-5-13-confirmation-equity-volatility` | Variance, volatility or correlation swap |
| `fpml-5-13-confirmation-commodity` | Commodity trade |
| `fpml-5-13-confirmation-securities` | Repo, securities lending or instrument trade |
| `fpml-5-13-confirmation-cross-asset` | Generic, standard or strategy trade |
| `fpml-5-13-confirmation-document` | Document |
| `fpml-5-13-confirmation-loan-servicing` | Loan servicing event |
| `fpml-5-13-confirmation-loan-trading` | Loan allocation or loan trade event |
| `fpml-5-13-confirmation-loan-facilities` | Loan facility |

#### Production notes

- A rejected document stops a Kafka source under at-least-once or exactly-once; under best effort Kafka skips it. The files source stops at the document, and a FIX source stops at the journal record holding it, again after every restart.
- RabbitMQ and IBM MQ can set rejected documents aside through the broker: `on.decode.error = 'reject'` with a dead-letter exchange on RabbitMQ, `on.decode.error = 'backout-queue'` with `BOTHRESH` and a local `BOQNAME` on IBM MQ.
- The schema bundle and profile are fixed when the source is created. A different bundle or profile fails the next start with a schema mismatch; drop and recreate the source to change either.
- Raise `fpml.max.document.bytes` together with the transport's own limit: `record.max.bytes` on Kafka, `max.message.bytes` on RabbitMQ, IBM MQ and FIX.
- Only UTF-8 documents are accepted. DTDs, processing instructions, external entities, network access and schema location hints are never used.
- Each source validates on one dedicated thread holding one document at a time, so a slow document applies backpressure. Pick the narrowest profile that has the columns you need; wide asset-class profiles cost more per document.
- A profile's columns, nested fields included, must fit within 4096 fields and 32 levels of nesting.
- The files and Kafka sources do not reject unknown `fpml.*` keys, so a misspelt option is ignored there; RabbitMQ and IBM MQ reject them.

```sql title="Example"
CREATE SOURCE trades (
    WATERMARK FOR creation_time_utc AS creation_time_utc - INTERVAL '1' SECOND
) FROM FILES (
    'path' = '/data/fpml/confirmations',
    'fpml.profile' = 'fpml-5-13-confirmation-trade'
) FORMAT FPML;
```

### WebSocket source {#websocket-source}

Connects as a client to one or more `ws://` or `wss://` URLs and decodes each text or binary message into rows: `CREATE SOURCE feed (...) FROM WEBSOCKET (...) FORMAT JSON`. It keeps no read position, so a reconnect can lose or repeat messages.

**Runs in:** embedded and single-node server. A cluster refuses it.
**Delivery:** best effort only. A server's default `at_least_once` refuses it, so set `[server] delivery = "best_effort"`.
**Build:** `websocket` feature, on by default in the server and the embedded library, including the Docker image and every release binary.
**Formats:** `JSON` (default, one object per message), `CSV` (one comma-separated record per message, no header) or `BINARY` (the whole message into one `BYTEA` column). Columns must be declared.

#### Connection

| Option | Default | Description |
|---|---|---|
| `url` | required | One URL, or a comma-separated list tried in order on each reconnect. Each must be `ws://` or `wss://` with a host. |
| `subscribe.message` | none | Text message sent after every successful handshake, reconnects included. |
| `reconnect.enabled` | `true` | `false` stops the source with an error at the first disconnect. |
| `reconnect.initial.delay.ms` | `100` | First reconnect delay; greater than 0 and not above `reconnect.max.delay.ms`. |
| `reconnect.max.delay.ms` | `30000` | Upper limit of the exponential backoff; greater than 0. Each delay varies by up to 25 %. |
| `reconnect.max.retries` | none | Reconnect attempts before the source fails; unset means no limit. The count resets after a connection that stayed up for 30 s. |
| `on.backpressure` | `block` | `block` stops reading, so TCP backpressure reaches the sender; `drop_newest` discards the arriving message and counts it. |
| `max.message.size` | `67108864` | Largest message in bytes, 1 to 67108864 (64 MiB). |

#### JSON decoding

These options are accepted only with `FORMAT JSON`.

| Option | Default | Description |
|---|---|---|
| `json.path` | none | Dot path to the object the columns are read from, for example `data.trade`. |
| `json.column.<column>` | none | Dot path from the message root for one declared column; overrides `json.path` for that column. |
| `json.column.<column>.epoch_unit` | `millis` | Unit of a numeric value read into a `TIMESTAMP` column: `seconds`, `millis`, `micros` or `nanos`. |
| `json.explode` | none | Comma-separated declared columns whose value is an array; each element becomes a row. |
| `schema.enforcement` | `coerce` | `coerce` converts values where it can, `strict` fails on the first type mismatch, `permissive` writes null and counts the mismatch. |
| `nested.as.jsonb` | `false` | `true` stores nested objects as binary JSONB instead of JSON text. |

#### Production notes

- Unknown options are refused, and so are options from earlier releases (`event.time.field`, `event.time.format`, `mode`, `bind.address`, `max.connections`, `path`, `ping.interval.ms`, `ping.timeout.ms` and `auth.*`), each with an error that names it.
- There are no TLS or authentication options. `wss://` uses the operating system's TLS library, and credentials have to travel in the URL or in `subscribe.message`. URLs are redacted in logs.
- Between the socket and the pipeline the source holds at most 10,000 messages and 64 MiB of payload; `on.backpressure` decides what happens when that is full.
- Connecting, sending the subscription message and answering a ping each time out after 5 s.
- The source cannot resume from a checkpoint: after a restart it reads whatever the remote end sends from then on.

```sql title="Example"
CREATE SOURCE timed_feed (
    id BIGINT,
    ts TIMESTAMP,
    WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) FROM WEBSOCKET (
    'url' = 'wss://feed-1.example.com/ws,wss://feed-2.example.com/ws',
    'subscribe.message' = '{"op":"subscribe","channel":"events"}',
    'json.column.ts' = 'meta.time_us',
    'json.column.ts.epoch_unit' = 'micros'
) FORMAT JSON;
```

### WebSocket sink {#websocket-sink}

Sends rows as JSON over WebSocket: `CREATE SINK live FROM priced INTO WEBSOCKET (...)`. In `server` mode (the default) the sink listens on a TCP port and fans frames out to every subscribed client; in `client` mode it connects to one external endpoint and sends one JSON text message per row.

**Runs in:** embedded and single-node server. A cluster refuses both modes.
**Delivery:** best effort only. A server's default `at_least_once` refuses it, so set `[server] delivery = "best_effort"`.
**Build:** `websocket` feature, on by default in the server and the embedded library, including the Docker image and every release binary.
**Formats:** always JSON. A `FORMAT` clause is refused.

| Option | Default | Description |
|---|---|---|
| `mode` | `server` | `server` or `client`. |
| `bind.address` | none | Server mode: listen address as `host:port`, for example `0.0.0.0:9090`. Required in server mode and refused in client mode. |
| `max.connections` | `10000` | Server mode: concurrent clients, 1 to 65536. Further connections are closed. |
| `ping.interval.ms` | `30000` | Server mode: interval between pings, at least 1000. |
| `ping.timeout.ms` | `10000` | Server mode: time allowed for a pong, at least 1000. |
| `url` | none | Client mode: `ws://` or `wss://` URL with a host. Required in client mode and refused in server mode. |
| `sink.write.timeout.ms` | `10000` | Deadline for one write, in milliseconds; a positive integer. |

#### Server protocol

A client must send `{"action":"subscribe"}` within 5 s of the handshake. The sink answers `{"type":"subscribed","subscription_id":"sub_<n>"}` and then sends `{"type":"data","data":[...],"sequence":<n>}` text frames, where `data` holds the rows.

#### Production notes

- Server mode has no TLS and no authentication. Keep it on a trusted network or put it behind a reverse proxy that terminates TLS and authenticates clients. This sink is separate from the server's own `/ws/{name}` subscription endpoint.
- Frames are at most 256 KiB and all clients share a ring of 32 frames. A batch that needs more than 32 frames fails the write, and a client that falls behind the ring is disconnected rather than sent a sequence with a gap in it.
- Client mode must connect when the sink opens, reconnects with a fixed backoff (100 ms rising to 30 s, no retry limit) and fails a write while it is disconnected.
- Unknown options are refused, and so are options from earlier releases (`reconnect.*`, `per.client.buffer*`, `slow.client.*`, `replay.buffer.*`, `buffer.on.disconnect`, `path`, `batch.max.size`, `batch.interval.ms` and `auth.*`).
- The sink is append-only: input that carries deletes or retractions is refused.

```sql title="Example"
CREATE STREAM priced AS SELECT symbol, price, ts FROM trades;

CREATE SINK live_prices FROM priced INTO WEBSOCKET (
    'mode' = 'server',
    'bind.address' = '0.0.0.0:9090',
    'max.connections' = '500'
);
```

### OpenTelemetry source {#otel-source}

Runs an OTLP/gRPC receiver for one signal type (traces, metrics or logs) and turns each export request into rows of a fixed schema: `CREATE SOURCE spans FROM OTEL (...)`. Run one source, on its own port, per signal. There is no `FORMAT` clause.

**Runs in:** embedded and single-node server. A cluster refuses it.
**Delivery:** best effort only. A server's default `at_least_once` refuses it, so set `[server] delivery = "best_effort"`.
**Build:** in every build (`otel` feature, on by default), including the Docker image and every release binary.

| Option | Default | Description |
|---|---|---|
| `port` | `4317` | TCP port to listen on. The port is bound when the source starts, so a port already in use fails the start. |
| `bind.address` | `0.0.0.0` | Listen address. `bind_address` is accepted as another spelling. |
| `signals` | `traces` | `traces`, `metrics` or `logs`; the singular forms and the key `signal` are also accepted. One signal per source. |
| `batch_size` | `1024` | Rows per batch handed to the pipeline; greater than 0. `batch.size` is accepted as another spelling. |
| `channel_capacity` | `64` | Batches held between the receiver and the pipeline; greater than 0. `channel.capacity` is accepted as another spelling. |

#### Columns

A declared column list must match these columns in order and name; it is simpler to declare none. Attribute columns hold JSON text, and every signal ends with `_laminar_received_at TIMESTAMP` (nanoseconds), the time the receiver took the request.

| Signal | Columns |
|---|---|
| `traces` | `trace_id`, `span_id`, `parent_span_id`, `trace_state`, `name`, `kind`, `start_time_unix_nano`, `end_time_unix_nano`, `duration_ns`, `status_code`, `status_message`, `resource_service_name`, `resource_service_version`, `resource_attributes`, `scope_name`, `scope_version`, `attributes`, `events_count`, `links_count`, `_laminar_received_at` |
| `metrics` | `metric_name`, `metric_description`, `metric_unit`, `metric_type` (0 gauge, 1 sum, 2 histogram, 3 exponential histogram, 4 summary), `timestamp_unix_nano`, `value_double`, `value_int`, `histogram_count`, `histogram_sum`, `resource_service_name`, `resource_attributes`, `scope_name`, `attributes`, `_laminar_received_at` |
| `logs` | `timestamp_unix_nano`, `observed_timestamp_unix_nano`, `severity_number`, `severity_text`, `body_string`, `trace_id`, `span_id`, `resource_service_name`, `resource_attributes`, `scope_name`, `attributes`, `_laminar_received_at` |

#### Production notes

- The receiver serves plain gRPC only: no TLS, no authentication and no compression. Set the exporter's compression to `none` (the OpenTelemetry Collector's OTLP exporter sends gzip by default) and keep the port on a trusted network. OTLP over HTTP is not served.
- When the pipeline falls behind, an export waits up to 5 s for room and then fails with `RESOURCE_EXHAUSTED`, which OTLP exporters retry with backoff. Rows of that request that were already handed over are not withdrawn, so a retry can repeat them.
- Options are not checked against a list of known keys, so a misspelt key is ignored without an error.
- The source cannot resume from a checkpoint: an export sent while the pipeline is stopped is lost unless the exporter retries it.

```sql title="Example"
CREATE SOURCE spans FROM OTEL (
    'port' = '4317',
    'signals' = 'traces'
);

CREATE SOURCE app_logs FROM OTEL (
    'port' = '4319',
    'signals' = 'logs',
    'batch_size' = '2048'
);
```

### Generator source {#generator-source}

Emits a numbered sequence at a fixed rate with no external system, for demonstrations, tests and load: `CREATE SOURCE gen FROM GENERATOR (...)`. Row `i` is `(seq = i, ts_ms = i * 1000 / rows.per.second, value = 'v' || i)`, and the output depends only on the position, so the source replays exactly. The schema is fixed: `seq BIGINT NOT NULL`, `ts_ms BIGINT NOT NULL`, `value VARCHAR NOT NULL`; a declared column list must match it in order and name.

**Runs in:** embedded, single-node server, cluster (with `splits` only; each channel is generated by its vnode owner).
**Delivery:** exactly-once, at-least-once or best effort; in a cluster exactly-once or at-least-once, with `splits`.
**Build:** always built in; no feature is needed.

| Option | Default | Description |
|---|---|---|
| `rows.per.second` | `1000` | Emission rate; an integer greater than 0. |
| `batch.max.size` | `1024` | Rows per batch; `0` is treated as `1`. |
| `max.rows` | none | Stop emitting after this many rows. The source then stays open and idle, so the pipeline does not finish. |
| `splits` | none | Spread the sequence over this many channels, 1 to 65535; row `i` goes to channel `i` modulo `splits`. Required in a cluster. |

#### Production notes

- `ts_ms` starts at 0 and advances at `rows.per.second`, so it is synthetic time from the Unix epoch, not wall-clock time.
- Without `splits` a cluster refuses the source; with `splits` it is certified exactly-once across cluster nodes.
- A topology migration cannot add a generator to a running cluster; create it together with the pipeline.
- Options are not checked against a list of known keys, so a misspelt `rows.per.second` falls back to 1000 rows per second without an error.

```sql title="Example"
CREATE SOURCE gen FROM GENERATOR (
    'splits' = '4',
    'rows.per.second' = '4000',
    'batch.max.size' = '64'
);

CREATE MATERIALIZED VIEW totals AS
SELECT COUNT(*) AS n, SUM(seq) AS total FROM gen;
```

### Build features {#build-features}

Each connector is a Cargo feature. The `laminardb` server and the embedded `laminar-db` library turn on the common connectors by default; RabbitMQ, IBM MQ, FIX and FpML are opt-in. The generator source is always built.

The Docker image is built with the server's default features only. The release binaries are built with these feature sets:

| Release binary | Connectors beyond the default build |
|---|---|
| `x86_64-unknown-linux-gnu` | every feature: RabbitMQ, IBM MQ, FIX, FpML, Kafka zstd compression, Iceberg on GCS and Azure |
| `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-pc-windows-msvc` | FIX and FpML |
| `x86_64-unknown-linux-musl` | none (OpenSSL is compiled in) |

| Feature | Turns on | Default build | Docker image | Release binaries | Native dependencies to build from source |
|---|---|---|---|---|---|
| `kafka` | Kafka source and sink, Avro with a schema registry | yes | yes | all | CMake and a C/C++ compiler (librdkafka is compiled from source); `perl` and `make` (OpenSSL is compiled from source) |
| `kafka-zstd` | zstd compression in the Kafka client | no | no | x86_64 Linux (glibc) | none beyond `kafka` |
| `postgres-cdc` | PostgreSQL CDC source and PostgreSQL lookup tables | yes | yes | all | none |
| `postgres-sink` | PostgreSQL sink | yes | yes | all | none |
| `mongodb-cdc` | MongoDB change-stream source, MongoDB sink and lookup tables | yes | yes | all | none |
| `nats` | NATS source and sink | yes | yes | all | none |
| `websocket` | WebSocket source and sink | yes | yes | all | on Linux, OpenSSL headers when `kafka` is off (with `kafka` on, the compiled-in OpenSSL is used); none on macOS and Windows |
| `otel` | OpenTelemetry OTLP/gRPC source | yes | yes | all | none |
| `files` | Files source and sink | yes | yes | all | none |
| `delta` (server), `delta-lake-all` (library) | Delta Lake source and sink with S3, Azure, GCS, Unity Catalog and AWS Glue; each backend is also its own feature: `delta-lake`, `delta-lake-s3`, `delta-lake-azure`, `delta-lake-gcs`, `delta-lake-unity`, `delta-lake-glue` | yes | yes | all | none |
| `iceberg` | Iceberg source and sink with a REST catalogue on S3 or the local file system | yes | yes | all | none |
| `iceberg-gcs` | Iceberg tables on Google Cloud Storage | no | no | x86_64 Linux (glibc) | none |
| `iceberg-azure` | Iceberg tables on Azure Data Lake Storage | no | no | x86_64 Linux (glibc) | none |
| `parquet-lookup` | Parquet support for lookup tables | yes | yes | all | none |
| `rabbitmq` | RabbitMQ source and sink | no | no | x86_64 Linux (glibc) | none |
| `ibmmq` | IBM MQ source and sink | no | no | x86_64 Linux (glibc) | none to build; the IBM MQ client library at run time |
| `fix` | FIX source | no | no | all except x86_64 Linux (musl) | CMake and a C++ compiler (QuickFIX is compiled from source) |
| `fpml` | `FORMAT FPML` and `fpml.field` (also turns on `files`) | no | no | all except x86_64 Linux (musl) | CMake and a C compiler (libxml2 is compiled from source) |
| `cluster` | cluster mode (server default) | server only | yes | all | none |
| `aws`, `gcs`, `azure` | checkpoints on S3, GCS and Azure (server defaults) | server only | yes | all | none |
| `vendored-openssl` | compile OpenSSL into the server | no | no | x86_64 Linux (musl) | `perl` and `make` |

Every build needs Rust 1.95 or newer and a C compiler. The default build also needs CMake, `perl` and `make` for the Kafka client. No host `protoc` is needed: the protobuf compiler used for cluster and remote-process code is vendored.

To build the server with the opt-in connectors:

```bash title="Build from source"
cargo build --release -p laminar-server --bin laminardb --features "rabbitmq,ibmmq,fix,fpml"
```

The server release archives include the QuickFIX, libxml2 and FpML licence notices that the `fix` and `fpml` features require.
