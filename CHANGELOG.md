# Changelog

## [Unreleased]

### Fixed

- Cluster: a node no longer takes itself for fenced when two of its threads read its identity at the
  same moment. That could fail a step of a topology change, or fault the pipeline and start a recovery.
- Cluster: a topology change that adds a source can be requested again with the same `operation_id`
  after the cluster has trimmed the first request from its history. It could fail at every attempt
  until it ended after three minutes.

## [0.48.0]

Upgrading a cluster: nodes can be replaced one at a time, unless the cluster runs a process function.
Then stop every node first, as for a new handler: a node of this release does not start beside nodes
of 0.47.0, which cannot read all of its state. The state continues.

### Added

- Process functions: exactly-once delivery in embedded, single-node server and cluster mode, with the
  sources and sinks that are certified for it, such as Kafka to Kafka or Delta Lake. State, timers
  and the output in the sinks count every row that is not late once. After a failure, a source
  decides again which rows are late, and what a handler writes to another system can repeat.
- Process functions: outputs besides the main one, in every mode. `named_outputs` in the manifest
  declares up to 16 of them, each with its own schema. A handler returns their rows in
  `Changes.named_outputs`, and each is a stream that a sink, a view or a query reads: the named output
  `alerts` of the output `totals` is the stream `totals_alerts`.
- Process functions: dead letters. With `record_error_policy = "dead_letter"` the rows and timers that
  a handler reports a `RecordError` for go to the stream `<output>_dead_letter`, with the input
  columns, the handler's message and the time. `late_row_policy = "dead_letter"` sends late rows there too. See
  [the guide](python/laminardb_process/README.md#dead-letters).
- Process functions: `ProcessHarness.take_output` returns the rows of a named output and the dead
  letters in a unit test, and `GET /api/v1/process-functions` lists the streams of these outputs in
  `side_outputs`.
- Process functions: a topology change keeps the state and the timers of every function, on one node
  and in a cluster. Sources, views and sinks beside a function can be added and dropped while the
  pipeline runs, and a single-node server with `config_topology = "migrate"` can start with
  `[[process_function]]` sections.
- Process functions: a topology change adds and drops them, in every mode and over the checkpoints of
  0.47.0 too. `CREATE STREAM totals AS SELECT * FROM laminar_process('events')` creates every output of
  a registered function, which starts empty at the checkpoint of the change, and `DROP STREAM totals`
  drops them with the state. On one node a reload adds and removes `[[process_function]]` sections, and
  so does a start with `config_topology = "migrate"`, except under exactly-once delivery. In a cluster,
  first restart the nodes one at a time with the new section. `GET /api/v1/process-functions` has
  `running`, which is false for a function that the pipeline does not hold. See
  [adding and dropping a function](python/laminardb_process/README.md#adding-and-dropping-a-function).
- Process functions, in Rust: a function can be registered beside a running pipeline that keeps a
  local catalog. `LaminarDB::unregister_process_function` forgets one that does not run,
  `LaminarDB::declare_topology_with_process_functions` declares a topology with its functions, and
  `LaminarDB::has_topology_catalog` says whether a declaration would migrate.
- Process functions: a later version can add columns at the end of `state_schema`. It names them in
  `added_state_columns`, and they are null in the state that an earlier version saved.
- Process functions: a function can read a stream as well as a source, in every mode: a projection, a
  `UNION ALL`, an interval join, a closed window or the output of another function. Its outputs carry
  their event time, so an interval join, a `UNION ALL`, a view with a time-based retention and another
  function can read them, and in a cluster a window too. A window over dead letters is refused, because
  they are not in event-time order. Several functions can read one source. On one node a
  `DROP … CASCADE` that reaches a function needs a stopped pipeline.
- Process functions: `LaminarDB::execute_cluster_bootstrap_batch` adds the outputs of each registered
  function that the batch does not define. A batch that defines one output with its digest has to define
  them all.
- Process functions: timers by the wall clock, in every mode. The timers in
  `processing_time_timer_names` fire while no row arrives too, and those that came due while the
  pipeline was stopped fire soon after it starts. `processing_time_us` in a call is the engine's clock.
- Process functions: `state_ttl` removes the state and the timers of a key that long after its latest
  row, by event time, in every mode. `process_expired_keys_total` counts such keys. A later version can
  add, change or remove it and keeps the state, in a cluster after a full stop. See
  [the guide](python/laminardb_process/README.md#state-that-expires).
- Server and Helm chart: `source_sql` in `[[process_function]]`, and `sourceSql` in the chart, are
  optional when something else in the configuration defines the `source`.
- `GET /api/v1/graph` and `LaminarDB::pipeline_topology` show the streams of process functions, with
  what they read and what reads them.
- MongoDB sink: exactly-once delivery with every `write.mode` in embedded and single-node server
  mode, and with `insert` and `upsert` in cluster mode, where the leader publishes the documents of
  every node. The documents of a checkpoint are published after it commits, in a transaction that
  also advances the sink's record in `commit.collection` (default `laminardb_commits`, created when
  missing). A checkpoint of more than 16 MiB, or more than the server's cache can hold, takes
  several transactions, so readers can see a part of it first. The sink needs a replica set or a
  sharded cluster and an ordinary collection, and for `upsert` an index on the key fields and no
  unique index without them, other than the one on `_id`. `epoch.max.bytes` bounds what one node
  adds to a checkpoint. Create such a sink in a cluster only when every node runs this release.
- MongoDB sink: `DECIMAL`, `DATE`, `BYTEA`, array, struct and map columns, with `write.mode=insert`
  and `write.mode=upsert`, in embedded, single-node server and cluster mode. A decimal is stored
  exactly, so one of more than 34 digits has to be cast. A nested value cannot be an upsert key.
  Documents that do not fit one working set go out in several bulk writes instead of stopping the
  sink.
- Cluster: Delta Lake, Iceberg, PostgreSQL and MongoDB sinks can be added to a running cluster, with
  the delivery guarantees that they have when they are there at the first start. This was refused with
  `LDB-6066`. With `auto.create`, or `auto.create.table` for PostgreSQL, the leader creates a missing
  table or collection. The leader and every node check the target first; if one of them cannot use it,
  the change is refused or withdrawn, and the cluster goes on without the sink. Upgrade every node
  before you add such a sink: a node on 0.47.0 does not check the target, and it does not accept an
  exactly-once MongoDB sink. See
  [adding a sink](https://laminardb.io/docs/#adding-sinks).
- Cluster: a Kafka sink with `FORMAT AVRO` and `schema.registry.auto.register` can be added to a running
  cluster. The leader registers its schema.
- Cluster: `GET /api/v1/cluster/topology/operations/{operation_id}` names the node that withdrew a
  topology change, and its error, in `withdrawal`.

### Changed

- Process functions: a checkpoint saves the rows that wait for due timers of their keys, in place of
  running those timers first. A long timer catch-up on a key with new rows no longer skips
  checkpoints (`timer_catch_up`), or makes a cluster recover. 0.47.0 reads the state that this release
  writes, with three exceptions: that of a function with timers by the wall clock or a `state_ttl`, that
  of a key while such rows wait, and in a cluster that of a key that moved to a node with a lower
  watermark, until the node has caught up. To go back to it, let a checkpoint complete after the
  catch-up before you stop the pipeline. On one node there is no way back to 0.47.0 over a checkpoint
  directory in which a topology change has added or dropped a function.
- Process functions: a manifest with named outputs, dead letters, added state columns, timers by the
  wall clock or a `state_ttl` has version 3, which 0.47.0 does not read. Every other manifest keeps
  version 2 and its digest, and the worker protocol is the same. On one node a later version can add,
  change or remove an output that nothing reads. In a cluster, start the pipeline with a new checkpoint
  location for that.
- Process functions, in Rust: `ProcessFunctionDescriptor` has `named_outputs`, `late_row_policy`,
  `added_state_columns`, `processing_time_timer_names` and `state_ttl`, `ProcessChanges` has
  `named_outputs`, `KeyedRows` and `DueTimers` have `processing_time_us`, `DueTimers` has
  `watermark_us`, and `ProcessFunctionInfo` has `side_output_names` and `is_running`. A function can be
  registered before its source is created. `LocalPythonWorker::wait_for_exit` returns a future that does
  not borrow the worker. `LaminarDB::process_function_bootstrap_sql` is gone:
  `execute_cluster_bootstrap_batch` adds these statements itself.
- Cluster: a node starts beside others that do not have all of its `[[process_function]]` sections, and
  a function that only some nodes have does not run. Two nodes still refuse each other when they have
  different handlers or manifests for one function.
- Process functions: in every mode, state or rows that the engine cannot prepare for a call to a worker
  stop the pipeline, as they do with a native handler.
- SQL: on one node, `CREATE` refuses a window with `EMIT ON WINDOW CLOSE` or `EMIT FINAL` over a column
  that is not the event time of its input, as a cluster already did. Such a window could close before
  its rows arrived and drop them, and only `window_late_dropped_total` showed it. Before you upgrade,
  window on the column that the watermark is declared on, or declare the watermark on the column of
  the window. A pipeline that has a checkpoint still starts with such a window and warns. See
  [the time column of a window](docs/SQL_REFERENCE.md#the-time-column-of-a-window).
- A window that drops late rows reports it with a warning in the log, in every mode.
- Process functions: a native function runs a timer catch-up without a pause of up to 100 ms between
  its steps, in every mode.

### Removed

- Rust: `pipeline::CheckpointDrain` and `SkipReason::TimerCatchUp`.
  `PipelineCallback::drain_checkpoint_edges_until` returns `()`.

### Fixed

- Cluster: a Kafka sink with `FORMAT AVRO` added to a running cluster no longer stops the cluster for
  good. It was committed without its registered schema, so it could never start. A cluster that an
  earlier release left in this state starts on this one.
- Cluster: a Kafka sink that cannot start, because a topic is missing, has fewer partitions than
  `partition.count`, or is a `commit.topic` that is not compacted, is refused before it is added to a
  running cluster. It was added, and the cluster stood still until the topic was corrected. The
  broker no longer creates a missing topic for such a sink. A NATS, RabbitMQ or IBM MQ sink that
  cannot write the columns of its input is refused too.
- Cluster: dropping an exactly-once sink and creating it under the same name in one topology change is
  refused. The change was committed and then could not start. Create the sink under a new name in
  that request, which leaves no gap in its output, or in a later request.
- Cluster: a topology change that was committed but could not start for three minutes, because of a sink
  for example, comes back in one recovery once the cause is removed. Recovery could fail again and
  again because a checkpoint of the recovering cluster started before the recovery had finished.
- Cluster: a topology change that one node cannot make ends after about 30 seconds and restarts
  nothing. The node cannot use the target of a new sink, for example, or lacks an environment
  variable. Such a change held back every checkpoint for three minutes, and then every node recovered.
- Cluster: a node that stops before a topology change commits is replaced as at any other time, which
  aborts the change. The cluster waited for three minutes first. If the change still commits before the
  replacement, the cluster waits for that node.
- A window, a join or an event-time timer that only an idle source held back goes on as soon as
  `source_idle_timeout` has passed. Without another row it could wait for ever, for example a window
  over a `UNION ALL` of two sources.
- Process functions: a worker can return as many small output rows as `max_output_rows` and
  `max_output_bytes` allow. The limit of one message left out what names the activation of each row.
- Kafka sink: a restart after a crash no longer waits for `transaction.timeout.ms`, 60 seconds by
  default, when exactly-once sinks share a `commit.topic` on Redpanda. Each sink could wait there for
  a transaction that only another waiting sink would end.
- MongoDB CDC: a `document` or `changelog` source no longer stops when a change gives the number in
  an `_id` or shard key field another type, such as `3` to `NumberLong(3)`, if the key column can
  store both.
- MongoDB CDC: a `DECIMAL` column takes a `NumberDecimal` zero with any exponent. `0E-50` stopped the
  source.
- MongoDB sink: `write.mode=cdc_replay` no longer stops when a change gives a key number another
  type, such as `3` to `NumberLong(3)`.
- MongoDB sink: a write no longer fails when a new primary is elected while the sink checks the
  target collection.
- MongoDB lookup tables: a number key that a document stores as `NumberDecimal`, or in an array, no
  longer fails the fetch, which was then retried without end. The decimal is found; the array is no
  match. A `-0.0` key finds a stored `0`.
- MongoDB lookup tables: a `NumberDecimal` value is read into a `DOUBLE` column, and into an `INT` or
  `BIGINT` column if it is a whole number that fits. It was read as NULL, which failed the fetch in a
  `NOT NULL` column.
- MongoDB lookup tables: a declared, nullable column can read a field that the collection's
  `$jsonSchema` validator gives the type `decimal`. Such a table was refused.

## [0.47.0]

Upgrading a cluster: 0.47.0 speaks the same cluster protocol as 0.46.0 and 0.46.1, so nodes can be
replaced one at a time. A pipeline with a process function needs changes first: its handler, manifest
and configuration, and a new checkpoint location. They are under *Changed*.

### Added

- MongoDB CDC: `change.time.idle.advance` and `event.time.idle.column` run exactly-once in embedded
  and single-node server mode, and `change.time.idle.advance` with `output.mode=document` in a
  cluster too. An exactly-once pipeline with either option was refused with `LDB-5037`. A node of an
  earlier release still refuses it, so upgrade every node first.
- MongoDB CDC: a cluster runs `snapshot.mode=initial` and the `changelog` and `insert` output modes,
  at-least-once and exactly-once, on one node at a time. When the node copying a collection fails,
  another continues after the last checkpointed document at the same snapshot time, so the copy and
  its failovers must fit in the server's `minSnapshotHistoryWindowInSeconds`. A source with the copy
  has to be there when the cluster first starts: adding one to a running cluster is refused. In a
  cluster `change.time.idle.advance` still needs `output.mode=document` with `snapshot.mode=never`,
  and `event.time.idle.column` is refused. A node of an earlier release refuses these sources, so
  upgrade every node first.
- MongoDB CDC: the source logs when its initial copy starts and finishes, with how old the snapshot
  is.
- MongoDB CDC: `output.mode=history`, `insert` and `document` with `snapshot.mode=never` run
  exactly-once on a sharded cluster whose mongos run MongoDB 8.0 or later: embedded, single-node and
  in a cluster. The stream opens only on such a mongos, and `loadBalanced=true` is refused. On 6.0
  and 7.0 exactly-once is still refused, and an at-least-once source logs that a resume can skip the
  unread changes of a removed shard. A node of an earlier release refuses exactly-once from a
  sharded cluster, so upgrade every node first.
- MongoDB CDC: `snapshot.mode=initial`, and with it `output.mode=changelog`, runs on a sharded
  cluster, at-least-once and, from MongoDB 8.0, exactly-once: embedded, single-node and in a
  cluster. The change stream there can deliver a transaction that the copy already holds; the source
  finds those after the copy and skips them, also after a restart. Every `_id` must be unique in the
  whole collection, exactly-once `history` needs pre-images, and the source reads
  `config.collections`. Turn balancing off for the collection while it is copied. A node of an
  earlier release refuses the copy and the new checkpoints, so upgrade every node first.
- Process functions: at-least-once delivery in embedded and single-node server mode over any
  append-only connector source that can be replayed, such as Kafka or `FILES`. No shipped source
  met the earlier requirement, a source with one channel and fixed replay batches. Which rows are
  late is decided again on a replay, so a row that was on time before a crash can be dropped as late
  after it; give the watermark a delay that covers the disorder of the source.
- Process functions: a cluster runs them at-least-once over any source that single-node mode accepts
  and a cluster can place, such as Kafka. Each node runs the function for the keys it owns, and
  `[[process_function]]` starts a Python worker on every node. The nodes need the same handler and
  manifest, and a node with another one does not start beside the others.
- Process functions: a handler can report a record that it cannot process, with a `RecordError`. The
  manifest's `record_error_policy` stops the pipeline (`fail`) or drops the record and counts it in
  `process_skipped_records_total` (`skip`).
- Process functions: state has columns. `state_schema` in the manifest names up to 256 nullable
  columns of any type that the input and output may have, in place of one `Int64` value.
- Process functions: a lost Python worker is replaced while the pipeline runs. The server restarts a
  worker that exits or leaves a call unanswered, and sends the calls that it did not answer to the
  next one. Losing a worker stopped the server.
- Process functions: `endpoint = "unix:/path/to/socket"` in `[[process_function]]`, in place of
  `handler_file`, uses a worker that you run beside the server, such as a sidecar container. The
  worker takes `--bind unix:/path/to/socket`, and `--check` tells whether it takes calls. A cluster
  node that cannot reach its worker for 3 minutes exits, and the other nodes take over its keys.
- Process functions: the image `laminardb/laminardb-process-worker`, a base for images with a Python
  handler, and `processFunctions` in the Helm chart, which runs such an image as a sidecar on
  Kubernetes 1.29 or newer.
- Process functions: the Python package `laminardb-process` is on PyPI, for Python 3.11 and later. A
  handler can be a `ProcessFunction` class that declares its schemas, key, timers and limits.
  `laminardb-process build handler.py` writes its manifest, so no Rust is needed, and
  `laminardb_process.testing.ProcessHarness` runs it in a unit test. See
  [the guide](python/laminardb_process/README.md).
- Process functions: metrics for worker calls (`process_worker_call_seconds`,
  `process_worker_calls_in_flight`, `process_worker_resent_calls_total`), worker restarts
  (`process_worker_restarts_total`), and the keys and timers held (`process_keys`, `process_timers`).
- Process functions: `process_late_rows_total` counts, per function, the rows dropped because they
  were older than its watermark. Rows that are late at their source are dropped before the function
  and counted in `events_dropped_total`.

### Changed

- Files source: files in a local directory that are ready at the same time are read in path order, as
  objects in object storage already were. The order was random, so after a restart a newer file could
  make the rows of an older one late.
- Process functions: a handler gets the rows or timers of many keys in one call, as Arrow columns
  with the state of each key, and returns columns. In Rust `NativeProcessFunction::invoke` takes a
  `ProcessCall` and returns `ProcessChanges`; in Python the handler takes `KeyedRows` or `DueTimers`
  and returns `Changes`. Handlers have to be rewritten: see
  [writing a handler](python/laminardb_process/README.md#writing-a-handler). A call used to hold
  each key once, and one Arrow message per row. The Python quickstart now takes 0.3 ms for 64 rows
  of different keys, where it took 17 ms.
- Process functions: the manifest is now version 2, and a version 1 manifest is refused with a
  message that names both versions. To upgrade a manifest, set `version` and `protocol_version` to
  2, put `"record_error_policy":"fail"` in the place of `late_event_policy` and `state_schema`, with
  the columns of the state, in the place of `value_state_name`, and remove `determinism`,
  `python_environment`, `input_changelog`, `output_changelog` and `state_codec_version`. For a
  Python function, put `"handler_function":"handle"`, with the function's own name, directly after
  `implementation_digest`. In Rust, `ProcessFunctionDescriptor` no longer has `version`.
- Process functions: `handler_function` in the manifest replaces `function` in `[[process_function]]`,
  and a configuration that still has `function` is refused. Cluster nodes that name different
  functions therefore do not run together. In Rust, `LocalPythonWorkerConfig` no longer has
  `function`, and `ProcessRuntime::RemotePython` holds the name, so `ProcessRuntime` is not `Copy`.
- Process functions: a worker that you start yourself is now `laminardb-process run`, in place of
  `laminardb-process-worker`, and needs `--handler-file handler.py` instead of
  `--handler module:callable`. It always checks the digest of the file, and loads it as a top-level
  module, so a handler inside a package needs absolute imports.
- Process functions: a checkpoint no longer binds the handler. After a stop (in a cluster, of every
  node) a new handler version continues the state of the previous one, with other limits or timer
  names if needed. The function id, `pipeline_state_id`, key, event-time columns and the input,
  output and state schemas must stay the same. The database refuses to start when a stored timer has
  a name that the new version does not declare, or when the stored state is above the new limits.
- Process functions: keyed state is checkpointed in a binary format. This release refuses to start
  from a checkpoint that an earlier one took of a pipeline with a process function, so start such a
  pipeline with a new checkpoint location.
- Process functions: an error in a native handler, or state above its limits, stops the pipeline
  wherever it happens in an engine step. After the first handler call of a step it asked for a
  recovery, which met the same error again. A worker's result that is too large or cannot be decoded
  stops the pipeline too. A call to a worker that fails still asks for a recovery.
- Process functions: `max_output_rows` and `max_output_bytes` bound one handler call instead of one
  engine step, and `max_output_bytes` counts only the rows of a slice, not the buffer it shares.
- Process functions: a timer that a row sets behind the watermark fires at the watermark, after the
  rows of the same step. A timer that a timer callback sets must be later than that callback's own
  time, and it no longer has to be later than the watermark. Both were errors that stopped the
  pipeline.
- Process functions: timers that are due fire before the next step takes rows. With more than
  `max_timer_callbacks_per_step` timers due, new rows could be applied first. A checkpoint keeps the
  timers that are due in the state and waits only for those of keys with rows already taken, so a
  long catch-up seldom holds it up.
- Process functions: a Python worker exits when its server does. After `kill -9` of the server it kept
  running. The server starts it with a new option, so install the worker package of the same release.
- Process functions: the timers of one key fire in event-time order. Those of different keys that
  are due together may not.
- Process functions: a single-node server restarts a pipeline with a process function after a
  failure, as `[supervision]` says. It stayed stopped.
- Process functions: `RemoteProcessClient::connect` replaces `connect_loopback`. It takes the endpoint
  as text, a Unix socket or a loopback port, waits for the worker, and refuses one that runs another
  manifest. The client is no longer `Clone`, so share it in an `Arc`.
- MongoDB CDC: `reshardCollection`, `unshardCollection` and `moveCollection` stop the source, in
  every output mode and whatever `pipeline` filters. They give the collection a new UUID, which the
  source noticed only when it next opened the stream, and then it could not start again.
- Connectors: `SourceConnector::resolve_initial_position` and `validate_initial_position` take the
  `DeliveryGuarantee`, so a cluster refuses an added source that cannot keep it before the topology
  change commits.

### Removed

- Process functions: `ProcessDeterminism`, `PythonEnvironmentBinding`, the `runtime_root` setting of
  `[[process_function]]` and of `LocalPythonWorkerConfig`, and the `package_process_python` example.
  At-least-once no longer asks a handler to be deterministic, and the engine still checks the
  SHA-256 of the handler file before it starts a worker.
- Process functions: `ProcessActivation`, `ProcessActivationResult`, `ProcessCallback`, `ValueState`,
  `ValueMutation` and `RemoteInvocationScope` in Rust, and `Activation`, `ActivationResult`,
  `ValueState`, `Mutation`, `TimerSet` and `TimerCancel` in Python. The types of the columnar call
  replace them.
- Connectors: `SourceReplayOrder::SingleChannelFixedBatches` and
  `SourceContract::supports_fixed_batch_replay`.

### Fixed

- Helm chart: `format` of an entry in `sinks` reaches the server. The chart ignored it.
- Process functions: a burst of input no longer stops the pipeline. More rows or bytes than
  `max_input_rows` or `max_input_bytes` in one engine cycle was an error; the function now applies
  them in several steps and takes no new input until it has finished.
- Process functions: the output of all calls that have finished is published as one batch, up to the
  output limits of one call. Each input row's output was a batch of its own, and a Kafka sink waits
  for its broker once per batch, so it wrote about 150 rows per second.
- Process functions: a worker no longer refuses the server's next call because the last one has not
  quite ended, or because it still runs a call from before a recovery. The refusal
  (`Concurrent RPC limit exceeded!`) stopped the pipeline for another recovery, mostly on a busy
  machine. The call now waits, within its timeout.
- Process functions: a row older than the watermark is dropped and counted instead of stopping the
  pipeline.
- Process functions: a worker no longer refuses a call within `max_input_bytes` or `max_output_bytes`
  because it counted the encoding of each row, or a buffer shared by several columns, more than once.
- Cluster: a node that was connecting to the other nodes for a new vnode assignment when a recovery
  started held that recovery up until `[checkpoint] timeout` ran out (120 s by default), because the
  other nodes refuse those connections during recovery. It now stops for the recovery after at most
  one more connection attempt.
- Cluster: a recovery no longer has to start again when the leader deletes the files of old
  checkpoints while it is starting or releasing the recovered pipeline. The leader took its own
  cleanup for a change of authority, logged `could not publish recovery Release`, and kept intake
  closed for one more recovery round.
- Embedded and single-node: a window could stay open after its source went quiet, and taking more
  checkpoints did not close it. When a processing cycle ran over its budget (8 ms by default), it
  forgot the operators that had no new rows but still had event time to pass on. They now get their
  turn in the following cycles, and before a checkpoint.
- Windows: a pipeline that keeps its checkpoints on local disk no longer stops because another
  program, such as a virus scanner or a backup, has a checkpoint file open for a moment while the
  pipeline replaces it. The replacement is now tried again for up to a second. If the file stays
  open for longer, later checkpoints still fail with `durability of … is unresolved` until the
  process restarts.
- Iceberg storage moves to OpenDAL 0.60, whose S3, GCS and Azure signing uses rsa 0.10.0. That
  release fixes RUSTSEC-2023-0071, a timing side channel in RSA decryption, so its dependency
  exception is removed. The remaining exceptions are renewed to 2027-01-29.

## [0.46.1]

Upgrading a cluster: 0.46.1 speaks the same cluster protocol as 0.46.0, so nodes can be replaced one
at a time.

### Added

- MongoDB CDC: exactly-once delivery in embedded and single-node server mode, in every
  `output.mode`, with or without `snapshot.mode=initial`, into the sinks that publish at
  checkpoints (Delta Lake, Iceberg append, Kafka with `delivery.guarantee = 'exactly_once'`). A
  checkpoint's resume token covers exactly the changes emitted before it, so a restart reads every
  later change once; a checkpoint can fall between the changes of one MongoDB transaction. Replica
  sets only: on a sharded cluster an exactly-once source refuses to start. With
  `change.time.idle.advance` or `event.time.idle.column` the source stays at-least-once and an
  exactly-once pipeline is refused with `LDB-5037`. In a cluster, `history` and `document` with
  `snapshot.mode=never` are exactly-once too: the node that takes the change stream over, after a
  failure or at a handoff, resumes after the committed resume token. A node of an earlier release
  refuses such a pipeline, so upgrade every node first.

### Changed

- MongoDB CDC: with `snapshot.mode=initial`, `output.mode=history` and `document` start the change
  stream just after the copy's snapshot time, as `changelog` and `insert` already did, so a write
  committed at that time arrives once, in the copy, instead of again from the stream. At
  at-least-once too, a `history` pipeline no longer appends such a write twice. Embedded and
  single-node server.

## [0.46.0]

Upgrading a cluster: stop every node, then start them all on 0.46.0. Earlier releases only accept
peers of their own version, so a rolling update stops at the first replaced node. State, source
positions and exactly-once sinks continue from the last committed checkpoint. From 0.46.0 on, an
upgrade to a release with the same cluster protocol can replace one node at a time.

### Added

- Cluster: nodes of different releases form one cluster while they speak the same cluster protocol,
  so an upgrade can replace one node at a time, and topology changes keep working meanwhile; one
  submitted while a node rejoins is refused with `LDB-6061` until the checkpoint that hands the node
  its vnodes commits, and can then be retried. Nodes only accepted peers of their own version. A
  release that changes the protocol says so here and still needs a full stop.
- MongoDB CDC: `output.mode = 'insert'` reads a collection whose documents are only inserted, such
  as trades or events, as an append-only stream of typed columns, so windows, joins and append-only
  sinks can read it. A delete, such as a TTL expiry, is skipped; an update or replace stops the
  source and names the document. It needs no pre- or post-images, declares no `PRIMARY KEY`, and with
  `snapshot.mode=initial` copies the existing documents once. Embedded and single-node server; a
  cluster rejects it.
- MongoDB CDC: `change.time.idle.advance` advances `change.time.column` while the collection is
  quiet, so windows and temporal joins over it no longer wait for the next write or need a heartbeat
  document. The source reads the server's cluster time from the change stream's resume token, which
  moves on about every 10 s on an idle deployment, and reports its second as the earliest change
  time to come. Each change's time is its wall time lifted to its cluster time's second, so no
  change falls below a reported time whatever the members' clocks. MongoDB 6.0 to 8.0. Embedded,
  single-node server, and in a cluster with `output.mode=document` and `snapshot.mode=never`, where
  the node that follows the change stream reports the time.
- MongoDB CDC: `event.time.idle.column` with `event.time.idle.max.lag.ms` advances a timestamp held
  in each inserted document while the collection is quiet, for `output.mode=insert` with
  `snapshot.mode=never`. The lag declares how far a document's time can trail the server's cluster
  time when it is written; the cluster time's second, less the lag, is reported as the floor. A
  document within the lag is never dropped by the floor; once the watermark has passed a
  document's time, the document is dropped as late and counted in `events_dropped_total`. Embedded
  and single-node server; a cluster rejects insert mode.
- `PipelineCallback::extract_watermark_with_floor` receives the event-time floor a connector
  reported with a batch (`SourceBatch::with_event_time_floor`): the event time the source declares
  its later rows will not fall below. The floor moves the watermark as a row at that time would,
  when it names the source's watermark column, so a later row below the watermark is late. Its default calls `extract_watermark` and ignores the floor,
  so existing callbacks keep working.

- Streams that unnest or project through subqueries and CTEs forward their input's event-time
  column when they repeat it unchanged, in every mode. A window, an interval join, a `UNION ALL` or
  an append-only view's interval retention can read such a stream, for example legs exploded from
  an RFQ's list of structs. Event time is not part of pipeline identity, so existing pipelines keep
  their checkpoints.
- Cluster: an aggregate over a subquery that projects, filters or unnests reads the subquery as an
  internal stage (`<name>$stage<n>`), as it already did for an aggregating or joining subquery.
  Embedded and single-node mode keep running such a query as one operator, so their existing
  streams keep their identity. A subquery with a column alias list (`AS t(x)`) or a set operation
  such as `UNION ALL` is not staged, and cluster mode still rejects an aggregate over one.
- Embedded and single-node: a database checkpointing to the local filesystem keeps its definitions
  in the checkpoint directory (`catalog/local-topology-v1/`). Once a checkpoint has committed, every
  restart restores the definitions it was taken with, including objects created over
  `POST /api/v1/sql` or the embedded API after the first start, so a configuration that lists only
  the original definitions still starts. The definitions issued before a start must be those the
  checkpoint was taken with, or the ones last declared (those the database was first started with,
  until a reload or `LaminarDB::declare_topology` declares others), in any order; layout and
  `IF NOT EXISTS` do not matter. One that differs is refused with `LDB-6043` before anything is
  created, and a start missing one fails with `LDB-6041`. Before any checkpoint commits, definitions
  change freely while the pipeline is stopped, as before; a running checkpointed pipeline changes
  them only through a topology migration (below). Older releases ignore the directory; if one changes the
  definitions and commits, delete `catalog/local-topology-v1` before upgrading again and start with
  the definitions that checkpoint was taken with, as any others fail with `LDB-6041`.
- Embedded and single-node: `LaminarDB::migrate_topology` changes the topology of a database that
  checkpoints to the local filesystem and keeps its committed state. It takes `CREATE` and `DROP`
  statements for sources, sinks, streams, materialized views, tables and lookup tables, compiles
  them against the
  definitions of the latest committed checkpoint and records them as the next catalog version. A
  stopped pipeline's next start continues from that checkpoint. A running pipeline migrates at once:
  a script of only such statements sent to `execute` or `POST /api/v1/sql` holds periodic
  checkpoints, takes one, stops, records the migration and starts again from that checkpoint, and
  returns a receipt (`ExecuteResult::TopologyMigration`, or `topology_migration` in the HTTP
  response) with phase `active`. Its sources are not paused: a replayable source resumes from that
  checkpoint, so rows it delivered after it are processed a second time and at-least-once sinks
  may receive them twice, as on any restart, while under best-effort delivery a source that cannot
  replay loses them. Under exactly-once delivery a running pipeline migrates the same way and
  each exactly-once sink publishes every row once: the stop aborts the sinks' open epoch, a kept
  sink continues from the checkpoint, an added one publishes from it, and a removed one has
  published everything up to it. Views and kept state stay exact at the checkpoint. A public start or stop is refused while
  it runs, and the migration finishes even if the caller disconnects. A failure before the
  migration is recorded, including a stop that overruns its deadline once it settles, starts the
  previous pipeline again, unless the database closed or fenced itself (`LDB-6044`); if that start
  fails too, the error says the pipeline is down. A recorded migration whose pipeline does not
  start returns
  `DbError::TopologyMigrationNotStarted` (HTTP 500) with the receipt in phase `committed`, and the
  next start runs it. A script that changes nothing returns its last statement's result without
  stopping the pipeline. `LaminarDB::execute_statement_by_statement` runs a script without
  migrating, and a database checkpointing to a shared object store keeps refusing topology changes
  with `LDB-6043`. Kept objects keep their state and source positions, an
  added source starts from its configured start position (its rows older than the kept sources'
  committed watermark are late, as for any source; with no kept source there is no committed
  watermark), added streams, views and sinks start empty at the checkpoint, and removed objects'
  state is dropped. An added materialized view that reads a kept changelog aggregate (`EMIT
  CHANGES`) or changelog view starts from its rows at the checkpoint and then applies its changes,
  so it counts every row once; one over a kept append-only stream starts at the checkpoint, like
  one over a source. A kept interval or temporal join keeps the rows and versions it holds, so a row
  read after the checkpoint still matches rows read before it. A kept table loaded whole (a
  reference table or a replicated lookup table) keeps the rows it loaded; an added one loads its
  connector's snapshot when the migrated pipeline starts, and again at each start until that
  pipeline commits a checkpoint, and a dropped one is forgotten, so adding it back loads it again.
  An on-demand lookup table holds no rows at the checkpoint and queries its connector on each cache
  miss, kept or added. Readers added over kept and added tables start at the checkpoint, whether
  the table is loaded whole or read on demand. Once the migrated pipeline commits, retention deletes the checkpoints taken
  before the migration. A restart with either the original or the migrated definitions runs the
  migrated pipeline. Refused before anything is recorded: a stopped exactly-once pipeline (its
  sinks' last epoch stays open until the running pipeline settles it: start it, then migrate),
  process functions,
  custom functions or optimizer rules, adding or dropping only tables nothing loads (without a
  connector, or `static` lookup tables: a checkpointed database never fills them, and they are not
  part of the pipeline), an added interval or
  temporal join (its state cannot start empty at the checkpoint), a new reader of a keyed source a
  temporal join reads as its right side, an object dropped and created again in one migration, an
  added stateful stream over updates to
  rows from before the checkpoint (a keyed or changelog source, or an `EMIT CHANGES` stream), an
  added view over such updates that keep no rows to start it from (a changelog source, or a stream
  that only reshapes an aggregate's changes: read the aggregate instead), an added view over a kept
  append-only view, a seeded view under the `fail` backpressure policy with a byte limit or a
  one-batch limit (its rows, queued before it first runs, would stop every start; until the
  migrated pipeline commits a checkpoint, a start under those settings is refused the same way,
  naming the view, instead of failing its first cycle), and a topology left with nothing to run. `LaminarDB::abandon_topology_migration` restores the previous definitions until the migrated
  pipeline commits a checkpoint; files an abandoned exactly-once sink staged stay uncommitted in
  its table.
- Single-node: reloading the configuration of a server that checkpoints to the local filesystem
  and has committed a checkpoint, from the file watcher or `POST /api/v1/reload`, is one topology
  migration to the whole new configuration, `sql` included (`LaminarDB::declare_topology`).
  Objects the file no longer defines are dropped and new ones created; the response is 200 with a
  `topology_migration` receipt, and a running pipeline checkpoints, stops and starts again as in
  any live migration, so saving the file can deliver rows to sinks a second time. The reload
  applies completely or not at all: a refusal returns 409, changes nothing and leaves the
  configuration uncommitted; a recorded migration whose pipeline does not start returns 500 with
  the receipt and commits the configuration. A reload adds and drops `[[lookup]]` tables loaded from
  a connector; one whose only change is a `static` lookup is refused. A reload cannot change an object (remove it, reload,
  then add it back changed, which starts it empty), and cannot undo what a migration over
  `POST /api/v1/sql` changed since the configuration was last applied: define such objects as they
  run, or drop them over SQL first, and is refused while a migration over SQL has not committed
  its first checkpoint. Migrated definitions keep secrets as environment references (`$${VAR}` in
  the file). The configuration a reload applied keeps restarting the server after later migrations
  over SQL. Before any checkpoint commits, and without local checkpoints,
  a reload applies statements one by one as before and `sql` still needs a restart. With
  `[server] config_topology = "migrate"` (default `"refuse"`) a start whose configuration differs
  from the committed checkpoint's topology migrates to it instead of failing; cluster mode and
  `[[process_function]]` sections refuse the setting. A storage failure that fences the server
  during a reload returns 500 and commits nothing; the next start settles the topology. Migration receipts name each object's `kind`. A `[[lookup]]` without a
  `[[lookup.schema]]` column now fails validation when the file loads.
- MongoDB CDC: `output.mode = 'changelog'` emits each document version with a trailing
  `__weight`: an insert adds the new document, a delete retracts the old one, and an update or
  replace retracts the old version, then adds the new one, both read from MongoDB's pre- and
  post-images. Filters, `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregates and materialized views over a
  collection therefore stay equal to its current contents. It needs `snapshot.mode=initial`; the
  change stream starts just after the copy's snapshot time, so no write is counted twice. Embedded
  and single-node server.

### Changed

- `CREATE SINK` refuses `sink.write.timeout.ms = '0'` when the sink is created, in every mode,
  instead of at the next start.
- A checkpointed embedded or single-node database refuses to change its sources, streams, views,
  sinks, tables or process functions once a checkpoint has committed, with `LDB-6043` and the
  recovery steps, outside a topology migration; a refused statement leaves no schema record behind,
  and `IF NOT EXISTS` or `IF EXISTS` statements that change nothing still run. A stopped pipeline
  used to accept the
  change, and the next start then refused the checkpoint (`LDB-6041`). A start that finds a
  checkpoint taken for other definitions, pipeline settings or state format now says so: use the
  ones the checkpoint was taken with, or start over from an empty checkpoint directory.
- Cluster: `/ready` answers 200 while a planned topology migration restarts the pipeline, so adding
  or dropping a relation no longer takes every node out of a load balancer. Committed reads and
  subscriptions are served throughout. It still answers 503 after a fault, during a recovery round
  and after the process lease is lost, including during a migration.

### Fixed

- Every mode: a source with a watermark no longer faults when it emits a batch without rows to
  advance its position. Before, the pipeline restarted with "Cannot extract timestamp from empty
  batch".
- Cluster: topology changes no longer run out. Every change stayed in the control record, which is
  limited to 256 KiB, so a three-node cluster could take about 45 to 50 changes, not the 64 the
  journal allows. At the limit every node stopped and restarted without end, and from about 44
  changes on a node failure could not be recovered from. Finished changes now leave the record in
  the background, or as soon as a new change needs their room, a cluster already stopped at the limit
  starts again on this release, and a change the record still has no room for is refused. Older
  releases cannot read a record that forgot a change: after 18 changes, or fewer on large clusters,
  do not roll back to one.
- Cluster: an idle leader reads the object store less. It checked the evidence of every recorded
  topology change again after each lease renewal, which after 15 changes was about 200 requests a
  second. It now checks a change once, and again only when the change has moved on.
- Cluster: the checkpoints that topology changes started from are deleted once nothing needs them.
  Each change kept its checkpoint, and every checkpoint before it that the cleanup had not reached
  yet, for good. The first cleanup on this release also deletes those left by earlier releases.
- State that fits `pipeline_max_managed_state_bytes` while a pipeline runs also fits when it
  restarts, recovers or changes owner, in every mode. Restoring charged an estimate of the decoded
  state, several times its real size, and the checkpoint bytes as well, so a pipeline well inside
  its limit could stop with `LDB-4008` on its next start. Only the restored state is charged now.
  The memory used to decode a checkpoint comes on top of the limit.
- Every mode: an interval join whose restored state is above `pipeline_max_managed_state_bytes` now
  stops the pipeline with `LDB-4008`, as aggregates and the temporal join do. It reported a checkpoint
  error, so cluster recovery retried the restore instead of stopping.
- Cluster: after a topology change, a recovery could need several rounds of about seven seconds
  each. A node that was slower than the leader to consume a committed recovery Release found the
  leader's announcement already cleared, rejected the Release and asked for another round.
- Cluster: a node stopped while a topology change was in flight waited out the whole
  `drain_timeout` and exited fenced, because the leader refuses a drain until the change settles and
  a draining node stops driving it. A node now lets a topology change in flight finish before it
  drains.
- Cluster: stopping every node at once took the whole `drain_timeout` (150 s by default), because
  each node waited for another one to take its vnodes. A node now stops waiting after it has seen no
  other node for 5 s, and exits with `graceful drain incomplete`. A drain that ran out of time, or
  found no other node, used to report the stable node identity lease as lost instead.

- Every mode: committed reads keep answering from the last committed checkpoint while the pipeline
  restarts. Before, they failed with "[LDB-8003] no checkpoint has committed yet" until the restart
  had restored a checkpoint, in a cluster during every topology migration and recovery round.
- Cluster: recovery and topology migrations tolerate a slower checkpoint object store. Each step
  audited the authority log and then appended to it, and lost the append to the leader's 2 s lease
  renewals whenever the audit took longer. With 40 ms per request, adding one relation took over
  five minutes or was aborted, and a recovery round could fail at every phase and start again. A
  step now repeats its append when only lease renewals intervened, and the topology journal is read
  concurrently, so the same addition takes about a minute. The step budgets are unchanged: at
  80 ms per request a graceful drain outlasts its 150 s allowance and falls back to recovery, and
  at 120 ms recovery from a node lost right after a migration commits can still fail to finish.
- Cluster: nodes no longer restart in a loop with "assignment N was not certified within 60s". The
  states nothing could leave were: every node stopping while a vnode handover was unsettled; a
  handover whose leader or predecessor was replaced while the cluster recovered; a starting node
  whose first assignment was superseded before it started; and a node without vnodes that a recovery
  round had stopped and the next assignment gave vnodes to, which repeated "[LDB-6053] recovery
  assignment N cold publication requires the exact faulted graph".
- Cluster: losing a second node before the recovery from the first has finished no longer leaves
  the cluster restarting in a loop. Two states had no way out: the next assignment refused the
  checkpoint that the first node left unfinished ("found checkpoint N artifacts for an unrelated
  assignment"), and a surviving node waited for an assignment that the second node had not adopted
  ("recovery assignment N waits for a local vnode transition").
- Cluster: a node that joins or rejoins, as in a rolling restart, takes its vnodes over without a
  recovery round. Before, every node was not ready while the whole cluster restored, for about 30 s
  per restarted node. The joining node now restarts its own pipeline at the handoff checkpoint, and
  only that node is briefly not ready. The other nodes still pause intake for the handoff, as for
  any vnode move, until the joining node has restarted. If that restart fails, the cluster recovers
  as before.
- Cluster: a new cluster that loses a process before its first checkpoint commits replaces it and
  starts over without state. Before, every node restarted with "assignment N was not certified
  within 60s" until the checkpoint URL was changed, while the leader logged "assignment recovery
  requires a committed cluster checkpoint". Sources start from their configured initial position
  again: at-least-once sinks may receive rows twice, and a source that starts at the latest change,
  such as MongoDB CDC without a snapshot, skips what changed before the new start. After
  such a replacement, releases without this fix cannot read the cluster's control log: do not roll
  back to one.
- Cluster: with an exactly-once sink, a recovery before the first checkpoint committed could repeat
  without end ("genesis recovery cannot install while checkpoint artifacts remain"). The leader
  restarted first and reserved its next checkpoint, which the other nodes took for a leftover of the
  stopped pipeline.
- Cluster: a vnode handover whose outcome was recorded but not yet published, because the leader
  died or the object store failed in between, can no longer stay pending for good. Every retry
  failed with "target version N was settled by assignment drain" when a recovery had not committed
  a checkpoint since, or "live source-drain finalization yielded to coordinated recovery authority"
  during a recovery round.
- Cluster: a node that replaces one that had reported a fault accepts the recovery Release covering
  that fault when the round stopped it. It reported a fault of its own, which cost every node a
  second recovery round.
- Cluster: a drain interrupted by the loss of a node, or by stopping every node, could not be rolled
  back while the last checkpoint was still open or had files to delete. The cluster then never
  recovered, or never started again. The leader now aborts that checkpoint and rolls the drain back.
- Cluster: losing a node just as another one started to drain could leave a cluster that never
  recovered. Rolling the drain back and then replacing the lost node moved the vnode assignment
  twice, and the recovery round already announced could only be replaced after one move.
- Embedded and single-node server: a `start()` right after `stop_pipeline()` could fail with
  `LDB-0014` (checkpoint namespace owned by another live process) while a checkpoint cleanup write
  was still finishing. A stop or shutdown now releases the checkpoint namespace only after its
  last write.
- Every mode: `CREATE` refuses a stream or view named after a materialized view's result operator
  (`"x::view"` beside view `x`), in either order. The two shared one checkpoint operator, so every
  checkpoint of such a pipeline failed.
- Every mode: a stream or view that read a source, stream or view by a name qualified with the
  default schema (`public.events`, `"public".events` or `datafusion.public.events`) was accepted but
  never produced rows, because the engine looked for an input named after the whole qualified name.
  It now reads the object the unqualified name names, as the query planner already did. Cluster
  mode now admits or refuses such a statement exactly as it does the unqualified one: some it
  refused are admitted, such as a `UNION ALL` of qualified sources that forwards their event time,
  and checks it ran against no input now see the input. A quoted name containing a dot
  (`"public.events"`) still names the object of that name, a name in another schema keeps its
  meaning, and joins still require unqualified names. A `CORR`/`COVAR` frame or `ai_*` query whose
  columns name their source (`events.k`, `public.events.k`) now binds them. The input's name is part
  of the pipeline identity, so a checkpoint taken by a pipeline that holds such a statement no
  longer matches the whole pipeline and the start fails with `LDB-6041`; the statement never read
  its input, so start over from an empty checkpoint location.
- Cluster: a stream that unnests a list column, or projects and filters through a subquery or CTE,
  failed at `CREATE` or topology admission with "[LDB-6066] unsupported topology change: operator
  '<name>' has no admitted cluster execution contract: Rejected { reason: "SQL execution shape has
  not been classified" }". The planner now certifies a query whose plan only projects, filters and
  unnests one named input, at any nesting, and the cluster runs it like a projection. A query that
  joins, aggregates, sorts, limits, uses a window function or reads an expression subquery stays
  rejected, and the message now names the shapes a cluster admits.
- An aggregate or window with `UNNEST` in its own `SELECT` now fails at `CREATE` with "an
  aggregate cannot UNNEST in its own SELECT; UNNEST in a named stream that the aggregate reads, or
  that reads the aggregate" instead of an internal `__unnest_placeholder` planning error or a
  generic post-aggregate projection error, in every mode.
- Cluster: `retain_history` on a stream that is split into stages now checks the owner's own
  query over its stages, as `CREATE` does. Topology admission had checked the unsplit query and
  refused durable history on every split aggregate, including existing ones.
- Append-only views: a committed read with an event-time filter no longer skips a segment that
  holds no event-time bounds. Such a segment holds only `NULL` event times, or was sealed before
  the view's query forwarded an event-time column.
- Embedded and single-node: an aggregate stream or materialized view over a projecting, filtering,
  unnesting or `UNION ALL` subquery, or one that filters with `IN (SELECT ...)`, lost its state at
  every restart, so its counts started again from zero after a checkpoint and restart. Its state is
  now checkpointed and restored like any other aggregate's. A checkpoint taken by an earlier release holds none of that state: the
  aggregate starts empty from it, as before, and keeps its state from the next checkpoint on. An
  earlier release cannot restore a checkpoint that holds it. Cluster mode is unchanged.
- Embedded and single-node: an aggregate or window over a CTE (`WITH t AS (...) SELECT ...,
  COUNT(*) FROM t GROUP BY ...`) failed at `CREATE` with "table 't' not found". It now reads its
  rows through the CTE, as the same query written with a subquery does, and keeps its state across
  restarts. Cluster mode still rejects it.
- Every mode: `CREATE` refuses, with `LDB-1001`, SQL that one cycle's plan computed over that
  cycle's rows alone, which ran without error and gave wrong results. Such SQL includes:
  - a join between streams inside a subquery, CTE or set operation branch, where the planner does
    not split it into a stage;
  - a subquery expression (`IN`, `EXISTS` or a scalar subquery) that reads a stream;
  - `INTERSECT`, `EXCEPT` or `UNION` (without `ALL`) between two streams;
  - a `DISTINCT`, row limit or window function below an aggregate or window in the same statement,
    `FROM (SELECT DISTINCT ...)` included, which ran as a stage that deduplicated each cycle's rows
    alone.

  For example, an aggregate over `SELECT k FROM a UNION ALL SELECT a.k FROM a JOIN b ON ...`
  undercounted. Joins at a statement's top level, joins the planner splits into stages, `UNION ALL`,
  and joins and subqueries over reference tables are unchanged. Write such a join as a named stream
  with a time bound or a lookup table, and read that stream; to deduplicate below an aggregate,
  group in a `FROM` subquery that calls an aggregate function. An application or server that creates such a statement at startup now fails there.
  Its checkpoint holds the old definition, so rewriting the statement needs an empty checkpoint
  directory.
- SQL comments no longer stop a checkpointed embedded or single-node database with "durable schema
  DDL cannot contain comments", for example in a server config's `sql`. They are removed before a
  definition is stored, so adding, editing or deleting one does not change the pipeline a
  checkpoint was taken for. Cluster catalog DDL still rejects comments.

## [0.45.6]

### Fixed

- Kafka: a source with a SASL password or an SSL key password could not be added to a cluster:
  `CREATE SOURCE` failed after 5 s with "describe Kafka topic '<topic>' configuration: Admin
  operation error: OperationTimedOut". The admin client that reads the topic's `cleanup.policy` was
  given rdkafka's masked placeholder instead of the secret. In every mode the same check at source
  start waited 5 s, logged a warning and skipped the refusal of compacted topics.
- Cluster: `GET /api/v1/cluster/leader` answered by the leader itself now names it. It returned
  `"leader": null` with `"is_leader": true`, so a console behind a load balancer showed the leader
  alternating between its name and "Unknown". `GET /api/v1/cluster/nodes` now lists the answering
  node with its peers, ordered by node id, so every node returns the same members.

## [0.45.5]

### Fixed

- Cluster: a recovery that cannot take over a process still renewing its lease no longer leaves the
  leader's shuffle closed. Such a process can be a new cluster's peer still replaying the catalog
  after the leader's 10 s wait, or one that gossip reports gone while it keeps running. The shuffle
  could reopen only at a newer assignment, which a cluster whose processes are all alive never
  publishes; at startup every node then exited with "assignment shuffle mesh did not become ready
  before the activation deadline". The leader now reopens the shuffle at the current assignment once
  the takeover fails, after the 10 s lease TTL. While data is flowing, the failed takeover still
  costs a recovery round.
- serde_json moves to 1.0.157 for RUSTSEC-2026-0649 (a `RawValue` deserialized from a `Map` that
  held untrusted data could contain more than one JSON value) and RUSTSEC-2026-0650 (untrusted
  input could bypass the nesting limit and overflow the stack).

## [0.45.4]

### Fixed

- Adding a MongoDB source whose server cannot be reached now fails with the reason. In a cluster it
  failed after 30 s with "topology authority is contended". Source schema resolution limits URI
  parsing (including the `mongodb+srv` lookup) and server selection to 10 s each, as sink and lookup
  resolution already did, and keeps a shorter `serverSelectionTimeoutMS`. The error also says that
  connections use TLS unless `connection.uri` sets `tls=false` or `ssl=false`.
- Cluster: after every node restarts, nodes no longer report ready and then return 503 for a second
  recovery round when the other nodes rejoin within 10 s. The leader's first assignment waits up to
  10 s for nodes of the previous assignment that are still joining; a node that joins later can still
  cost another round.
- Cluster: a new cluster's first leader waits up to 10 s for peers that are still replaying the
  catalog instead of trying to replace them. Their processes were alive, so the attempt failed after
  the 10 s process lease TTL and delayed startup by that long. Rarely it also left a node's shuffle
  closed, and every node then exited with "assignment shuffle mesh did not become ready before the
  activation deadline".
- Cluster: a full restart no longer occasionally stops the leader with "pipeline start is fenced by
  coordinated recovery" (since 0.45.2). A snapshot watcher that read the assignment version
  just before the leader adopted its recovery assignment treated the leader's not-yet-started
  pipeline as lost state and fenced it; the cluster stayed down until that node was restarted.
- Cluster: when a node freezes during a checkpoint, recovery no longer waits for that checkpoint to
  time out (about 2 minutes with the default `checkpoint.timeout`) before it stops the nodes that
  hold shuffle for it. A node that freezes after acknowledging its capture can still hold the
  recovery until that timeout.
- Cluster: a topology change submitted to a follower reports the leader's planning or status-read
  timeout as such, instead of "topology authority is contended".
- Cluster: adding a MongoDB CDC source reports an unreachable server within the planning deadline
  when the start position is resolved, as schema resolution already did. A cluster refuses
  `snapshot.mode=initial` with a message that names `snapshot.mode=never`.
- Cluster: a topology change committed before an upgrade can still be installed after it. Its
  certificate bound each connector's build version, so after an upgrade every recovery round failed
  with LDB-6061 "restore graph differs from its certified descriptor" until the nodes exited, and a
  cluster held by a change that could not start was not revived by deploying a fixed release. The
  certificate now binds each connector's type, contract and cancellation policy, but not the build,
  which an ordinary checkpoint restore never checks either. Changes certified by 0.45.0 through
  0.45.3 are still accepted; nodes on those releases refuse a change certified by this one.

## [0.45.3]

0.45.2 was published only as a Docker image, so this release also carries its changes.

### Fixed

- Cluster: a node that froze during a checkpoint and then restarted gets vnodes again. If a recovery
  had already replaced it when the checkpoint timed out, the node stayed idle until another node
  became leader.
- Cluster: a former leader no longer holds up a recovery because it remembers an earlier failure of a
  node that has restarted since.
- Cluster: a node that starts while its assignment certificate is withdrawn waits for the
  certificate instead of exiting with "not certified for source intake" (#757). A node that owns no
  vnodes finishes startup without one after `checkpoint_timeout` and installs it later.
- Cluster: a rebalance waits until a node that owned no vnodes in a recovery has restarted from it.
  Starting first left that node stopped and cost another recovery round. While a cluster runs mixed
  versions, such a node on an earlier release holds rebalances back until it restarts.
- Cluster: `GET /api/v1/cluster/local-evidence` answers on a node that owns no vnodes instead of
  returning 500.
- Cluster: a source added to a running cluster gets its schema from its connector, as it does at the
  first start. Without columns it failed with "lacks an explicit durable schema". An Avro source
  with columns, or a Kafka source with `metadata.columns`, was accepted, then no node could start it
  and the cluster stayed down. While a cluster runs mixed versions, a node on an earlier release can
  refuse such a change.
- Cluster: a cluster that is already down because of such a source starts after the upgrade and keeps
  its state. The Avro source takes its schema from the registry once. The source with
  `metadata.columns` runs without those columns until you recreate it.
- Cluster: a Kafka source that cannot start is refused before the cluster pauses. One without
  `startup.mode = 'earliest'` or `'latest'` held intake in `cut_prepared` for three minutes, and one
  on a compacted topic was committed and kept the cluster down. A new Kafka source is also refused
  while the broker does not answer the topic configuration lookup; missing `DescribeConfigs`
  permission is still only a warning.
- Cluster: stopping the leader no longer hangs for the whole `drain_timeout` and ends with "stable
  node identity lease lost". A draining leader hands its vnodes over as any other node does, and
  gives up leadership when a recovery starts.
- Cluster: recovery after a migration no longer stalls for a whole round (about 97 s) when a node's
  first attempt to certify its pipeline is refused. The node rebuilt the pipeline, and the round then
  refused the new one until it timed out.
- Cluster: a cluster whose committed migration cannot start its target recovers once the cause is
  corrected, also after nodes were replaced. It stayed down with "certifies another incarnation of
  process". Its checkpointed state and source positions are kept.

## [0.45.1]

0.45.0 was tagged but its release did not complete, so this is the first release since 0.40.2
and carries everything below.

### Added

- The Iceberg append read (`read.mode = 'append'`) is certified for exactly-once delivery: unsplit
  or with `read.splits` in embedded and single-node mode with any exactly-once sink, and with
  `read.splits` in a cluster with the cluster exactly-once sinks (Delta Lake append on direct
  S3/S3A, the REST-catalog Iceberg append sink, and Kafka with `partition.count`). It now reads each
  snapshot's data files in path order, one file whole before the next (a file larger than the
  table's `read.split.target-size` in byte ranges of whole row groups, several at once), and its
  checkpoint names the next file to read, so a checkpoint barrier waits for one data file instead
  of a whole snapshot, or a whole bootstrap of the table, at every delivery level. A resume whose
  next data file is no longer planned for its snapshot stops the source. Checkpoints taken at a
  snapshot boundary still resume; a checkpoint taken inside a snapshot cannot be read by an earlier
  release.
- The files source is certified for exactly-once delivery: from a local or object-store directory,
  with or without `splits`, in embedded and single-node mode with any exactly-once sink, and from
  an object-store directory with `splits` in a cluster with the cluster exactly-once sinks (Delta
  Lake append on direct S3/S3A, the REST-catalog Iceberg append sink, and Kafka with
  `partition.count`). Its checkpoint after any batch names exactly the rows read, down to the next
  row of a partly read file. A file must be complete and unchanged once it is in the directory:
  write a local file elsewhere and rename it in.
- A NATS JetStream replay source (`consumer.mode = 'replay'`, with or without `splits`) is
  certified for exactly-once delivery in every mode: in embedded and single-node mode with any
  exactly-once sink, and in a cluster with the cluster exactly-once sinks (Delta Lake append on
  direct S3/S3A, the REST-catalog Iceberg append sink, and Kafka with `partition.count`). A replay
  reader also no longer stops when a replacement consumer on a NATS server whose copy of the
  stream lags behind its leader starts below the reader's position; it skips the messages it has
  already read. On a stream with replicas and `max_age`, where each server expires messages by its
  own clock, a replay source now stops when its oldest unread message is within 10 s of the age
  limit instead of risking a message another server already removed; a `deliver.policy = 'all'`
  start reads from the oldest message more than 20 s from the limit, and a source added to a
  running cluster cannot use `all` on such a stream. A replay source started with `all` whose
  filter matched nothing yet no longer stops when retention turns over on the stream's other
  subjects; a source added to a running cluster still starts `all` at the stream's first sequence
  and stops if retention passes it first.
- The NATS JetStream source takes `consumer.mode = 'replay'`: its checkpoint keeps the stream
  sequence, and every start reads from it through a new ephemeral consumer that sends no
  acknowledgements, so the source is replayable at-least-once in embedded and single-node mode and
  runs in a cluster on one node at a time, also when a topology migration adds it. The stream must
  use `limits` retention without `max_msgs_per_subject`, rollups or per-message TTL. A source
  stops, instead of skipping, when retention passes its position or the stream is recreated, and a
  message that does not decode stops it with its sequence. Without the option the durable consumer
  is unchanged. `fetch.batch` is now at most 65,536 in every mode.
- A NATS JetStream replay source takes `splits = n`: it reads the stream as `n` channels, one per
  partition token of the stream's subject transform (`{{partition(n, …)}}`), each through its own
  consumer and with its own committed sequence. In a cluster each channel runs on the owner of the
  vnode it routes to, at-least-once, and moves at a rebalance or a node failure. The source refuses
  (`LDB-5059`) a stream whose transform writes another count or a token that may span several
  subject tokens, that stores subjects outside the transform's source, that mirrors or sources
  another stream, or that allows fewer consumers than channels. It stops when the transform
  changes, and refuses to resume a checkpoint written for another transform. `splits` needs
  `consumer.mode = 'replay'` (`LDB-5058`). Adding a split source to a running cluster is rejected.
- In cluster mode the Kafka sink runs exactly-once (`delivery = exactly_once` with a
  `commit.topic`) when `partition.count` is set, so every node routes a key over the same
  partitions. Every node stages the rows it routed in its checkpoint; after the checkpoint commits,
  the leader publishes every node's rows with the commit marker in one transaction, decoding one
  node's rows at a time. An upsert topic takes input placed by its key, as at-least-once does, and
  opens no writer per process. Any node can lead, so every node's principal needs `Write` and
  `Describe` on the committer's transactional id (prefix `laminardb-ldb-c3-`). The compressed rows
  of all nodes may total at most 64 MiB per checkpoint. Embedded and single-node sinks now also
  publish one participant at a time.
- In cluster mode the PostgreSQL upsert sink (`write.mode = 'upsert'`, with or without
  `changelog.mode`) and the MongoDB upsert sink run at-least-once, each node writing the keys it
  owns, when each key is produced on one node at a time: the input is partitioned by columns that
  are all in the sink's key (a keyed aggregate into a sink keyed by its group), sits on one vnode
  (a global aggregate), or is projected from one source that runs on one node at a time (a
  PostgreSQL CDC `changelog` source replicated into a table keyed by its primary key). Other inputs
  are rejected before the pipeline starts, when the cluster plans its topology. In a cluster a
  PostgreSQL `changelog.mode` target may have no unique or exclusion constraint other than the
  primary key, and the sink's sessions end a transaction left idle for half of
  `statement.timeout.ms`. A MongoDB write sent just before a process's lease expired can still
  land after its successor's and leave the older value until the key's next change. In a cluster a
  MongoDB upsert collection needs a unique index on exactly its key fields and the simple
  collation, and its key may not be a microsecond or nanosecond timestamp, which MongoDB stores in
  milliseconds. Delta
  upsert stays rejected in a cluster. A source started on another node after a committed handoff
  no longer repeats its output, so a rescale during a PostgreSQL `changelog` copy resumes the
  copy. Connector API: `SinkTopology::KeyPartitioned`, `SinkConnector::destination_key` and
  `SinkConnector::share_destination_by_key`.
- In cluster mode the Kafka upsert sink (`envelope = 'upsert'`) runs at-least-once on input placed
  by its key, like the PostgreSQL and MongoDB upsert sinks. Each process writes through its own
  transactional producer, one transaction per written batch, under the `transactional.id`
  `laminardb-writer-<sink>-<node>-<boot id>`. Before a recovery hands a failed process's keys to a
  successor, the leader initializes transactions under that id, so nothing the failed process
  still sends can land after its successor's record. The brokers must support transactions, and
  the sink's principal needs `Write` and `Describe` on transactional ids with the prefix
  `laminardb-writer-`. A frozen process's open transaction holds back `read_committed` consumers
  until the fence or `transaction.timeout.ms`, and a recovery that removes a process, a cold start
  of the cluster included, waits for the brokers when they are unreachable. Embedded and single-node Kafka sinks are unchanged. Connector
  API: `SinkConnector::share_destination_by_key` takes the process's `DestinationWriter`, and a
  sink connector type registers a fence for departed writers with
  `ConnectorRegistry::register_sink_writer_fence`.

- In cluster mode a PostgreSQL CDC source runs at-least-once on one node at a time in both output
  modes, with or without the initial copy. A `changelog` source feeds aggregates, materialized
  views and Delta `append` sinks; an `upsert` source with the copy feeds an interval join, as one
  without the copy already did. When the node copying the table fails or gives the source up, the
  next owner continues the copy from the committed checkpoint. A restart inside a `changelog`
  copy now resumes it in every mode unless an at-least-once sink that applies changes by key
  reads the source, directly or through streams (PostgreSQL, Kafka `envelope = 'upsert'`,
  MongoDB or Delta upsert sinks, or a sink without a connector), or a stream on the way whose
  SQL cannot be parsed, since its inputs are unknown: the resumed copy reads its next chunks at a
  newer snapshot, so such a sink could keep a row deleted while the copy was down, and there the
  restart still fails closed with the reset. Adding a source that copies to a running cluster and exactly-once
  stay rejected. `SourceStart` carries a `ReplayRequirement` (`with_replay_requirement`,
  `replay_requirement`) that the engine derives from the sinks reading each source, and
  `SinkContract::with_appended_changes` marks a sink that logs each change, such as Delta
  `append`, instead of applying it by key.

- A Delta Lake change feed (`read.mode = 'changes'`) is certified for exactly-once delivery. Its
  cursor stands only between whole commits and snapshot files, a replayed commit or file
  reproduces its rows in the same order, and missing or regressed history fails the read. Its
  changes carry retractions, so an exactly-once pipeline writes them to a sink that takes a full
  changelog, such as Delta Lake `append`, which keeps each change's `__weight`; in cluster mode
  that is the one such sink, on direct S3/S3A, and a feed on object storage or a Unity Catalog
  `uc://` table still runs on one node at a time. The Iceberg append sink takes no changelog.
  Under exactly-once a checkpoint that cannot reach the end of the commit or file being read
  within the checkpoint timeout faults the pipeline, so keep the timeout above the time to read
  the largest commit or snapshot file. `read.mode = 'snapshot'` stays at-least-once.

- In cluster mode, a Delta Lake change feed on object storage (or a Unity Catalog `uc://` table)
  runs at-least-once on one node at a time and feeds aggregates, materialized views and Delta
  `append` sinks, as it does in embedded mode. Full-changelog sources now have a cluster route:
  one node reads a changelog in log order, and the aggregates and views over it spread across
  the nodes by their keys. A survivor resumes the feed from the committed cursor, and a rescale
  moves it at the handoff checkpoint. A local `table.path` is now rejected in cluster mode as
  node-local storage; `read.mode = 'snapshot'` and adding the source to a running cluster stay
  rejected there.

- A PostgreSQL CDC source takes `change.time.column`: a declared, non-key `TIMESTAMP NOT NULL`
  column that is not a table column, filled with each change's transaction commit time to the
  millisecond, deletes included, with `snapshot.mode=never`. With a watermark on it, an `upsert`
  source can be the right side of a temporal join in every mode; before, its deletes carried only
  the key, so no non-null time column could hold, and the table's own timestamps kept
  microseconds a temporal join refuses. In cluster mode an `upsert` source without the initial
  copy runs at-least-once on one node at a time, may start sealed, and feeds a temporal join's
  right side, or an interval join when its key holds every join column and the event time. A node
  ends another session of its slot only once that node is fenced, and checks its own process lease
  just before it opens a session, creates the slot or ends a session, so a node that resumes after
  its lease expired does not take the slot back (the check is not atomic with the call, so a stall
  between the two can still let that one call through). `SourceStart` carries the cluster
  `ProcessLeaseCheck` (`with_process_lease`, `process_lease`, `with_position`). Exactly-once
  stays rejected in cluster mode.

- The generator source takes `splits = n`, which spreads its sequence over `n` input channels:
  row `i` is on channel `i mod n`. In cluster mode each channel is read by the node that owns the
  vnode a versioned, engine-owned route gives it, so a split generator runs on several nodes. A
  split generator runs at-least-once in every mode and is not certified for exactly-once; without
  `splits` the generator is unchanged. `SourceContract` gains `placement`
  (`with_placement(SourceChannelPlacement { channels, route })`), which enters pipeline identity
  only when a source declares it.

- In cluster mode, a RabbitMQ source (classic or quorum queue) and a MongoDB change-stream source
  with `output.mode = history` and `snapshot.mode = never` run at-least-once on one node at a
  time: the node that owns the source's home vnode. When that node fails, a survivor takes the
  source over from the committed checkpoint; when the source moves at a rescale or a rejoin, the
  node giving it up stops at the handoff checkpoint and the next one resumes there. A topology
  migration can add either source to a running cluster. RabbitMQ with `FORMAT FPML`, MongoDB
  `document` mode and MongoDB's initial snapshot stay rejected in cluster mode.

- In cluster mode an IBM MQ source runs at-least-once on one node at a time, as a RabbitMQ
  source does. At a planned move the node giving the source up commits the handoff
  checkpoint's unit of work before it closes; when the owner fails, the queue manager backs out
  its unit of work and the next owner gets those messages again. An IBM MQ source may start
  sealed in every mode (it reads what the queue holds). A cluster source must set
  `queue.manager`, and every node must reach that one queue manager (a name alone does not
  guarantee it); without the option, and with `FORMAT FPML`, the source stays rejected in cluster
  mode. A placed singleton source that binds its own cursor to each batch is no longer asked
  for a checkpoint per batch, so an IBM MQ source reads on between checkpoints in cluster
  mode.

- A MongoDB document source takes `change.time.column`: a declared, non-key
  `TIMESTAMP NOT NULL` column filled with each change's server wall time (MongoDB 6.0 or later),
  deletes included. With a watermark on it, the source can be the right side of a temporal join
  in every mode; before, a document source could not have a non-null event-time column, and a
  watermarked one faulted at its first batch because its checkpoints named no input channel. In
  cluster mode a document source without the initial copy runs at-least-once on one node at a
  time, as history mode does, and may feed a temporal join's right side, or an interval join
  when its key holds every join column and the event time (a `TIMESTAMP` `_id`). A placed
  singleton's positioned rows now carry its one channel, so any such source can feed a temporal
  or interval join in a cluster.

- The Iceberg source takes `read.splits = n` in append mode. Each data file belongs to one of `n`
  input channels by a hash of its path, and each channel keeps its own position in the snapshot
  lineage, so a cluster reads one table on several nodes, each channel on the node that owns the
  vnode the engine's route gives it. A split Iceberg read runs at-least-once in every mode; its
  checkpoint has a new format, so a source cannot resume across adding or removing `read.splits`.
  Without `read.splits` the source is unchanged.

- The files source reads an object-store directory: `path` may be an `s3://`, `s3a://`, `gs://`,
  `az://`, `abfss://` or `wasbs://` URL, with credentials from `storage.*` options or the
  environment, as for Delta Lake. The source lists the directory's direct children every
  `poll_interval` (which must be greater than zero), reads new objects in key order, and records
  each object's key relative to the directory in its checkpoint, so a resume reads only new objects
  and continues a partly read one at its next row. Object-store paths take CSV, JSON or text with
  declared columns; Parquet, Arrow IPC, FpML and schema inference still need a local path, and the
  files sink stays local. Such a source is at-least-once in every mode.

  With `splits = n` (object-store directories only) each object belongs to one of `n` input
  channels by a hash of its key, and each channel keeps its own processed keys and partly read
  object. In cluster mode each channel is read by the node that owns the vnode the engine's route
  gives it, so several nodes read one directory. Without `splits` cluster mode rejects the source.
  A split source's checkpoint has a new format, so a source cannot resume across adding or
  removing `splits`.

### Changed

- In cluster mode, while a node's subscription output is held at its commit high water (three
  quarters of the 256 MiB bound), an aggregate without `EMIT CHANGES` applies its input without
  emitting a full snapshot each cycle, and the next checkpoint emits one snapshot of the result.
  Readers see only committed cuts, so the snapshots this skips were superseded before anyone could
  read them. Previously each cycle staged a snapshot of every owned group, and a long checkpoint
  hold, such as a topology request being admitted, could pass the bound and fault the pipeline.
  Sinks and streams fed by such an aggregate get its updates at checkpoint cadence while output is
  held; ordinary operation is unchanged, and so are `EMIT CHANGES` aggregates. The high-water
  warning now names the five streams holding the most pending output. The hold covers every such
  aggregate on the node, as the intake pause does (#712, #677).
- `SourceConnector::finish_drain` takes a `SourceDrainSettlement` instead of a
  `SourceDrainResolution`. A commit carries the source's merged cursor at the committed handoff
  checkpoint, and a connector that implements cluster drains positions every input it acquires
  from that cursor. `SourceDrainSettlement::resolution()` returns the round and outcome.
- In cluster mode, a FIX source or a Files source is rejected with a reason naming the state that
  ties it to one node: the FIX receive journal or the local input files. Both were already
  rejected, with a generic singleton-placement message. `SourceContract` gains a `locality`
  field, set with `with_locality(SourceLocality::…)`; it defaults to `Portable`.
- Cluster exactly-once now requires a source certified for it across cluster nodes, in addition
  to the single-node certification. Kafka is the only such source, so the admitted compositions
  are unchanged; a connector that later splits across nodes runs exactly-once in cluster only
  after its own cluster certification. `SourceContract` gains
  `is_cluster_exact_delivery_certified()`.

### Fixed

- In cluster mode, coordinated recovery no longer stalls with intake shut after a node that owns no
  vnodes (such as a restarted node waiting for its vnodes) reports a fault while an assignment
  change is in progress. Recovery rolls the change back, and the leader then waits for every
  stopped process to adopt the rolled-back assignment before it starts a successor round; it never
  counted the report of a process that owns nothing in that assignment, so it waited forever.
- On macOS, a files source over a local directory reached through a symbolic link (any directory
  under `/var` or `/tmp`) could read a file twice: the file-system watcher reported a new file under
  the link's target while the directory scan reported it under the configured path, so the two
  spellings counted as different files, and a restart read again every file the watcher had
  reported. New files now take the configured directory's spelling. A checkpoint taken before this
  fix may still name a file the watcher reported; such a file is read once more after the upgrade.
- In cluster mode a topology migration now completes on a pipeline with an exactly-once sink
  (Kafka, Delta Lake or Iceberg). Such a leader always holds the sink epoch of its next
  checkpoint, and a migration request could not be admitted beside it: the request timed out, or,
  admitted in the gap after a commit, failed that reservation and was aborted by a recovery round.
  The request now names the reserved epoch and the migration's cut takes it. A sink's commit
  record is kept per pipeline identity, which the migration changes, so the first checkpoint of
  the migrated pipeline also found no record of the cut and failed on every recovery; it now
  starts the new record once the parent's record holds the cut. A sink the migration adds has no
  parent record and is not part of the cut, so it starts its record from its first checkpoint.
- A checkpoint whose exactly-once sink descriptors could never be published (above the 64 MiB a
  sink's participants may stage together, or missing a participant's descriptor) now fails before
  its Commit is recorded. It used to commit and then fail every publication and every recovery of
  that cut; now the pipeline recovers from the previous checkpoint, and checkpointing more often or
  lowering the sink's epoch bound clears it. Settling the aborted attempt no longer reads or bounds
  the descriptors of a sink with no abort cleaner, which keeps nothing outside the checkpoint.
  Delta and Iceberg descriptors stay far below the bound; Kafka's carry the rows.
- In cluster mode, a read or write of the shared checkpoint store no longer fails with "error
  sending request" right after a node restarts its pipeline, as it does in a recovery round or a
  topology migration. Each pipeline's compute runtime reads the store, and connections it opened
  stopped working when it ended, so a request sent on one failed without a retry. The cluster's
  store now runs all of its HTTP requests on the server runtime
  (`object_store_builder::build_object_store_on`). With GCS workload identity its token refresh
  runs there too; before, it stopped with the first runtime that asked for a token, and the next
  wait for a token panicked. A Delta GCS table configured with an I/O runtime refreshes its token
  on that runtime. `gcs_workload_identity_provider` takes the refresh runtime.

- In cluster mode, a graceful vnode rotation accepts as its handoff only a checkpoint that carries
  the handoff, which fences each giving node's intake before its state is captured. Before, if the
  drain ended just as the rotation's checkpoint was admitted, an ordinary checkpoint could commit
  in its place and the rotation could proceed while nodes giving up vnodes still accepted input
  for them. The rotation now fails and aborts the drain instead.

- In cluster mode, a node that owns vnodes and rejoins while a coordinated recovery holds it no
  longer fails startup with "cluster assignment N is not certified for source intake". The
  recovery withdraws the node's assignment fence; startup now keeps intake closed and waits for the
  round to release it, as it already did when the fence was withdrawn later in startup.

- Sinks that collapse a weighted changelog by key (PostgreSQL `changelog.mode`, MongoDB and Delta
  upsert, Kafka `envelope = 'upsert'`) no longer drop a key whose changes cancel within one flush,
  such as a row inserted and then deleted. They now apply its last change: a delete after a final
  retraction, the row after a final insertion. Before, an at-least-once replay that flushed both
  could leave behind the row a failed attempt had already written. A Kafka upsert sink can now
  write a tombstone for a key it never published.

- A PostgreSQL CDC checkpoint no longer falls inside a chunk of the initial copy that is partly
  emitted. Before, such a cut held rows the cursor did not cover, and the resumed copy read the
  chunk again; harmless for upserts, it would have counted those rows twice in a changelog. A
  checkpoint now waits for the rest of the chunk, which is already in memory. All modes.

- In cluster mode, a placed source that offers a cursor only between replay units (a Delta Lake
  change feed, a PostgreSQL copy) now reads the unit it is in to its end when a rescale or rejoin
  drains it. Before, the drain stopped reading at once and the handoff checkpoint could not be
  captured inside a commit or snapshot file, so the drain ran out its preparation deadline.

- A Delta Lake source whose table log ends before a version its cursor already reached (a table
  directory restored from an older copy keeps its table id) now fails with a terminal error
  that asks for a reset. Before, a source resumed from such a cursor waited for the log to catch
  up and then skipped the new commits at the versions it had passed; a running source retried its
  listing indefinitely, or skipped them the same way after renewing vended credentials. All modes.

- In cluster mode, a checkpoint drain no longer stages one full snapshot of a certified aggregate
  subscription (one without `EMIT CHANGES`) for every queued peer shuffle event. The aggregate
  applies the events without emitting, and a final settle pass, run once the drain's other work is
  done, emits one snapshot of the result before the cut. Events still queued then stay as replay
  state, as before. Previously a topology-migration cut could fill the bounded subscription output
  ("cluster subscription total pending output reached its bounded … limit") and abort the
  migration. Cluster mode only (#712).

- The NATS sink checks `subject.column`, `header.columns` and `dedup.id.column` at `CREATE SINK`:
  each must name a `Utf8` or `Utf8View` query column. Before, a missing or wrongly typed column
  passed `CREATE SINK` and faulted the pipeline at its first batch. With `FORMAT RAW`, the error notes
  that these columns count toward its single payload column. This applies in every deployment mode
  (#745).

- The PostgreSQL sink writes `Utf8View` columns as `TEXT` and `BinaryView` columns as `BYTEA`, in
  append (COPY) and upsert (UNNEST) mode. A SQL string cast such as `CAST(x AS VARCHAR)` produces
  `Utf8View`, so a pipeline that wrote a cast string column into a PostgreSQL sink failed at
  startup with "PostgreSQL sink does not support Arrow type Utf8View" (#740).

- The Delta Lake and Iceberg sinks write `Utf8View` and `BinaryView` columns, which a SQL string
  cast such as `CAST(x AS VARCHAR)` produces, into the table's string and binary types. Before,
  `CREATE SINK` failed: Delta refused to create the table ("Delta native schema changes query types
  or nullability") or to bind an existing one, and Iceberg refused to bind the table ("field
  differs in type or directional nullability"). Delta writes them in append, upsert and
  exactly-once append mode, Iceberg in every write mode, in every deployment mode (#741).

- The `raw` format and the RabbitMQ, NATS and IBM MQ property columns (routing key, subject,
  message, correlation and dedup ids, headers, properties) take `Utf8View` columns, and
  `BinaryView` wherever they take `Binary`; the MongoDB sink writes `Utf8View` as a BSON string,
  upsert keys included. A raw text payload from a view keeps its text content type (`text/plain`
  on RabbitMQ, `MQSTR` on IBM MQ). Before, `CREATE SINK` failed ("unsupported Arrow type
  Utf8View", "property column must be Utf8"), or for NATS the first batch faulted. This applies in
  every deployment mode (#741).

- A changelog `_op` column that a stream builds with a SQL string cast such as `CAST(x AS VARCHAR)`,
  which produces `Utf8View`, drives upserts and deletes in the Delta Lake, PostgreSQL and Kafka
  upsert sinks and passes the append-only interval join's check; the AI inference operator reads a
  `Utf8View` input column. Before, PostgreSQL refused `_op` at `CREATE SINK`, the others faulted at
  the first batch ("_op column is not Utf8", "input column must be Utf8"). This applies in every
  deployment mode (#746).

- A pipeline over a PostgreSQL CDC or Delta Lake change data feed source with a `WATERMARK`
  faulted at the source's first batch ("ordered event-time source checkpoint omitted its
  input-channel inventory"). Their checkpoints now name the one input channel their rows use: the
  replication slot for PostgreSQL, and the table's `metaData.id` for Delta, whose rows were
  positioned under an empty channel. Sources without a watermark behave as before and resume from
  existing checkpoints. Embedded and single-node; both sources stay rejected in cluster mode.

- A stream that selects source columns carrying field metadata, such as an Iceberg column's field
  ID, emitted batches without that metadata while its planned schema kept it, so a MongoDB or files
  sink reading the stream rejected every batch and the pipeline kept recovering. The compiled
  projection now emits the planned fields.

- A MongoDB CDC source could not resume from a checkpoint when its resume token carried binary
  `_typeBits`, as it does when the collection's keys are 64-bit integers: the token was stored as
  plain JSON, which turned `_typeBits` into an array of numbers, and MongoDB rejected it (error
  40648) on every restart. Tokens are now stored as canonical Extended JSON, in checkpoints and in
  the `resume_token` column of history records. Tokens without `_typeBits` are stored as before;
  a checkpoint already written with the broken form still cannot be resumed.
- In cluster mode, a Kafka partition that moved live between two running nodes, for example when
  a node drained for a graceful shutdown, was read again from where the new owner last knew it,
  or from the start of the partition, instead of after the records the previous owner had
  processed. At-least-once pipelines counted those records twice in their state, and
  exactly-once pipelines published them twice. The new owner now resumes the partition from the
  committed handoff checkpoint. Recovery after a node is killed was not affected.
- quinn-proto moves to 0.11.19 for RUSTSEC-2026-0523 (a MAX_STREAM_DATA frame could open streams
  beyond the stream limit) and RUSTSEC-2026-0524 (a long Retry token could panic or exhaust memory
  in a QUIC client), and quinn-udp to 0.5.16 for RUSTSEC-2026-0538 (the receive loop could spin
  after a truncated datagram).
- url moves to 2.5.9 for RUSTSEC-2026-0592 (`Url::origin()` overflowed the stack on nested
  `blob:` URLs).
- Arrow and Parquet move to 59.3.3, which fixes RUSTSEC-2026-0595: Parquet bloom filters were
  written as plaintext when writing encrypted Parquet.
- zstd moves to 0.13.5 and zstd-safe to 7.4.1, which fix RUSTSEC-2026-0391 and RUSTSEC-2026-0395
  to 0406 within the zstd versions Arrow, DataFusion and Parquet require. Their dependency
  exceptions are removed. The remaining exceptions are renewed to 2026-12-30.

## [0.40.2]

0.40.0 and 0.40.1 were tagged but never published, so this is the first release since 0.33.0
and carries everything below.

### Added

- Event time flows through interval joins and closed windows, in every mode. An interval join's
  output carries the time column of a side every output row has, when it projects that column
  unchanged: the left one for `INNER` (else the right), the left one for `LEFT`, `LEFT SEMI` and
  `LEFT ANTI`, the right one for the `RIGHT` kinds, and none for `FULL`. A closed `TUMBLE` or
  `HOP` window carries its projected end marker, or else its start marker. `EXPLAIN` shows the
  column.
- An interval join can read another interval join's stream on that stream's event-time column,
  in every mode.
- Cluster mode admits a window over an interval join stream and a window over a closed window
  stream, on the event-time column the input carries.
- An append-only view over an interval join keeps an interval on the join's event-time column, so
  it no longer has to declare `retention = '<n> rows'`.
- A `UNION ALL` carries its inputs' event-time column, in every mode, when every branch forwards it
  unchanged to the same column from the same kind of operator; its watermark is the lowest of its
  inputs' watermarks, and `EXPLAIN` shows the column. An interval join may read such a union, and
  an append-only view over it keeps an interval on the column instead of declaring a row count.
- Cluster mode admits a `UNION ALL` whose every branch forwards one source event-time column
  through projections and filters, and windows, interval joins, aggregates and views over it.
  Each node unions the rows it holds, and a window or join over the union closes on the lowest of
  its sources' node-local watermarks. A union over a join or window stream, or one without the
  event-time column, is still rejected.
- A chain of interval joins over three or more named inputs (`a JOIN b ON .. JOIN c ON ..`, each
  `ON` with a `BETWEEN` bound) runs in every mode, in a stream or a materialized view. It is split
  into one internal stage per join, each admitted as a two-way join over the stage before it, so
  each later join must bound its time by the event-time column the earlier joins carry; `CREATE`
  names the column otherwise. In cluster mode the chain counts toward the three-exchange depth
  limit like named stages.

- `MIN` and `MAX` work over changelog inputs: an `EMIT CHANGES` aggregate, a changelog
  materialized view, a CDC or change-feed source, and the second stage of a salted aggregate.
  Each group keeps every value it holds with its net weight, so retracting the current extreme
  falls back to the next one; the values count toward `managed_state_bytes` and the memory
  budgets, in every mode, with or without `GROUP BY`. In cluster mode a global (ungrouped) one
  has every node send its rows to the owner of vnode 0 (`EXPLAIN` shows `gather to vnode 0`).

### Changed

- A multi-way join that is not a chain of interval joins over named inputs (with a lookup or
  temporal table, `USING`, a subquery input, or no interval bound) is still rejected, with a
  message that says which multi-way joins split. Cluster mode reports a window over a join that
  cannot be split with the one-input window message instead of the windowed-join message.
- `CREATE` rejects a window over a window stream that groups by any column other than the one the
  upstream carries (for example its start when it projects its end), and a window over a session
  window or over a window that projects no boundary. Such a window could close before the
  upstream emitted into it. The check runs whenever the DDL runs, so after upgrading, an embedded
  or single-node pipeline with such a window fails to start until it windows on the carried
  column. Cluster mode never admitted these windows.
- `TUMBLE`, `HOP` and `SESSION` windows keep their `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` state
  in the same form as non-windowed aggregates, in every mode. A windowed `SUM` or `AVG` whose
  state would overflow now fails the operator's cycle with an error, as a non-windowed one does,
  instead of wrapping. A floating-point `SUM` or `AVG` adds its values in row order, so a result
  can differ in its last bits from earlier releases.
- Cluster mode: an aggregate, window, interval join or temporal join applies a cycle's local rows,
  and a window closes, in the cycle that sends its rows and watermark to the other nodes when the
  shuffle accepts them without waiting. Before, every cycle that advanced the watermark applied
  its local rows on the following cycle and held new input until then, even when nothing went to
  another node. A send that has to wait (a new connection, a full send budget) still finishes in
  the background, and the rows apply on a later cycle as before.
- Arrow and Parquet 59.3.2, DataFusion 55.2.0, Delta Lake 1.1 (Delta kernel 0.28.1) and Iceberg
  0.11.0. Iceberg is published as the `laminardb-iceberg*` crates, the upstream 0.11.0 sources on
  Arrow 59, until an upstream release shares Delta Lake's Arrow version.
- A string compared with a number now converts the string to a number, in every mode:
  `int_col = 'hello'` fails with a cast error instead of matching no rows, and
  `str_col IN ('a', 1)` is rejected. In a `UNION ALL`, a computed column needs an alias when
  another column in the same branch would share its output name.
- The Iceberg sink writes a partition value containing `/`, `\` or `?` URL-encoded inside one
  path segment instead of refusing it.
- The Delta sink refuses a table that uses column mapping when it opens.

### Fixed

- rustix moves to 1.1.6 for RUSTSEC-2026-0486 (xattr functions marked unwritten bytes as
  initialized when given a zero-length buffer).
- An exactly-once Delta Lake sink now writes a Delta checkpoint every 10 commits, or at the
  table's `delta.checkpointInterval` when it sets one, in every mode. It used to write none, so
  each checkpoint's Delta commit read the table's whole log several times and took longer the
  longer the pipeline ran. It also reads the log once less per commit.
- The macOS server binary no longer aborts at startup with "option background_thread currently
  supports pthread only"; jemalloc background threads stay enabled on Linux.
- In cluster mode a `UNION ALL` that reads one source twice passed `CREATE` and was then refused
  when the pipeline started (`[LDB-6066]`, "SQL execution shape has not been classified"); it now
  runs.
- In every mode, `CREATE` certifies an aggregate over a changelog materialized view in its
  changelog form, as it already did over an `EMIT CHANGES` stream. One whose changelog state
  cannot hold its input (for example `MIN` or `MAX` over an `INTERVAL` column) is now rejected at
  `CREATE`; before, it was admitted and the pipeline failed to start.
- A window over another window's output no longer drops the upstream's rows. A window stream's
  watermark now trails the watermark its windows close at: by the allowed lateness when it
  projects `tumble_end` or `hop_end`, and by the lateness plus the window size otherwise.
  Downstream windows, append-view retention and `stream_watermark_ms` see the held watermark.
  Session windows are not held. This applies in every mode.
- An append-only view that projects a window's end but not its start (`tumble_end` or `hop_end`
  grouped with `tumble` or `hop`) keeps an interval on the end column. `CREATE` used to fail for
  lack of an event-time column. A `TUMBLE` or `HOP` view now keeps a window while the window's end
  is within the interval of the watermark its windows close at, less the allowed lateness,
  whichever boundary it projects.
- An append-only session view keeps a session while its start is within the interval plus the gap
  and the allowed lateness. A session view whose `ALLOW LATENESS` exceeded its retention used to
  drop every session as it closed.
- `ALLOW LATENESS` is applied. It used to be parsed after the `EMIT` clause and then ignored. It
  now keeps windows open in embedded and single-node mode. It must follow `EMIT ON WINDOW CLOSE`,
  and `CREATE` rejects it with `EMIT FINAL`, with other `EMIT` modes, on a query without a
  window, and in cluster mode. Any other text after the `EMIT` clause is now a parse error.

### Upgrade

- A stream or view whose DDL already carried `ALLOW LATENESS` gets a new pipeline identity, so its
  existing checkpoints fail closed; it restarts from its sources.
- The state frame ABI is now 9, for the window state change above. Every checkpoint written by an
  earlier release fails closed at startup, in every pipeline and mode, and the pipeline restarts
  from its sources.
- Delta tables on S3 no longer accept DynamoDB locking: `storage.s3_locking_provider`,
  `storage.dynamodb_table_name`, `AWS_S3_LOCKING_PROVIDER` and `DELTA_DYNAMO_TABLE_NAME` are
  rejected for reads and writes. delta-rs 1.0 removed its DynamoDB log store; S3 commits use
  conditional put. Remove these settings before upgrading.
- Cluster nodes admit only peers of the same version, so a cluster moves to 0.40.2 by restarting
  every node. Checkpoints written by 0.34.0 restore.
- Applications embedding `laminar-db` move to Arrow 59 and DataFusion 55 with it.

## [0.33.0]

### Added

- RabbitMQ source and sink (`rabbitmq` feature, off by default) over AMQP 0-9-1. The source
  acknowledges deliveries only after the checkpoint holding them is durable and can dead-letter
  undecodable messages; the sink publishes with confirms and `mandatory` and drains every pending
  confirm before a checkpoint commits. See `docs/RABBITMQ.md`.
- IBM MQ source and sink (`ibmmq` feature, off by default; IBM's client library is loaded at run
  time and never bundled). The source commits its unit of work only when a durable checkpoint
  covers it and can move poison messages to the backout queue in the same unit of work; the sink
  commits bounded units of work per write. See `docs/IBMMQ.md`.
- Both message sources run embedded and single-node; cluster mode rejects them. Both sinks also
  run in cluster mode as at-least-once writers.
- `FORMAT RAW` with a single Binary `value` column keeps payload bytes exactly.
- FIX TagValue source (`fix` feature, off by default) on the QuickFIX C++ engine: one initiator
  session per source (FIX.4.2, FIX.4.4, or FIXT.1.1 with one FIX 5.0 application version) over
  verified TLS or loopback TCP, a group-committed receive journal written inside the engine
  callback, a source-owned session store that never persists the inbound sequence number past a
  record that is not yet durable, dictionary-validated column mappings for header, body, group,
  and metadata fields, deterministic replay, and at-least-once or exactly-once delivery in
  embedded and single-node deployments. Cluster placement is rejected. See `docs/FIX_SOURCE.md`.
- FpML documents (`fpml` feature, off by default) on the files, Kafka, RabbitMQ, and IBM MQ
  sources (`FORMAT FPML`), and in a FIX data field such as SecurityXML (`fpml.field`, an appended
  `fpml` struct column). Each document is validated against the bundled FpML 5.13 confirmation
  schema with a vendored, network-free libxml2, its `id`/`href` references are checked, and a
  profile turns it into typed rows with exact decimals and dates. Fourteen bundled profiles cover
  every product, loan representation, and document type in the schema; your own schemas and
  profiles extend them without code. Embedded and single-node only. See `docs/FPML_SOURCE.md`.
- Certified commit-coupled sources are admitted for exactly-once delivery; uncertified ones are
  still rejected.
- FIX source `logon.field.<tag>` for static venue-specific Logon fields, and
  `counterparty.resends = 'false'` for counterparties that do not retransmit: gap fills and
  new sequence series then flag the next row `gap_before`.
- FIX source `venue = 'binance'` profile for Binance Spot drop copy: an Ed25519-signed Logon, a
  sequence reset at every logon, and `gap_before` on the first row of every later series,
  because Binance does not retransmit.
- `examples/fix-desk`: a trading desk over a FIX drop copy in SQL only (positions, per-minute
  flow, rejects, large fills, order bursts, drop-copy delay, feed health, and an exactly-once
  Delta Lake audit trail reconciled in DuckDB), with one connection file per counterparty and a
  local broker simulator (`laminar-connectors` example `fix_venue`).

### Changed

- The prebuilt server binaries for Linux (glibc), macOS, and Windows include the `fix` and `fpml`
  features, and their archives carry the third-party notices in `licenses/`. The Linux musl
  binary does not include them yet.

### Fixed

- Kafka sources with `metadata.columns` restart on persistent storage: declared columns are
  checked as the prefix of the committed schema binding.
- Managed aggregates coerce mixed operand types in group keys, aggregate arguments, and `WHERE`
  (`SUM(CASE WHEN ... THEN decimal ELSE 0 END)`, `double * 1000`, `decimal >= 1`) instead of
  failing at runtime with `LDB-8051`. A `CASE` whose branches cannot be narrowed exactly to its
  first branch's type is rejected at `CREATE` with a request to `CAST` them.

## [0.32.0]

### Added

- Kafka exactly-once output in embedded and single-node deployments: each checkpoint's records are
  published by one fenced transactional committer together with a cursor marker in a compacted
  `commit.topic`, so `read_committed` readers see every committed record once across crashes.
  Cluster Kafka output remains at-least-once.
- Kafka `latency.profile` (`low_latency`, `balanced`, `throughput`), `group.protocol`
  (`classic`, `consumer`), sink `key.format` and `partition.count`, and source
  `metadata.columns` (`key`, `topic`, `partition`, `offset`, `timestamp`, `timestamp_type`,
  `headers`).

### Changed

- librdkafka is 2.16.0 through a vendored `rdkafka-sys`; zstd compression needs the `kafka-zstd`
  feature.
- `kafka.*` passthrough properties that override a connector-owned or protected setting are
  rejected instead of ignored, and SASL mechanisms, TLS and codecs are checked against the linked
  librdkafka before a client is created. OAUTHBEARER is rejected.
- Kafka sinks route keyed records to `murmur2(key) % partitions` explicitly; upsert sinks require
  `partition.count`. Kafka sources preserve NULL versus empty keys and values, keep binary,
  duplicate and NULL headers in order, and advance their cursor over records that produce no row.
- Guaranteed Kafka append sources reject compacted input topics when the broker reports the
  topic's `cleanup.policy`; without DescribeConfigs permission the source starts with a warning.
  The Avro writer-schema cache evicts least recently used schemas instead of failing after 64,
  and a Schema Registry client certificate applies without a private CA.

### Fixed

- A sink reading an incremental materialized view directly binds the view's changelog, including
  its weight column, so a keyed Kafka upsert sink over a `GROUP BY` view no longer fails with a
  schema mismatch on its first write.

### Removed

- Kafka source `include.metadata` and `include.headers`; use `metadata.columns`.

## [0.28.0]

### Changed

- Stateful joins and non-windowed keyed aggregates now use one managed vnode ownership,
  checkpoint, restore, and rebalance lifecycle in single-node and cluster execution.
- The bounded append-only event-time join supports `INNER`, left/right/full outer, left/right semi,
  and left/right anti joins with ordered `BIGINT`/`VARCHAR` composite keys. A named join stream may
  feed a separate non-`DISTINCT` `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregate stage. Fused
  `JOIN ... GROUP BY`, cluster event-time window aggregates, and unsupported join shapes fail
  admission.
- Join output is capped at 262,144 rows and 64 MiB per cycle. Exceeding either cap is a terminal
  controlled failure; the operator does not spill or continue a partial fanout.
- Cluster exactly-once admission is connector-gated. The admitted composition is exact-certified
  Kafka input with coordinated append-mode Delta Lake on direct S3/S3A. Azure and GCS Delta targets
  remain cluster at-least-once pending provider-native EO soaks; Kafka and Iceberg sinks remain
  at-least-once.
- Checkpoint and recovery records now bind the exact deployment, pipeline, assignment, process
  roster, vnode inventory, source cut, state seal, and external publication cursor. Production
  certification remains pending the four-mode real-connector fault, validity, and latency soak
  matrix.
- The public `[state]` backend selector is removed; `[checkpoint]` is the sole durability
  configuration. Aggregate and window hot maps now use `FxHashMap`. The final one-node-object
  checkpoint cutover and production soak certification remain pending.
- Embedded, standalone, and cluster runtimes now share one configurable key-group topology with a
  default of 256. Local keyed aggregates and interval joins route across all locally owned vnodes;
  the unified v7 checkpoint image and remaining stateful operators are still pending.
- The v0.28 checkpoint and state format is intentionally incompatible with older persisted formats,
  which are rejected and require a fresh deployment namespace.

### Removed

- Removed the experimental tiered-state feature and configuration.
- Removed the public `VnodeRehydrator`, `VnodeRehydration`, and `RehydratedVnode` APIs and
  `LaminarDB::rehydrated_vnode_state()`. Restore is now an internal authority-pinned lifecycle.
- Removed obsolete WebSocket source-server, replay, connector-owned checkpoint, and connector-owned
  event-time options. WebSocket sources are client-only and best-effort; event time is declared by
  SQL watermarks.
- Removed superseded distributed-state and recovery plans from the active documentation set.

## [0.22.0]

### Added

- **Postgres wire protocol, production hardening**: full TLS path on
  the SUBSCRIBE listener: `pgwire_tls_min_version` to pin TLS 1.3
  (`bcab5471`, #12), optional mTLS via `pgwire_tls_client_ca` using
  `WebPkiClientVerifier` (`88e2af46`, #10), in-place hot reload of the
  `TlsAcceptor` via a `notify` watcher with debounce (`2cad3d54`, #11),
  and `pg_authid`-style pre-hashed `md5{32-hex}` passwords in
  `pgwire_users` so plaintext never has to live in `laminardb.toml`
  (`a3376408`, #7).
- **Extended-query + binary format** on the pgwire listener (`95fa8a74`).
- **SQL-level cursors**: `DECLARE c CURSOR FOR SUBSCRIBE …` +
  `FETCH n FROM c` for libpq clients with `\set FETCH_COUNT n`
  (`ab49408e`).
- **Explicit window-edge columns**: `tumble_end`, `hop_end`,
  `cumulate_end` UDFs return the window-end timestamp directly
  (`0a5b862e`).

### Changed

- **`DbState` collapse** (#381): removed the dual representation that
  carried both the in-flight `LaminarDB` handle and a snapshot of its
  contents. Trims docs/restated state.

## [0.21.0]

### Added

- **SUBSCRIBE over the Postgres wire protocol** (#369): `psql`, JDBC,
  asyncpg, and any libpq client can tail a stream or materialized view.
  Includes the listener itself, MD5 password auth, TLS, and a
  stream-side schema layer for `WHERE` push-down.
- **Pgwire hardening** (#371): connection caps, per-client throttling,
  certificate expiry warnings.
- **`RETAIN HISTORY` + `AS OF EPOCH`** (#373): `CREATE STREAM … WITH
  ('retain_history' = '64mb')` keeps a bounded ring of recent committed
  epochs in memory; `SUBSCRIBE … AS OF EPOCH n` resumes from epoch `n`
  so a reconnecting client doesn't miss rows produced during the
  disconnect.
- **Materialized view result storage and queryability** (#319): MV
  output is persisted via `mv_store` and exposed through a DataFusion
  `TableProvider`, so `SELECT * FROM mv_name` works after the pipeline
  has produced results.
- **Push-based WebSocket stream subscriptions** (#329): replaces the
  earlier poll loop on `/ws/{name}`.
- **Self-join pre-filtering** (#321): predicate analysis on
  `FROM a JOIN a …` cuts N² buffer growth before the join executes.
- **OTel demo + connector cleanup** (#317): schema auto-discovery,
  cleaner connector registration surface.
- **Production-grade Prometheus metrics** (#339): pipeline counters,
  cycle duration percentiles, checkpoint telemetry, sink error/timeout
  counters, per-connector gauges.
- **Throttled checkpoint barrier retries** (#327): back off rather
  than spin when a sink times out; clears `sink_timed_out` on success.

### Removed (dead-code waves)

- **#315**: Window operator unification deleted ≈13K LOC of DAG-only
  window operators.
- **#316**: Removed ≈23K LOC of dead DAG / checkpoint / storage paths
  (`core/dag/`, `core/state/`, `storage/checkpoint/`, `incremental/`,
  `wal.rs`). The single `StreamingCoordinator` tokio task is now the
  only execution path.
- **#320 / #326**: Removed ≈5K LOC from `laminar-db`, including the
  old `StreamExecutor` (4,652 LOC).

These deletions are not backwards-compatible. There were no public
APIs touched, but checkpoints from 0.20.x cannot be restored on 0.21+.

## [0.20.2]

### Added

- **Production-grade Prometheus metrics** (#339): expanded `/metrics`
  with pipeline counters, cycle duration percentiles, checkpoint
  telemetry, sink error/timeout counters, and per-connector gauges.
- **Temporal probe join DDL round-trip**: `CREATE STREAM` and
  `CREATE MATERIALIZED VIEW` now preserve the raw query text between
  `AS` and `EMIT` via a `query_sql` field on the AST, so custom
  streaming syntax (e.g. `TEMPORAL PROBE JOIN ... LIST (...)`,
  `RANGE FROM ... TO ... STEP ...`) survives the DDL parse / replay
  cycle used by `SHOW CREATE` and hot reload.

### Changed / Removed

- **Removed `WatermarkDynamicFilter`** (#338): the dead dynamic
  filter module was deleted. Watermark-based row filtering now runs
  through the standard streaming scan path.
- **Moved `examples/microstructure/pipeline.sql`** to use `TIMESTAMP`
  for the event-time column `"T"` (matches the v0.20.1 timestamp
  migration).
- **Deleted stale planning docs**: `docs/features/INDEX.md` and the
  `docs/plans/` directory were removed. `docs/ROADMAP.md` is the
  canonical feature tracker.

### Fixed

- **Watermark fallback wiring** (#337): `max.out.of.orderness.ms` is
  now respected when event-time extraction falls back to default
  generators. The attestation gate on the fallback path was removed.
- **Session window cardinality + CDC / sink shutdown** (#335):
  session windows cap per-key sessions to prevent unbounded state
  growth; sinks and CDC sources shut down cleanly when the pipeline
  stops.

## [0.20.1]

### Breaking: Timestamp column migration

Event-time columns throughout LaminarDB now use Arrow `Timestamp(_)`
instead of `Int64`-as-epoch-millis. The `interval_rewriter` is gone;
DataFusion handles `Timestamp ± INTERVAL` arithmetic natively.

**Schema changes in connector-produced columns:**
- OTel `_laminar_received_at`: `Int64` → `Timestamp(Nanosecond)`
- Postgres CDC `_ts_ms`: `Int64` → `Timestamp(Millisecond)`
- Kafka metadata `_timestamp`: `Int64` → `Timestamp(Millisecond)`
- MongoDB CDC `_wall_time_ms`: `Int64` → `Timestamp(Millisecond)`
- Files `_metadata.file_modification_time`: `Int64` → `Timestamp(Millisecond)`
- WebSocket `event.time.field` extraction: now reads any `Timestamp(_)`

**User-facing SQL changes:**
- Event-time DDL must declare `TIMESTAMP`, not `BIGINT`. Hand-written
  sources that used `ts BIGINT, WATERMARK FOR ts` need to switch to
  `ts TIMESTAMP, WATERMARK FOR ts AS ts - INTERVAL 'N' SECOND`.
- `INTERVAL` arithmetic is now native on `TIMESTAMP` columns.
  `ts BETWEEN t - INTERVAL '10' SECOND AND t + INTERVAL '10' SECOND`
  works. The old `t - 10000` numeric-arithmetic trick is no longer
  required.
- `tumble()` / `hop()` / `session()` UDFs accept any `Timestamp(_)`
  precision (Second / Millisecond / Microsecond / Nanosecond).
  Return type remains `Timestamp(Millisecond)`.

**Removed APIs:**
- `laminar_sql::parser::interval_rewriter` module
- `laminar_core::time::TimestampFormat` enum
- `EventTimeExtractor::from_column(name, format)`: now takes only `name`
- `laminar_db::db::infer_timestamp_format`
- `laminar_db::sql_analysis::infer_ts_format_from_batch`

**New APIs:**
- `laminar_core::time::cast_to_millis_array`: shared helper that
  normalises any `Timestamp(_)` array to `TimestampMillisecondArray`
  via Arrow's cast kernel. Used by the window UDFs, event-time
  extractor, interval-join key helper, and the WebSocket parser.

**Fixed:**
- `TUMBLE`/`HOP`/`SESSION` over `Timestamp(Nanosecond)` no longer
  errors with "Unsupported timestamp type" at runtime.
- Interval joins over `Timestamp(Nanosecond)` columns no longer
  error when extracting join keys.
- OTel `_laminar_received_at` unit-inference bug. Windows that
  used to be silently 1,000,000× smaller than declared (nanos
  treated as millis) now use real wall-clock durations.
- `WATERMARK FOR` in TOML config composes with connector schema
  auto-discovery. Columnless sources with a watermark clause are
  validated against the discovered schema instead of bailing out.

**Migration notes:**
- Existing checkpoints from v0.20.0 are **not** compatible. They
  reference Int64 timestamp columns in serialized operator state.
  Wipe `./data/checkpoints` before starting the server on v0.20.1.
- Hand-written SQL with `ts BIGINT` needs to change to `ts TIMESTAMP`
  if the column is used in a watermark or window. Plain `BIGINT`
  columns unrelated to event time are unchanged.

## [0.20.0] and earlier: notable additions

### Added: MongoDB CDC Source & Sink (`mongodb-cdc` feature, PR #255)

Landed in the 0.20.x line via PR #255. The feature provides MongoDB
change-stream source and write-sink connectors, CDC envelope types,
full-document modes, time-series sink configuration, and CDC replay writes.

The experimental `ResumeTokenStore` and `LargeEventReassembler` APIs later
proved unsafe or unwired and were removed. Resume tokens are no longer
persisted independently of the engine checkpoint, and split-large-event
handling is not advertised by the connector.
