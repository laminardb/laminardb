# Delivery guarantees

A pipeline runs under one delivery guarantee (`delivery` in the server configuration,
`delivery_guarantee` when embedded). Every source and sink in the pipeline must admit that
guarantee, and admission is decided from the connector configuration before any connector I/O.
A composition that is not admitted fails at startup; it is never downgraded silently.

- **Best effort (BE)**: no replay contract. Output can be lost on failure. Not available in
  cluster mode.
- **At-least-once (ALO)**: committed state and source positions are restored after a failure and
  input after the last checkpoint is replayed, so output can repeat.
- **Exactly-once (EO)**: requires a source certified for exact replay and a sink that publishes
  each checkpoint's output in one fenced, checkpoint-committed step. Committed output appears once.

No source position is durable until a pipeline commits its first checkpoint: a pipeline stopped
before then starts again from each source's configured initial position, so a source that starts
at its latest position skips what arrived in between. Under exactly-once delivery such a pipeline
has published nothing. In a cluster, a source that one node at a time reads holds a position only
from the first checkpoint after its owner opened it; until then the same applies to it, and
nothing it read has been published. A source a topology change adds to a running cluster holds
its sealed start from the change's cut.

Restored state and source positions belong to the definitions the checkpoint was taken with. An
embedded or single-node database checkpointing to the local filesystem keeps its definitions beside
its checkpoints and, once one has committed, restores them on every restart. The definitions issued
before a start must be those or the ones last declared (the ones the database was first started
with, until a reload or `LaminarDB::declare_topology` declares others); any other is refused before
connector I/O (`LDB-6043`, or `LDB-6041` at the start). An embedded or single-node database
changes them with a topology migration (an exactly-once one only while its pipeline runs):
`LaminarDB::migrate_topology`, or, while the pipeline runs, a script of
`CREATE` and `DROP` statements sent to `execute` or `POST /api/v1/sql`; a single-node server's
reload, and a start with `[server] config_topology = "migrate"`, migrate to the configuration. Kept
objects keep their state and source positions, and their delivery guarantee does not change; process
functions keep their state and timers, and an added one starts empty at the checkpoint; added sources start from their configured initial position,
so they may read history from before the checkpoint, and their rows older than the kept sources'
committed watermark are late (with no kept source there is no committed watermark); added streams, views and sinks start empty at the checkpoint, except that
a view reading a kept changelog aggregate or changelog view starts from its rows there and then
applies its changes. A kept interval or temporal join keeps the rows and versions it holds; an
added one is refused, since its state cannot start empty at the checkpoint. A kept table loaded
whole (a reference table or a replicated lookup table) keeps the rows it loaded, and an added one
loads its connector's snapshot when the migrated pipeline starts, and again at each start until
that pipeline commits a checkpoint, so readers of a kept table read the rows the checkpoint holds,
never a fresh snapshot. An on-demand lookup table holds no rows at the checkpoint: kept or added,
it queries its connector on each cache miss, as after any restart. A running
pipeline takes a checkpoint, stops and starts again from it without pausing its sources: a
replayable source resumes from that checkpoint, so rows it delivered after it are processed a
second time and at-least-once sinks may receive them twice, as on any at-least-once restart,
while under best-effort delivery a source that cannot replay loses them. Under exactly-once
delivery each exactly-once sink publishes every row once: the stop aborts the sinks' open epoch,
a kept sink continues from the checkpoint, an added one publishes from it, and a removed one has
published everything up to it. A stopped exactly-once pipeline is refused, since its sinks' last
epoch stays open until the running pipeline settles it. Views and kept state stay exact at
the checkpoint. A cluster keeps its catalogue in
the shared object store and changes it through topology migrations.

## Admission matrix

Generated from the admission code by `delivery_matrix_doc_matches_admission`
(`crates/laminar-db/src/pipeline_lifecycle/delivery_matrix_tests.rs`) for one representative
configuration per row; options that change a connector's contract are listed as separate rows.
Rows and pairs show the guarantees the connector contracts admit. SQL shape, topology and
connector-specific limits elsewhere in this documentation can still reject a pipeline. In a
cluster, the `Kafka upsert`, `PostgreSQL upsert` and `MongoDB upsert` cells assume input placed by the sink's key
(see [cluster at-least-once sinks](#evidence-for-cluster-at-least-once-sinks)): Kafka written to
an upsert sink through a projection is rejected there, and through an aggregate keyed by the sink
key is admitted. A Delta Lake change feed and the `changelog` mode of PostgreSQL CDC and MongoDB
carry retractions. Whatever the cell shows, a sink that takes no changelog, such as plain Kafka or
Iceberg append, refuses a stream that passes them on through projections, filters or an
`EMIT CHANGES` aggregate. After the initial copy of a sharded MongoDB collection, a transaction that
leaves the documents it touched as they were, or only inserts documents and changes their shard key,
can repeat its rows in an append sink; see
[the copy of a sharded collection](../crates/laminar-connectors/README.md#the-copy-of-a-sharded-collection).

<!-- delivery-matrix:begin -->

### Sources

| Source | Embedded / single-node | Cluster |
|---|---|---|
| Kafka | EO, ALO, BE | EO, ALO |
| Kafka (Debezium) | EO, ALO, BE | EO, ALO |
| PostgreSQL CDC | ALO | ALO |
| MongoDB change stream | EO, ALO, BE | EO, ALO |
| Delta Lake change feed | EO, ALO, BE | EO, ALO |
| Delta Lake change feed (local table) | EO, ALO, BE | rejected |
| Iceberg (snapshot read) | BE | rejected |
| Iceberg (append read) | EO, ALO, BE | rejected |
| Iceberg (append read, splits) | EO, ALO, BE | EO, ALO |
| Files | EO, ALO, BE | rejected |
| Files (object store, splits) | EO, ALO, BE | EO, ALO |
| RabbitMQ | ALO | ALO |
| IBM MQ | ALO | ALO |
| NATS JetStream | BE | rejected |
| NATS JetStream (replay) | EO, ALO, BE | EO, ALO |
| NATS JetStream (replay, splits) | EO, ALO, BE | EO, ALO |
| WebSocket | BE | rejected |
| OpenTelemetry | BE | rejected |
| FIX TagValue | EO, ALO | rejected |
| Generator | EO, ALO, BE | rejected |
| Generator (splits) | EO, ALO, BE | EO, ALO |

### Sinks

| Sink | Embedded / single-node | Cluster |
|---|---|---|
| Kafka | EO, ALO, BE | EO, ALO |
| Kafka upsert | EO, ALO, BE | EO, ALO |
| Delta Lake append (S3/S3A) | EO, ALO, BE | EO, ALO |
| Delta Lake append (Azure) | EO, ALO, BE | ALO |
| Delta Lake upsert | ALO, BE | rejected |
| Iceberg append (REST + S3) | EO, ALO, BE | EO, ALO |
| PostgreSQL | ALO, BE | ALO |
| PostgreSQL upsert | ALO, BE | ALO |
| MongoDB | EO, ALO, BE | EO, ALO |
| MongoDB upsert | EO, ALO, BE | EO, ALO |
| Files | ALO, BE | rejected |
| RabbitMQ | ALO, BE | ALO |
| IBM MQ | ALO, BE | ALO |
| NATS JetStream | ALO, BE | ALO |
| WebSocket server | BE | rejected |

### Embedded / single-node: strongest guarantee per pair

| Source \ Sink | Kafka | Kafka upsert | Delta Lake append (S3/S3A) | Delta Lake append (Azure) | Delta Lake upsert | Iceberg append (REST + S3) | PostgreSQL | PostgreSQL upsert | MongoDB | MongoDB upsert | Files | RabbitMQ | IBM MQ | NATS JetStream | WebSocket server |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Kafka | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Kafka (Debezium) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| PostgreSQL CDC | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | — |
| MongoDB change stream | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Delta Lake change feed | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Delta Lake change feed (local table) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Iceberg (snapshot read) | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE |
| Iceberg (append read) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Iceberg (append read, splits) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Files | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Files (object store, splits) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| RabbitMQ | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | — |
| IBM MQ | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | ALO | — |
| NATS JetStream | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE |
| NATS JetStream (replay) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| NATS JetStream (replay, splits) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| WebSocket | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE |
| OpenTelemetry | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE | BE |
| FIX TagValue | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | — |
| Generator | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |
| Generator (splits) | EO | EO | EO | EO | ALO | EO | ALO | ALO | EO | EO | ALO | ALO | ALO | ALO | BE |

### Cluster: strongest guarantee per pair

| Source \ Sink | Kafka | Kafka upsert | Delta Lake append (S3/S3A) | Delta Lake append (Azure) | Delta Lake upsert | Iceberg append (REST + S3) | PostgreSQL | PostgreSQL upsert | MongoDB | MongoDB upsert | Files | RabbitMQ | IBM MQ | NATS JetStream | WebSocket server |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Kafka | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| Kafka (Debezium) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| PostgreSQL CDC | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | — |
| MongoDB change stream | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| Delta Lake change feed | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| Delta Lake change feed (local table) | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Iceberg (snapshot read) | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Iceberg (append read) | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Iceberg (append read, splits) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| Files | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Files (object store, splits) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| RabbitMQ | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | — |
| IBM MQ | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | ALO | ALO | — | ALO | ALO | ALO | — |
| NATS JetStream | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| NATS JetStream (replay) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| NATS JetStream (replay, splits) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |
| WebSocket | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| OpenTelemetry | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| FIX TagValue | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Generator | — | — | — | — | — | — | — | — | — | — | — | — | — | — | — |
| Generator (splits) | EO | EO | EO | ALO | — | EO | ALO | ALO | EO | EO | — | ALO | ALO | ALO | — |

<!-- delivery-matrix:end -->

## Evidence for exactly-once

Admission is a static check on connector configuration. This table records the real-process
evidence behind each admitted exactly-once composition and exactly what that evidence exercises.

| Composition | Mode | Evidence |
|---|---|---|
| Kafka → Delta Lake append (S3/S3A) | Cluster | `three_node_eo_join_kill9_soak`: repeated `kill -9` of the leader and followers inside checkpoints, and leaders frozen with `SIGSTOP` at the committed-index and sink-commit gates, then resumed after a successor commits; the stale leader must fence itself and exit. Frozen-input oracles require every output row exactly once. Emulated S3 (SeaweedFS). |
| Kafka → Iceberg append (REST + S3) | Cluster | `three_node_eo_join_kill9_soak`: the same join also writes to Iceberg through every `kill -9` and paused-leader round; the table's data files must hold every join pair exactly once, and every snapshot must belong to exactly one checkpoint. `iceberg_cluster_soak`: leader killed at the external commit gate and restarted; one snapshot per checkpoint and an exact data-file oracle. |
| Generator (splits) → Delta Lake append (S3/S3A) | Cluster | `generator_splits::three_node_generator_splits_delta_eo_kill9_soak`: `kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining while the bounded sequence still runs. After every round the Delta table may hold no row twice, and when the sequence ends it must hold each row exactly once; committed view reads on every node must hold an exact prefix of every split. It has no paused-leader or sink-commit-gate faults. Emulated S3 (SeaweedFS). |
| Generator (splits) → Iceberg append (REST + S3) | Cluster | Admitted through the Iceberg sink's certification (the Kafka → Iceberg row); no leg writes a split generator to Iceberg. |
| Delta Lake change feed → Delta Lake append (S3/S3A) | Cluster | `delta_cdf_source::three_node_delta_cdf_delta_eo_kill9_soak`: the at-least-once change-feed leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, then the node reading the feed frozen with `SIGSTOP` until a survivor reads it, resumed and fenced) under exactly-once, with a keyed `EMIT CHANGES` aggregate over the feed written to a Delta append table that keeps each change's `__weight`. After every kill round the table's weights must net to zero or one per row and to one row per bucket; once the writer stops, those rows must equal the aggregate over the input's final snapshot. Emulated S3 (SeaweedFS). |
| NATS JetStream (replay) → Delta Lake append (S3/S3A) | Cluster | `nats_source::three_node_nats_source_delta_eo_kill9_soak`: the at-least-once replay leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining) with the rows forwarded through a stream to a Delta table on S3 instead of a NATS sink. One node at a time reads the stream, a file-backed stream with three replicas, and the reading node moves through the kills. After every round the table may hold no acknowledged id twice; at the end it must hold every acknowledged id once. Emulated S3 (SeaweedFS). |
| NATS JetStream (replay, splits) → Delta Lake append (S3/S3A) | Cluster | `nats_source::three_node_nats_split_source_delta_eo_kill9_soak`: the same rounds and oracle over a stream with 12 subject partitions, each channel read by the owner of its vnode, so several nodes read the stream at once. |
| MongoDB change stream (`history`, `snapshot.mode=never`) → Delta Lake append (S3/S3A) | Cluster | `mongodb_source::three_node_mongodb_source_delta_eo_kill9_soak`: the at-least-once change-stream leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining, then the node following the stream frozen with `SIGSTOP` until a survivor reads it, resumed and fenced) with each insert's id forwarded through a stream to a Delta table on S3 instead of a MongoDB sink. One node at a time follows the stream of a one-member replica set. After every kill round the table may hold no id twice; at the end it must hold every acknowledged id once. Emulated S3 (SeaweedFS). |
| MongoDB change stream (`document`, `snapshot.mode=never`, as a temporal join's right side) → Delta Lake append (S3/S3A) | Cluster | `mongodb_document_source::three_node_mongodb_document_idle_advance_delta_eo_kill9_soak`: the at-least-once document leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining) with `change.time.idle.advance` instead of a heartbeat, so no document changes after the rates and only the server's cluster time moves their event time. A temporal `LEFT JOIN` prices each Kafka trade, and the ids of the trades priced with their key's rate go to a Delta table on S3, which must end up holding every produced id once. Emulated S3 (SeaweedFS). |
| MongoDB change stream (`history`, `snapshot.mode=never`, sharded cluster) → Delta Lake append (S3/S3A) | Cluster | `mongodb_source::three_node_sharded_mongodb_source_delta_eo_kill9_soak`: the rounds and oracle of the `history` row above over a collection sharded by hashed `_id` and read through two mongos, so consecutive ids come from different shards; a quarter of the collection moves to the other shard after every kill. MongoDB 8.0 with one three-member and one single-member shard on one host. No leg fails a shard's primary over in a cluster. |
| MongoDB change stream (`changelog`, `history` and `insert`, with the copy) → Delta Lake append (S3/S3A) | Cluster | `mongodb_copy_source::three_node_mongodb_copy_delta_eo_kill9_soak`: a `changelog` and a `history` source copy one collection of 300,000 documents and an `insert` source another, one node at a time each, then follow their change streams, each through a stream into its own Delta table on S3, while a writer inserts, `$inc`-updates and deletes documents (no updates for `insert`). The node copying the changelog is killed after a checkpoint inside its copy, and a survivor must continue that copy. Then come the change-stream leg's rounds: `kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining, and the changelog's reader frozen with `SIGSTOP` until a survivor reads it, resumed and fenced. After every kill, and again once the writer has stopped, no table may hold a document's version, its deletion or an inserted id twice. At the end the changelog's weights must net to the collection, the history must hold every version of every document without a gap, both must hold a row for every update and deletion MongoDB reported, the inserts must hold every id once, and every node's committed read of a view over the changelog must equal the same aggregate over the collection. The leg that copies with `document` is at-least-once ([below](#evidence-for-cluster-at-least-once-sources)). Emulated S3 (SeaweedFS). |
| MongoDB change stream (`changelog`, `history` and `insert`, with the copy, sharded cluster) → Delta Lake append (S3/S3A) | Cluster | `mongodb_copy_source::three_node_sharded_mongodb_copy_delta_eo_kill9_soak`: the copies, rounds and oracle of the row above over collections sharded by hashed `_id` and read through two mongos. A quarter of each collection moves to the other shard while it is copied and after every kill, and each of the writer's transactions spans both shards. The writer starts after the snapshot times are chosen, so the change streams repeat no copied transaction here; skipping those rests on the connector tests of the embedded row. MongoDB 8.0 with one three-member and one single-member shard on one host. |
| MongoDB change stream (`history`, `insert` or `document`, with or without the copy) → Iceberg append (REST + S3), Kafka | Cluster | Admitted through the sinks' certification (the Kafka → Iceberg and Kafka → Kafka rows); no leg writes a MongoDB source to them. `changelog` carries retractions, so it goes to a Kafka upsert topic and not to the Iceberg append sink. |
| NATS JetStream (replay, with or without splits) → Iceberg append (REST + S3), Kafka | Cluster | Admitted through the sinks' certification (the Kafka → Iceberg and Kafka → Kafka rows); no leg writes a NATS source to them. |
| Files (object store, splits) → Delta Lake append (S3/S3A) | Cluster | `files_source::three_node_files_source_delta_eo_kill9_soak`: the at-least-once files leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining) with objects of 2,500 ids, more than one poll takes, forwarded through a stream to a Delta table on S3 instead of a MongoDB sink. After every round the table may hold no written id twice; at the end it must hold every written id once. Emulated S3 (SeaweedFS). |
| Files (object store, splits) → Iceberg append (REST + S3), Kafka | Cluster | Admitted through the sinks' certification (the Kafka → Iceberg and Kafka → Kafka rows); no leg writes a files source to them. |
| Iceberg (append read, splits) → Delta Lake append (S3/S3A) | Cluster | `iceberg_source::three_node_iceberg_source_delta_eo_kill9_soak`: the at-least-once Iceberg leg's rounds (`kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining) with the input table bucketed into 32 partitions and the read split 8 ways, so each channel reads several data files of every snapshot and a cut can fall between them, forwarded through a stream to a Delta table on S3 instead of a MongoDB sink. After every round the table may hold no appended id twice; at the end it must hold every appended id once. Emulated S3 (SeaweedFS). |
| Iceberg (append read, splits) → Iceberg append (REST + S3), Kafka | Cluster | Admitted through the sinks' certification (the Kafka → Iceberg and Kafka → Kafka rows); no leg writes an Iceberg source to them. |
| Kafka → Kafka | Cluster | `multi_writer_sinks::three_node_kafka_exactly_once_sink_kill9_soak`: a Kafka source feeds a projection that every node stages for a Kafka sink with `partition.count` and a `commit.topic`. `kill -9` of the leader and each follower inside a checkpoint, each restarted and rejoining, then the leader frozen with `SIGSTOP` before the committed index and before the sink's external commit, resumed after a successor commits; the stale leader must fence itself and exit. A `read_committed` oracle must find every produced row exactly once. `crates/laminar-connectors/tests/kafka_exactly_once.rs` adds several participants in one commit, participants routed over different partition counts, and a resumed committer re-driving a published cut while its successor's transaction is open. `multi_writer_sinks::three_node_kafka_exactly_once_sink_topology_migration_soak` adds a stream and a second exactly-once Kafka sink over it, which writes Avro, through the public topology API while the sink runs. Recreating the running sink under its name must be refused first. The migration must go live on every node and two checkpoints after its cut must commit; the kept sink must hold every produced row exactly once, and the added sink every row produced after activation exactly once. Generator (splits), Delta Lake change feed (its changes only into an upsert topic) and Kafka (Debezium) into Kafka, and Kafka upsert on input placed by its key, are admitted through the same sink certification. |
| Kafka → MongoDB (`insert`, and `upsert` on input placed by its key) | Cluster | `multi_writer_sinks::three_node_mongodb_exactly_once_sink_kill9_soak`: the rounds of the Kafka → Kafka row into a MongoDB sink on a replica set, with a third frozen-leader round inside an open MongoDB transaction: the successor must end that transaction and publish, and the resumed leader must fence itself and exit. The collection must hold every produced id in exactly one document. A second sink upserts a count and a sum per bucket, produced on the bucket's owner; a change stream must never see a bucket return to an older value, and the final totals must equal the produced ids. An upsert that is applied twice leaves the same document, so this part does not count applications. `crates/laminar-connectors/tests/mongodb_exactly_once_sink.rs` adds several participants in one commit, alternating leaders, and a split checkpoint that a successor continues inside another node's rows. `multi_writer_sinks::three_node_mongodb_exactly_once_sink_topology_migration_soak` runs the migration of the Kafka → Kafka row beside the two MongoDB sinks; both must keep what they had published and miss nothing. The other certified sources into MongoDB are admitted through the same sink certification. |
| Kafka → MongoDB (`insert`), Delta Lake append (S3/S3A), Iceberg append (REST + S3), each added to a running cluster | Cluster | `multi_writer_sinks::three_node_exactly_once_table_sinks_added_soak`: while the pipeline of the Kafka → Kafka row runs, three topology changes each add one of these sinks to its stream. No target exists, so the leader creates each. `kill -9` of a follower while the nodes check the first change, of the leader between the commit of the second change and its activation, and of every node before the third. The first change goes on if that follower had finished its checks; otherwise it must abort within a minute, and the test sends it again. Two checkpoints after the cut of each change must commit. Each target, and the kept topic, must hold every row produced after the activation exactly once. Emulated S3 (SeaweedFS). |
| Kafka → Delta Lake append | Embedded / single-node | `single_node_eo_join_kill9_soak`: repeated `kill -9` of the server inside checkpoints; frozen-input oracles require every output row exactly once. Emulated S3 (SeaweedFS). |
| Kafka → Kafka | Embedded / single-node | `crates/laminar-connectors/tests/kafka_exactly_once.rs`, `crates/laminar-db/tests/kafka_exactly_once_e2e.rs` |
| FIX → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/fix_source_exactly_once.rs` |
| Delta Lake change feed → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/delta_change_feed_exactly_once.rs`: a child process forwards a change feed (inserts of several polls each, updates and deletes) through a stream into a local append table and is killed four times; the table must hold every change of the feed, read independently through delta-rs, exactly once. Object-store tables rest on the Delta sink's own certification. The feed carries retractions, so the Iceberg append sink, which takes no changelog, rejects it even where the matrix pairs the contracts. |
| MongoDB change stream (`changelog` and `history`, with the copy) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/mongodb_exactly_once.rs`: a child process copies a seeded collection of 100,000 documents and follows its change stream into a local append table while the parent inserts, `$inc`-updates and deletes documents and writes multi-document transactions; the parent kills the child four times, the first time inside the copy. Every write makes a new version of a document and ids are never reused, so the table may hold each version, and under `changelog` each retraction, at most once. At the end a `changelog` table's weights must net to the collection, and a `history` table must hold each document's versions without a gap from its copy or insert to its version in the collection or its delete. The `history` leg runs on a three-member replica set and steps the primary down once. Behind it, `crates/laminar-connectors/tests/mongodb_integration.rs` resumes from a checkpoint after every change of a transaction, also of one spanning several oplog entries, at exactly the next change (CI runs MongoDB 8.0; 6.0 and 7.0 were run by hand), and checks that a write at the copy's time arrives once in every output mode. `document` and `insert`, and pipelines without the copy, rest on these gate tests and the same resume path. |
| MongoDB change stream (`history`, `snapshot.mode=never`, sharded cluster) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/mongodb_exactly_once.rs`: the `history` oracle of the row above without the copy, over a collection sharded by hashed `_id` on two shards. The parent kills the child ten times while a quarter of the collection moves from shard to shard and transactions commit on both shards. Behind it, `crates/laminar-connectors/tests/mongodb_integration.rs` resumes through a second mongos after every change of transactions that span two shards, at exactly the next change, although a shard is added, a chunk moves and a shard elects another primary meanwhile. It also checks that a reshard stops the source and that MongoDB 8.0 refuses a checkpoint older than a shard removal. MongoDB 8.0 on one host; clock skew between hosts and Atlas are untested. |
| MongoDB change stream (`changelog`, with the copy, sharded cluster) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/mongodb_exactly_once.rs`: the `changelog` rounds and oracle of the copying row above over a collection sharded by hashed `_id` on two shards, while a quarter of it moves from shard to shard and transactions commit on both. This run does not show whether its copy held a transaction that the change stream repeats. `crates/laminar-connectors/tests/mongodb_integration.rs` forces that case: it copies at the commit time of a transaction that the change stream then delivers again (documents inserted, changed twice, deleted, inserted and deleted, and moved to the other shard), in every output mode, and resumes from every checkpoint through a second mongos: each change arrives once and no later change is skipped (MongoDB 8.0, and 6.0 at-least-once; 7.0 was run by hand). It also checks that the copy stops at an `_id` that two shards hold and after a shard key change. |
| MongoDB change stream (`insert`, with `change.time.idle.advance` or `event.time.idle.column`) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/mongodb_idle_exactly_once.rs`, on a one-member replica set and on a sharded cluster: a child process writes each insert's id to one local append table and the windows that count them to another, while the parent inserts bursts of documents and waits, so only the source's event-time floor closes a burst's last window. The parent kills the child twice per burst, once with that window open behind a committed checkpoint and once after it is committed. The first table must hold every id once; the second must hold every window once, and together they must count every id once. |
| MongoDB change stream (`history`, with the copy) → Iceberg append (REST + S3), Kafka | Embedded / single-node | `crates/laminar-db/tests/mongodb_exactly_once.rs`: the `history` rounds and oracle of the Delta Lake row, on a one-member replica set without the step-down, into an Iceberg table on a REST catalogue and S3 (SeaweedFS) and into a Kafka topic read under `read_committed`. The other output modes these sinks take, and pipelines without the copy, rest on the Delta Lake row and the sinks' certification (the Kafka → Iceberg and Kafka → Kafka rows). |
| MongoDB change stream (`history` and `changelog`, with the copy) → MongoDB | Embedded / single-node | `crates/laminar-db/tests/mongodb_sink_exactly_once.rs`: a child process keeps two copies of a changing collection of 100,000 documents, one with `write.mode=upsert` from a `changelog` source and one with `write.mode=cdc_replay` from a `history` source. On a one-member replica set the parent kills it eight times, four of them inside the initial copy and each while one of the sinks' transactions is open; on a sharded cluster it kills it eight times once it has applied changes of its own. The parent follows the copies through a change stream: a document's version must only grow in the upserted copy, must grow by one in the replayed copy, and nothing may follow its delete; at the end both copies must equal the collection. The same kills at at-least-once apply changes again. `write.mode=insert` runs the `history` rounds and oracle of `crates/laminar-db/tests/mongodb_exactly_once.rs` on a three-member replica set that also holds the output, through one step-down. From a Generator source with rows of 64 KiB, `write.mode=insert` needs several transactions for each checkpoint; four kills, each after a part of a checkpoint is committed, insert every row once. Behind them, `crates/laminar-connectors/tests/mongodb_exactly_once_sink.rs` ends a replaced writer's open transaction, resolves commits with an unknown outcome, continues a checkpoint split over several transactions, splits one that does not fit the server's cache, and publishes across two shards through an election (MongoDB 8.0). Other certified sources rest on this protocol. |
| NATS JetStream (replay, with or without splits) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/nats_replay_exactly_once.rs`: while ids are published to a stream, a child process forwards them through a stream into a local append table and is killed four times, unsplit and with `splits = 4` over the stream's subject partitions. After every kill the table may hold no id twice; at the end it must hold every acknowledged id once. Other exactly-once sinks rest on their own certification. |
| Files (local or object-store directory, with or without splits) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/files_exactly_once.rs`: while JSON-lines files of 2,500 ids are written (eight before the first child starts; local files are renamed in whole), a child process forwards them through a stream into a local append table and is killed four times; every written id must be committed once. Runs over a local directory and over an S3 directory unsplit and with `splits = 4` (SeaweedFS). The same test at at-least-once commits ids twice, the first of them inside a file. |
| Iceberg (append read, with or without splits) → Delta Lake append | Embedded / single-node | `crates/laminar-db/tests/iceberg_exactly_once.rs`: while snapshots of 160,000 ids in 16 data files are appended to a REST-catalogue table on S3 (three before the first child starts), a child process forwards an append read through a stream into a local append table and is killed four times, unsplit and with `read.splits = 4`; every appended id must be committed once. The kills land inside the bootstrap and inside appended snapshots. A second test reads a bootstrap of 160 data files without kills: the first commit must hold only a part of it. The same kill test at at-least-once commits ids twice. Other exactly-once sinks rest on their own certification. |
| Generator (splits) → Delta Lake append, across a topology migration | Embedded / single-node | `crates/laminar-db/tests/local_migration_exactly_once.rs`: a running exactly-once pipeline migrates, keeping one local append table's sink, removing one and adding one. The kept table must hold every id once, and the removed and added tables must split the ids, each once in one of them. `kill -9` of a child process at each point of the live migration (compiling, after its checkpoint, after its record, with the migrated pipeline's first attempt open, after its first commit), and an abandon after a kill with that attempt open, must leave the same. |
| Generator (splits) → managed state | Embedded / single-node | `local_exact_source_state_kill9_soak` with `LAMINAR_SOAK_SPLITS=4`: `kill -9` inside a checkpoint while the finite source moves and three times after it is exhausted; each recovery must restore the exact aggregate of the finite prefix, from a cursor with one offset per split, without replaying input. `crates/laminar-db/tests/generator_splits.rs` restarts an embedded split generator under exactly-once. |

## Evidence for process functions

A process function runs at-least-once in every mode over any append-only source that can be
replayed and, in a cluster, placed. It runs exactly-once with the sources and sinks that this page
certifies for the same mode. Its state, its timers, the rows that wait for them and the source
position belong to one checkpoint, so a restart adds each replayed row to state that does not hold
it yet. At-least-once, output rows can repeat. Exactly-once, the sinks publish the output of a
checkpoint once it has committed, so a handler need not return the same rows on a replay; what it
writes to another system itself can repeat.

`crates/laminar-db/tests/process_function_kafka_kill.rs` produces rows into a Kafka topic of three
partitions while a child process sums them per account, and kills the child four times. It runs
at-least-once into other topics, and exactly-once into topics and into local Delta tables. A timer
publishes the last total of each account, which counts the rows as well as adding their ids: it must
hold every produced row once. The function also has a named output for samples of the rows, one for
reports that a timer by the wall clock writes, and dead letters for rows that its handler refuses, each
with its own sink. Exactly-once, every total on the way, every sample and every refused row must be
published once. The last total of each account must be reported although no row arrives any more, and
exactly-once no total may be reported twice. In another exactly-once run a second
function reads the same topic, a third one the named output of the first, and a one-second window the
totals of the first: each of their rows must be in its Delta table once. A row that is late is dropped and
counted, and is a dead letter if the function declares it;
[stateful process functions](../crates/laminar-db/README.md#stateful-process-functions) describes
which rows can become late on a replay.

`three_node_process_function_kill9_soak` runs a Python function between two Kafka topics on three
nodes, each with its own worker. `three_node_sidecar_process_function_kill9_soak` runs the same with
workers that the servers did not start, each behind a Unix socket. The leader and each follower are
hard-killed inside a checkpoint, and the leader is frozen until it is fenced. Halfway through the
kills the running cluster gains a second sink on the function's output while rows arrive. One node
loses its worker, which must be replaced without a recovery. In the second soak a worker also stays
away until its calls time out, and the cluster must go on once it is back. It then stays away until
its node gives up, and the other two must take over the keys and go on without another recovery,
also while that node fails to start. A node leaves on SIGTERM and rejoins while one partition is
silent for longer than the idle timeout. A node with a new handler, which also has a new state
column, is then refused beside the running ones, and all three continue the state with it after a
full stop. Every account must have ticked for each second of event time, and its last tick must hold
every produced row once.
In the first soak a second function reads the first one through a projection, a ten-second window
counts the rows of the second, and a third function reads the window. The faults move the keys of all
of them, and the last totals of the second and the third must hold every produced row once too.
`three_node_exactly_once_process_function_kill9_soak` runs the first soak exactly-once into Kafka
topics and also freezes a leader that is about to publish a checkpoint. The main topic must hold the
output of every row and every tick once. A second topic must hold every sampled row once, a third every
row that the handler refused and every late row, and a fourth the last total of each account, which a
timer by the wall clock reports, and no total twice. Its state has a TTL that is longer than the run.

`three_node_process_function_lifecycle_soak` and its exactly-once twin start a cluster without a
function. While rows arrive, the nodes restart one after another with a function in their
configuration, one topology change creates it with a window over it, and the leader and a follower are
hard-killed inside a checkpoint. A second change drops both, and a third one creates them again with
new topics. Every node is killed after that change has committed and before it takes effect. Each time,
the function must take over at one point of every partition, miss no row after it, and number the rows
of each account from one on. The windows must count each of its rows. A projection beside it must
forward the whole input. Exactly-once, no topic may hold a row twice.
`crates/laminar-db/tests/local_migration_process_functions.rs` adds and drops a function on one node
and kills the process on both sides of the record of the change.

## Evidence for cluster at-least-once sinks

Every node of a cluster writes its own share of a stream to these sinks. One three-node soak,
`crates/laminar-server/tests/cluster_soak/multi_writer_sinks/`, covers them: a Kafka source feeds a
projection, the leader and each follower are hard-killed while paused inside a checkpoint after
the sinks flushed, and every node must write before the first kill, after it rejoins, and through
the steady phase that follows. An independent reader of the destination must see every
Kafka-acknowledged id; ids never produced fail the run, and duplicates are counted. Checkpoints go
to emulated S3 (SeaweedFS). The legs run weekly and before each release, and a failure fails the
`Checkpoint fault and soak` workflow.

| Sink | Destination read by the oracle | Leg |
|---|---|---|
| RabbitMQ | Durable classic queue, consumed and acknowledged | `three_node_rabbitmq_sink_kill9_soak` |
| IBM MQ | Local queue, read under syncpoint | `three_node_ibmmq_sink_kill9_soak` (needs the licensed client; not in CI) |
| PostgreSQL append | Keyless table, rows counted per id | `three_node_postgres_sink_kill9_soak` |
| MongoDB insert | Collection, documents counted per id | `three_node_mongodb_sink_kill9_soak` |
| NATS JetStream | File-backed stream with three replicas, drained by a durable consumer | `three_node_nats_sink_kill9_soak` |

`three_node_table_sinks_added_soak` starts the PostgreSQL leg's pipeline and adds a second PostgreSQL
sink and a MongoDB sink while it runs, each with a topology change that creates its target. A follower
is hard-killed while the nodes check the first change, which aborts and is sent again unless that
follower had finished its checks. The leader is hard-killed between the commit of the second change
and its activation. Both targets must hold every id produced after the activation.

The PostgreSQL, MongoDB and Kafka upsert sinks apply rows by key, so a cluster admits them only
when each key is produced on one node at a time: the input is partitioned by columns that are all in the
sink's key, sits on one vnode, or is projected from one source that runs on one node at a time.
Other inputs are rejected before I/O. A node that hands vnodes over flushes before the handoff
cut commits and writes nothing after it. A PostgreSQL writer sends `COMMIT` only after every
statement returned and while its lease is live, so a stale writer cannot overwrite a key its
successor took over. At-least-once MongoDB writes are not transactional: a write sent just before
a process's lease expired can land after its successor's and leave the key's older value until its
next change. A Kafka writer is one transactional producer per process, and the leader fences a failed
process's producer before its successor writes, so nothing the failed process still sends can
land after the successor's record (`crates/laminar-connectors/tests/kafka_keyed_writer.rs`, with
a control that shows the overwrite without the fence).
`keyed_sinks::three_node_postgres_keyed_sinks_kill9_soak` replicates a PostgreSQL CDC
`changelog` source into a table keyed by `id`, and writes a keyed aggregate over it to a
PostgreSQL table, a MongoDB collection and a Kafka upsert topic keyed by its group. It runs the
kill and rejoin rounds and a paused-owner round while a writer inserts, updates and deletes rows;
once the writer stops, the replica must equal the table, and the aggregate table, the collection
and the newest committed record of each key in the topic must equal the aggregate over the
table.

## Evidence for cluster at-least-once sources

Kafka and the split Generator read one channel per vnode owner. A RabbitMQ queue has no channels to
split, so one node at a time consumes it, the owner of the source's home vnode, and the source
moves with that vnode. `rabbitmq_source::three_node_rabbitmq_source_kill9_soak` feeds
a durable classic queue from a confirmed publisher and forwards every row through a stream to a
RabbitMQ sink. The leader and each follower are hard-killed while paused inside a checkpoint. An
independent reader of the output queue must see every confirmed id, ids never published fail the
run, duplicates are counted, and more than one node must have consumed the queue.

An IBM MQ queue on a named queue manager runs the same way, read under syncpoint: the owner
commits its unit of work when the checkpoint holding it is durable, and the queue manager backs
out an owner that fails.
`ibmmq_source::three_node_ibmmq_source_kill9_soak` puts ids on a local queue, committing each
put, and forwards every row through a stream to an IBM MQ sink, through the same kills. Every
committed id must reach the output queue, ids never put fail the run, duplicates are counted,
and more than one node must have consumed the queue. It needs the licensed IBM MQ client and
queue manager, so it is development-host evidence and no workflow runs it.

A MongoDB change stream (`output.mode=history`, `snapshot.mode=never`) runs the same way and
resumes after the committed resume token. `mongodb_source::three_node_mongodb_source_kill9_soak`
inserts documents acknowledged by the majority into a one-member replica set and
forwards each insert's id through a stream to a MongoDB sink, through the same kills. One more
round freezes the node following the stream until a survivor reads it, then resumes it: the
frozen node must exit fenced. Every acknowledged id must reach the output collection, ids never
written fail the run, duplicates are counted, and more than one node must have read the stream.

With `snapshot.mode=initial` the owner copies the collection before it follows the change stream,
and the next owner continues a copy it takes over after the last checkpointed document, at the same
snapshot time. `mongodb_copy_source::three_node_mongodb_changelog_copy_kill9_soak` copies 300,000
documents through an `output.mode=changelog` source into a materialised view and a PostgreSQL table
that applies the changes by key, while a writer inserts, updates and deletes documents. It kills the
node copying the collection inside the copy, and a survivor must continue that copy; then it runs the
same kills and the frozen-node round. At the end the table must equal the collection, and every node's
committed read of the view must equal the same aggregate over the collection.

A MongoDB document source (`output.mode=document`) runs the same way, as an upsert source: in a
cluster it may be a temporal join's right side, with the watermark on its `change.time.column`, or
an interval join's input when its key holds every join column and the watermarked event time (a
`TIMESTAMP` `_id`). `mongodb_document_source::three_node_mongodb_document_temporal_kill9_soak`
writes one rate per key, acknowledged by the majority, before the cluster starts, so the source
copies the rates, and then a heartbeat document every 250 ms. It produces Kafka trades stamped with
the wall time, prices each through a temporal `LEFT JOIN`, and keeps only the trades priced with
their key's rate in a MongoDB sink, through the same kills.
Every produced id must reach the output collection, so a trade joined to no rate or another one
fails the run; ids never produced fail it, duplicates are counted, and more than one node must
have opened the source.

A NATS JetStream source with `consumer.mode = 'replay'` runs the same way and reads on from the
committed stream sequence through a new ephemeral consumer, holding nothing on the broker.
`nats_source::three_node_nats_source_kill9_soak` publishes ids, each acknowledged by a
file-backed stream with three replicas, and forwards every row through a stream to a NATS sink,
through the same kills. Every acknowledged id must reach the output stream, ids never published
fail the run, duplicates are counted, and more than one node must have read the stream.

A PostgreSQL CDC source (`output.mode=upsert`, `snapshot.mode=never`) runs the same way, with the
watermark on its `change.time.column` (each transaction's commit time). Its replication slot
allows one session: a node opens the source only after a committed handoff closed the previous
owner or recovery fenced its process, and a process checks its own lease just before it connects
to the slot or ends another node's session. The check is not atomic with the call: a process that
stalls between the two can still make that one call after its lease expired, before it exits
fenced.
`postgres_source::three_node_postgres_temporal_kill9_soak` runs the MongoDB document
soak's trade workload on a PostgreSQL rates table, into a PostgreSQL sink, through the same kills.
One more round freezes the node streaming the slot until a survivor takes the slot over, then
resumes it: the frozen node must exit fenced while the survivor's session keeps the slot, and the
run must create one slot.

An Iceberg append read with `read.splits = n` hashes each data file into one of `n` channels, and
each channel keeps its own position in the table's snapshot lineage, so every node reads part of
the table. `iceberg_source::three_node_iceberg_source_kill9_soak` appends snapshots of
ids to a REST-catalogue table on S3, seeded before the nodes start, and forwards each id through a
stream to a MongoDB sink, through the same kills. Every appended id must reach the output
collection, ids never appended fail the run, duplicates are counted, and more than one node must
have read the table.

A files source over an object-store directory with `splits = n` hashes each object's key into one
of `n` channels, and each channel keeps its own processed keys and partly read object, so every
node reads part of the directory. `files_source::three_node_files_source_kill9_soak`
puts objects of ids into an S3 prefix, seeded before the nodes start, and forwards each id through
a stream to a MongoDB sink, through the same kills. Every written id must reach the output
collection, ids never written fail the run, duplicates are counted, and more than one node must
have read the directory.

Exactly once, the files source rests on its cursor being exact after every batch: the processed
files and the next row of each partly read file. A file must be complete and must not change once
it is in the directory: write a local file elsewhere and rename it in (an object-store put is
atomic). A partly read file whose size or content changed stops the source; a file rewritten after
it was read whole is not read again, at any delivery level.

Exactly once, the Iceberg append read rests on its cursor being exact between any two data files.
Each snapshot's files (or a channel's share of them) are read in path order, one file whole before
the next, and the position names the next file to read, so a barrier waits for one data file at
most, however large the bootstrap. An unsplit append read is certified on one node, and a
`read.splits` read on one node and in a cluster. A resume re-plans the snapshot its position
names; if that snapshot's next data file is no longer planned, or has expired from the table's
history, the source stops rather than skip it.

A NATS JetStream replay source with `splits = n` reads one channel per partition token of the
stream's subject transform, and each channel keeps its own committed stream sequence, so every
node reads part of the stream. `nats_source::three_node_nats_split_source_kill9_soak`
publishes each id under its own key into a stream with 12 partitions, each publish acknowledged by
three file-backed replicas, and forwards every row through a stream to a NATS sink, through the
same kills. Every acknowledged id must reach the output stream, ids never published fail the run,
duplicates are counted, and at least two nodes must read the stream at the same time.

A Delta Lake change feed on object storage runs on one node at a time, the owner of the source's
home vnode, because a changelog must reach each group in log order; the aggregates and views over
it spread across the nodes by their keys. Operator state and the source cursor commit in one
checkpoint, so a view over the feed holds each change once (the exactly-once evidence above
covers sinks).
`delta_cdf_source::three_node_delta_cdf_kill9_soak` seeds a change-feed table on S3
with one large snapshot before the nodes start, then commits inserts, updates and deletes while a
keyed materialised view folds the feed, through the same kills. One more round freezes the node
reading the table until a survivor reads it, then resumes it: the frozen node must exit fenced.
Once the writer stops, every node's committed read of the view must equal the same aggregate over
the table's final snapshot, and more than one node must have read the table.

A PostgreSQL CDC source in `changelog` mode, or in `upsert` mode with the initial copy, also
runs on one node at a time. A checkpoint inside the copy stands between chunks, and the next
owner continues the copy from it. A `changelog` copy resumes after a crash only when no
at-least-once sink that applies changes by key reads the source, and after a handoff always.
`postgres_changelog_source::three_node_postgres_changelog_kill9_soak` seeds a table
of wide rows, so the copy outlasts the start, kills the node copying it and requires a survivor
to continue, then runs the same kills and a paused-owner round while a writer inserts, updates
and deletes rows and a keyed materialised view folds the changelog. Once the writer stops, every
node's committed read of the view must equal the aggregate of the table, and the run must create
one slot. `postgres_upsert_copy_source::three_node_postgres_upsert_copy_interval_kill9_soak`
copies an upsert quotes table keyed by `(at, key)`, in event-time order, as an
interval join's input against Kafka trades that each match one quote, kills the node copying it,
then runs the same kills; every node's committed read of a view over every joined quote must
hold each trade's one quote once.

<a id="materialized-view-reads"></a>

## Materialised view reads

A materialised view is not a sink, so the pipeline's delivery guarantee does not describe it.
Checkpoints restore view state together with source positions, so in every mode a committed view
holds each input row once, under at-least-once delivery as well. What a reader sees depends on the
read level (`ReadLevel` embedded, `laminar.read_level` over pgwire, `read_level` over HTTP):

| Read level | Embedded / single-node | Cluster |
|---|---|---|
| `latest` | Default. The latest completed cycle. Recovery can roll it back, so a later read can show less input than an earlier one. | Rejected: a node holds only its part of each view. |
| `committed` | Every view the statement reads, at one committed checkpoint. | Default. The same, on any node, from every node's checkpointed state. |
| `recent` | A committed read at a checkpoint that holds every record the views' sources had upstream when the read arrived. | The same, on any node. |

A committed read:

- equals the view's query over the input each source had delivered at that checkpoint;
- reads every view in one statement, a join or union of views included, at the same checkpoint;
- is never rolled back. With `min_epoch`, and on one pgwire connection, a read is never older than
  the one before;
- is as fresh as the checkpoint interval plus the time to commit a checkpoint.

A recent read gives read-your-writes through Kafka: a record the producer had acknowledged before
the read arrived is in the result, and later records may be too. When the read arrives it asks
each Kafka source behind the views it reads, through streams and views of views, how far its
topics have been written, then reads the newest committed checkpoint whose positions reach that
far. Transaction markers, and under the default `read_committed` isolation the records of open or
aborted transactions, are not waited for. When no checkpoint holds them yet, the read waits for
one, usually up to a checkpoint interval plus the commit, longer while a source lags behind its
topics, and fails after 30 seconds instead of returning an older checkpoint. With `[checkpoint]
recent_read_interval` set (`StreamCheckpointConfig::recent_read_interval_ms` embedded), a waiting
read brings the next periodic checkpoint forward to that long after the previous one ended; a
cluster node forwards the request to the leader, which alone starts checkpoints. The early
checkpoint is an ordinary periodic one: it commits exactly-once sinks, and waits out recovery
rounds and topology changes like any other. Only Kafka sources
with a topic list can report how far they have been written: a view whose input includes another
connector, a Kafka topic pattern, or rows pushed through the API refuses a recent read before
waiting. Reference tables are looked up, not waited for.

`SUBSCRIBE` to a view in a cluster delivers its rows at a committed checkpoint, then each later
checkpoint's change, each followed by a progress frame. Folding the frames up to a progress frame
gives the rows a committed read at that epoch returns.

A node fault starts a coordinated recovery round on every node, typically 10 to 50 seconds. During
it, a cluster node keeps serving committed data: pgwire and `POST /api/v1/sql` answer reads, and
open WebSocket subscriptions stay open and continue with the next checkpoint once the round ends.
Other SQL statements and the other HTTP routes, `/ready` included, answer 503 until it ends.
No checkpoint commits during the round, so a recent read issued then waits for it to end or fails
at its deadline.

A topology migration also stops and restarts every node's pipeline, but `/ready` keeps answering 200
and the nodes keep serving committed data. If the migration fails and the cluster has to recover,
`/ready` answers 503 during that round, as above.

A subscription ends when its node stops. To continue it without a gap, reconnect to another node
with `as_of_epoch` set to the last progress epoch: it restarts with the view's rows at that epoch,
which equal the rows already folded, then continues with the changes. While that epoch is still
retained the reconnect succeeds; otherwise it fails with 410 and the client starts again from the
newest checkpoint.

| Evidence | Mode | What it exercises |
|---|---|---|
| `three_node_eo_view_read_kill9_soak` | Cluster | A keyed view, a view of its rows without the key, an append view and a per-partition progress view over the Kafka input of `three_node_eo_join_kill9_soak`, through its `kill -9` and paused-leader rounds. A pgwire reader rotates across the nodes reading all four in one statement: each read must equal the views over the input prefix its progress rows show, with no gap or duplicate in any partition, the prefix never shrinks, the same epoch reads the same rows on every node, and no read is older than the session's floor. After each pgwire session the reader also reads the node over HTTP, checked by row counts and sums; neither surface may refuse a read during recovery. A second reader does the same at the `recent` level, and each of its reads must also hold, on every Kafka partition, the highest id the broker had acknowledged to the producer before the read was sent; with `recent_read_interval = "1s"` the leader starts the checkpoint those reads wait for early, on requests forwarded from every node. A WebSocket subscription to the keyed view must stay open through each fault on another node, moves to another gateway after each round, resumes at its last progress epoch whenever a connection ends, and must fold to the reader's rows at every epoch both saw, including each resumed snapshot. After the input stops, every node must read every produced row over pgwire and HTTP, and in a `recent` read without a floor. Emulated S3 (SeaweedFS). |
| `cluster_conformance` view cases | Cluster (in-process, three nodes) | Each view case read at the default committed level on another node and subscribed before any input, compared with batch SQL. |
| `cluster::recovery_round_tests::committed` | Cluster (two processes) | Views restored on a survivor after a node is lost, seeded by a topology migration, and handed over by a draining node. |
