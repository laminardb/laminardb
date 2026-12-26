//! Three-node soaks for MongoDB sources that copy their collection and then follow its change
//! stream, one node at a time each. Before any node starts a collection holds a seed large enough
//! that its copy spans several checkpoints. Once every source copies, at its committed snapshot
//! time, a writer inserts, updates and deletes documents, in the seeded range and above it.
//!
//! - `three_node_mongodb_changelog_copy_kill9_soak`: a `changelog` source feeds a keyed
//!   materialized view and, at least once, a PostgreSQL table that applies its changes by key.
//! - `three_node_mongodb_copy_delta_eo_kill9_soak`: a `changelog` and a `history` source read one
//!   collection exactly once, and an `insert` source a second one that takes the same inserts and
//!   deletes but no update, which that mode refuses. Each is forwarded to its own Delta table on S3,
//!   and the view reads the changelog.
//! - `three_node_sharded_mongodb_copy_delta_eo_kill9_soak`: the same over collections sharded by
//!   hashed `_id` and read through two mongos. A quarter of each moves to the other shard during the
//!   copy and after every kill, and each of the writer's transactions spans both shards. The writer
//!   starts after the snapshot times are chosen, so no copy holds a transaction that the change
//!   stream repeats; the connector's integration tests cover that.
//!
//! The first round kills the node copying the changelog once a cut inside its copy has committed,
//! and a survivor must continue that copy. After every copy has ended, the observed leader and each
//! follower are killed inside a checkpoint and rejoin (`kill_rejoin`). One more round freezes the
//! changelog's reader with `SIGSTOP` until a survivor reads it; resumed, the frozen node must exit
//! fenced.
//!
//! Every `$inc` makes a new version `(id, amount)` of a document, and ids are never reused, so an
//! exactly-once table may hold each version's row, and each id's deletion, at most once; every
//! round checks that. Once the writer stops, every node's committed read of the view must equal the
//! same aggregate over the collection, and the PostgreSQL table must equal the collection. Exactly
//! once, the changelog's weights must net to the collection, the history must hold every version of
//! every document without a gap, both must hold a row for every update and deletion MongoDB
//! reported, and the inserts must hold every id once.
//!
//! MongoDB serves a copy's reads only for `minSnapshotHistoryWindowInSeconds` (300 s by default),
//! so each copy, with the takeover inside it, must end within that window; the soak prints how old
//! each snapshot was when its copy ended, and fails if that is past the window.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc,delta-lake-s3,postgres-cdc,postgres-sink \
//!   --test cluster_soak mongodb_copy_source::three_node_mongodb_copy_delta_eo_kill9_soak \
//!   -- --ignored --exact --nocapture
//! ```
//!
//! It reads the shared `LAMINAR_SOAK_CHECKPOINT_URL`, `LAMINAR_SOAK_S3_*`,
//! `LAMINAR_SOAK_KEY_GROUPS`, `LAMINAR_SOAK_INTERVAL_MS`, `LAMINAR_SOAK_MAX_RECOVERY_MS` and
//! `LAMINAR_SOAK_DISCOVERY` knobs, plus `LAMINAR_SOAK_KILLS` (default 4), `LAMINAR_SOAK_SECONDS`
//! (steady phase after the rounds, default 30), `LAMINAR_SOAK_RPS` (documents per second the
//! writer inserts, default 400), `LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS` (default 300000), and the
//! replica set in `LAMINAR_SOAK_MONGODB_SOURCE_URI`, or for the sharded leg the cluster in
//! `LAMINAR_SOAK_MONGODB_SHARDED_URI`. The at-least-once leg writes to the
//! `LAMINAR_SOAK_POSTGRES_*` server of the PostgreSQL sink soak, the exactly-once legs to
//! `LAMINAR_SOAK_DELTA_BUCKET`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::TryStreamExt as _;
use mongodb::bson::{doc, Document};
use mongodb::ClientSession;

use super::bucket_view::{converged_reads, view_sql, Buckets, BUCKETS};
use super::delta_output::{query_table, DeltaOutput};
use super::kill_rejoin::{
    boot, cluster_nodes, kill_reader, kill_round, pause_reader, source_owners, source_reader,
    steady_phase, SoakSettings, CHECKPOINTS_COMPLETED,
};
use super::mongodb_source::{
    connect, create_with_images, move_chunk, shard_by_hashed_id, Deployment, SOURCE_DATABASE,
};
use super::multi_writer_sinks::postgres::Postgres;
use super::multi_writer_sinks::{block_on, Destination as _};
use super::temporal_pricing::Worker;
use super::{
    delta_append_sink_config, delta_soak_table_uri, env_u64, log_line_u64_field,
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    wait_until, DeltaSoakStorage, DurableCheckpointStatus, JoinDelivery, Node, ResolvedExecutable,
    NODES,
};

const COMMIT_INTERVAL: Duration = Duration::from_millis(500);
/// Updates and deletes above the seed touch the ids of this many most recent inserts.
const RECENT_INSERTS: i64 = 8;
const SEED_BATCH: usize = 5_000;
/// How long every copy may take, takeover included: MongoDB's default snapshot window.
const COPY_WINDOW: Duration = Duration::from_secs(300);
/// How long the outputs may take to hold the last changes after the view converged.
const OUTPUT_SETTLE: Duration = Duration::from_secs(120);

/// What each id's document holds, by id: its `amount`.
type Documents = BTreeMap<i64, i64>;

/// A source that copies the collection.
#[derive(Clone, Copy)]
struct CopyingSource {
    name: &'static str,
    output_mode: &'static str,
    /// What the name of its collection starts with; the run's id follows.
    collection: &'static str,
    /// The line that declares its key, where the mode needs one.
    primary_key: &'static str,
    /// What its forwarded stream selects of each row.
    columns: &'static str,
    /// Options and columns beyond the ones every source declares.
    declaration: &'static str,
}

const CHANGELOG: CopyingSource = CopyingSource {
    name: "changes",
    output_mode: "changelog",
    collection: "changed",
    primary_key: "primary_key = [\"_id\"]\n",
    // The replica's key may not be nullable, and only the document key is declared so.
    columns: "_id AS id, amount",
    declaration: r#""full.document.mode" = "required"
[[source.schema]]
name = "_id"
type = "BIGINT"
nullable = false
[[source.schema]]
name = "id"
type = "BIGINT"
nullable = true
[[source.schema]]
name = "amount"
type = "BIGINT"
nullable = true
[[source.schema]]
name = "__weight"
type = "BIGINT"
nullable = false
"#,
};

/// The document key is `{"_id": <id>}` in canonical Extended JSON, so its digits are the id. A
/// delete has no document, so its amount is null.
const HISTORY: CopyingSource = CopyingSource {
    name: "history",
    output_mode: "history",
    collection: "changed",
    primary_key: "",
    columns: r#"CAST(regexp_replace(document_key, '[^0-9]', '', 'g') AS BIGINT) AS id, CAST(regexp_replace(full_document, '^.*"amount":[^0-9]*([0-9]+).*', '\1') AS BIGINT) AS amount"#,
    declaration: "\"full.document.mode\" = \"required\"\n",
};

const INSERTS: CopyingSource = CopyingSource {
    name: "inserts",
    output_mode: "insert",
    collection: "inserted",
    primary_key: "",
    columns: "id, amount",
    declaration: r#"[[source.schema]]
name = "id"
type = "BIGINT"
nullable = true
[[source.schema]]
name = "amount"
type = "BIGINT"
nullable = true
"#,
};

impl CopyingSource {
    /// The collection the source reads in run `run`.
    fn collection(self, run: &str) -> String {
        format!("{}_{run}", self.collection)
    }

    /// The stream that forwards the source: a cluster sink may not read a source directly.
    fn forwarded(self) -> String {
        format!("{}_forwarded", self.name)
    }

    fn config(self, uri_variable: &str, run: &str) -> String {
        let Self {
            name,
            output_mode,
            primary_key,
            columns,
            declaration,
            ..
        } = self;
        format!(
            r#"
[[source]]
name = "{name}"
connector = "mongodb-cdc"
{primary_key}[source.properties]
"connection.uri" = "$${{{uri_variable}}}"
database = "{SOURCE_DATABASE}"
collection = "{collection}"
"output.mode" = "{output_mode}"
"snapshot.mode" = "initial"
"max.buffered.bytes" = "1048576"
{declaration}
[[pipeline]]
name = "{forwarded}"
sql = '''SELECT {columns} FROM {name}'''
"#,
            collection = self.collection(run),
            forwarded = self.forwarded(),
        )
    }

    /// The last line `node` logged on this source's copy reaching `progress`.
    fn copy_event(self, node: &Node, progress: &str) -> Option<String> {
        let reached = format!("MongoDB CDC initial copy {progress}");
        let mode = format!("output_mode={} ", self.output_mode);
        node.log_since(0)
            .lines()
            .rfind(|line| line.contains(&reached) && line.contains(&mode))
            .map(str::to_owned)
    }
}

/// Where the forwarded sources go.
enum Output {
    /// The changelog applied by key to a PostgreSQL table, at least once.
    Replica { postgres: Postgres, table: String },
    /// Each source appended to its own Delta table on S3, exactly once.
    Tables {
        storage: DeltaSoakStorage,
        changes: String,
        history: String,
        inserts: String,
    },
}

impl Output {
    fn create(delivery: JoinDelivery, run_id: &str) -> Self {
        match delivery {
            JoinDelivery::AtLeastOnce => {
                let postgres = Postgres::from_environment();
                let table = format!("copied_{}", run_id.replace('-', "_"));
                block_on(async {
                    postgres
                        .client()
                        .await
                        .batch_execute(&format!(
                            "CREATE TABLE {table} (id bigint PRIMARY KEY, amount bigint)"
                        ))
                        .await
                        .expect("create the replica table");
                });
                Self::Replica { postgres, table }
            }
            JoinDelivery::ExactlyOnce => {
                let uri = |source: CopyingSource| {
                    delta_soak_table_uri(run_id, &format!("mongodb-copy-{}", source.name))
                };
                Self::Tables {
                    storage: DeltaSoakStorage::from_environment(),
                    changes: uri(CHANGELOG),
                    history: uri(HISTORY),
                    inserts: uri(INSERTS),
                }
            }
        }
    }

    fn sources(&self) -> &'static [CopyingSource] {
        match self {
            Self::Replica { .. } => &[CHANGELOG],
            Self::Tables { .. } => &[CHANGELOG, HISTORY, INSERTS],
        }
    }

    fn sinks(&self) -> String {
        match self {
            Self::Replica { postgres, table } => format!(
                r#"
[[sink]]
name = "replica"
pipeline = "{}"
connector = "postgres-sink"
[sink.properties]
{}"#,
                CHANGELOG.forwarded(),
                postgres.changelog_sink_properties(table, "id")
            ),
            Self::Tables {
                storage,
                changes,
                history,
                inserts,
            } => [(CHANGELOG, changes), (HISTORY, history), (INSERTS, inserts)]
                .map(|(source, uri)| {
                    let sink = format!("{}_delta", source.name);
                    delta_append_sink_config(&sink, &source.forwarded(), uri, storage)
                })
                .concat(),
        }
    }

    /// Exactly once, require after round `round` that no table holds a version, a deletion or an
    /// inserted id twice. `ids` is read after the inserts, so it covers every id the scan saw.
    fn assert_committed_once(&self, round: &str, ids: &AtomicU64) {
        let Self::Tables {
            storage,
            changes,
            history,
            inserts,
        } = self
        else {
            return;
        };
        for (uri, version) in [(changes, "id, amount, __weight"), (history, "id, amount")] {
            let repeated: Vec<[i64; 2]> = block_on(query_table(
                uri,
                storage.options(),
                &format!(
                    "SELECT id, COUNT(*) FROM t GROUP BY {version} HAVING COUNT(*) > 1 LIMIT 8"
                ),
            ))
            .unwrap_or_else(|error| panic!("read {uri} after {round}: {error}"));
            assert!(
                repeated.is_empty(),
                "{uri} holds a row more than once after {round} (id, copies): {repeated:?}"
            );
        }
        let seen = DeltaOutput::new(inserts.clone(), "id", storage)
            .assert_round_once(round, || ids.load(Ordering::Acquire));
        eprintln!(
            "soak: no Delta table repeats a row after {round}; the inserts hold {} ids",
            seen.distinct
        );
    }

    /// Wait until the output holds `collection`, whose ids were taken from `0..ids` and then updated
    /// or deleted `revisions` times.
    fn converge(&self, collection: &Documents, ids: &AtomicU64, revisions: u64) {
        match self {
            Self::Replica { postgres, table } => {
                let mut replica = Documents::new();
                let applied = wait_until(OUTPUT_SETTLE, || {
                    replica = block_on(replica_documents(postgres, table));
                    &replica == collection
                });
                assert!(
                    applied,
                    "the replica never equalled the collection: {}",
                    difference(&replica, collection)
                );
            }
            Self::Tables {
                storage,
                changes,
                history,
                inserts,
            } => {
                converge_table(
                    storage,
                    changes,
                    "SELECT id, amount, SUM(__weight) FROM t GROUP BY id, amount \
                     HAVING SUM(__weight) <> 0",
                    collection,
                );
                converge_table(
                    storage,
                    history,
                    "SELECT id, MAX(amount), 1 FROM t GROUP BY id \
                     HAVING COUNT(amount) = COUNT(*)",
                    collection,
                );
                self.assert_committed_once("the writer stopped", ids);
                // A document's versions run without a gap from its insert to its last update.
                let gaps: Vec<[i64; 1]> = block_on(query_table(
                    history,
                    storage.options(),
                    "SELECT id FROM t GROUP BY id HAVING COUNT(amount) = 0 \
                     OR MIN(amount) <> id % 100 \
                     OR MAX(amount) - MIN(amount) + 1 <> COUNT(amount) LIMIT 8",
                ))
                .expect("read the history");
                assert!(
                    gaps.is_empty(),
                    "the history misses versions of documents {gaps:?}"
                );
                // Neither check above sees a change lost before its document was deleted.
                let ids = ids.load(Ordering::Acquire);
                for (uri, rows, expected) in [
                    (changes, "__weight < 0", revisions),
                    (history, "true", ids + revisions),
                ] {
                    let held: Vec<[i64; 1]> = block_on(query_table(
                        uri,
                        storage.options(),
                        &format!("SELECT COUNT(*) FROM t WHERE {rows}"),
                    ))
                    .unwrap_or_else(|error| panic!("count {uri}: {error}"));
                    assert_eq!(
                        held,
                        [[i64::try_from(expected).expect("a row count fits i64")]],
                        "{uri} must hold a row for each change ({rows})"
                    );
                }
                DeltaOutput::new(inserts.clone(), "id", storage).wait_for_each_once(
                    ids,
                    OUTPUT_SETTLE,
                    || {},
                );
            }
        }
    }
}

/// Wait until `sql` over the Delta table at `uri` returns each document of `collection` once, as
/// `(id, amount, 1)`.
fn converge_table(storage: &DeltaSoakStorage, uri: &str, sql: &str, collection: &Documents) {
    let mut last = Err("never read".to_owned());
    let converged = wait_until(OUTPUT_SETTLE, || {
        last = block_on(query_table::<3>(uri, storage.options(), sql));
        last.as_ref().is_ok_and(|rows| {
            rows.len() == collection.len()
                && rows
                    .iter()
                    .all(|[id, amount, count]| *count == 1 && collection.get(id) == Some(amount))
        })
    });
    assert!(converged, "{uri} never held the collection: {}", {
        let rows = last.unwrap_or_else(|error| panic!("read {uri}: {error}"));
        let held = rows.iter().map(|[id, amount, _]| (*id, *amount)).collect();
        difference(&held, collection)
    });
}

/// The first few documents `held` and `collection` disagree on.
fn difference(held: &Documents, collection: &Documents) -> String {
    let missing: Vec<_> = collection
        .iter()
        .filter(|(id, amount)| held.get(id) != Some(amount))
        .take(8)
        .collect();
    let extra: Vec<_> = held
        .iter()
        .filter(|(id, amount)| collection.get(id) != Some(amount))
        .take(8)
        .collect();
    format!(
        "{} documents held of {}, missing {missing:?}, extra {extra:?}",
        held.len(),
        collection.len()
    )
}

#[test]
#[ignore = "spawns 3 real laminardb processes with S3, a MongoDB replica set and PostgreSQL"]
fn three_node_mongodb_changelog_copy_kill9_soak() {
    soak(JoinDelivery::AtLeastOnce, Deployment::ReplicaSet);
}

#[test]
#[ignore = "spawns 3 real laminardb processes with S3, a MongoDB replica set and Delta sinks"]
fn three_node_mongodb_copy_delta_eo_kill9_soak() {
    soak(JoinDelivery::ExactlyOnce, Deployment::ReplicaSet);
}

#[test]
#[ignore = "spawns 3 real laminardb processes with S3, sharded MongoDB and Delta sinks"]
fn three_node_sharded_mongodb_copy_delta_eo_kill9_soak() {
    soak(JoinDelivery::ExactlyOnce, Deployment::ShardedCluster);
}

fn soak(delivery: JoinDelivery, deployment: Deployment) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(delivery);
    let uri_variable = deployment.uri_variable();
    let source_uri = std::env::var(uri_variable)
        .unwrap_or_else(|_| panic!("the MongoDB copy soak requires {uri_variable}"));
    let run_id = soak_run_id();
    let checkpoint_url =
        scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints");
    let run = run_id.replace('-', "_");
    let seed = i64::try_from(env_u64("LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS", 300_000))
        .expect("LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS fits i64");
    let output = Output::create(delivery, &run_id);
    let sources = output.sources();
    let changed = CHANGELOG.collection(&run);
    let inserted = matches!(output, Output::Tables { .. }).then(|| INSERTS.collection(&run));
    let collections: Vec<_> = std::iter::once(&changed).chain(&inserted).collect();
    for collection in &collections {
        block_on(create_and_seed(&source_uri, collection, deployment, seed));
    }
    let move_chunks = |shard| {
        if deployment == Deployment::ShardedCluster {
            for collection in &collections {
                block_on(move_chunk(&source_uri, collection, shard));
            }
        }
    };

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir: PathBuf = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: MongoDB copy node logs in {}", log_dir.display());
    let workload = sources
        .iter()
        .map(|source| source.config(uri_variable, &run))
        .chain([output.sinks()])
        .collect::<String>();
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &checkpoint_url,
        &view_sql(CHANGELOG.name),
        &workload,
    );

    let mut latest = boot(&mut nodes, &mut || {}, &settings, CHECKPOINTS_COMPLETED);
    // A copy starts once its snapshot time is committed, so every later write is a change after it.
    wait_for(
        "every source to start its copy",
        settings.recovery_ceiling,
        || {
            sources.iter().all(|source| {
                nodes
                    .iter()
                    .any(|node| source.copy_event(node, "started").is_some())
            })
        },
    );
    let ids = Arc::new(AtomicU64::new(seed.unsigned_abs()));
    let mut writer = spawn_writer(
        source_uri.clone(),
        changed.clone(),
        inserted.clone(),
        seed,
        settings.rps,
        Arc::clone(&ids),
    );
    let mut live = || writer.assert_running();
    move_chunks("sh1");
    latest = copier_kill_round(&mut nodes, &mut live, &settings, latest);
    output.assert_committed_once("the kill inside the copy", &ids);
    wait_for_copies(&nodes, &mut live, sources);
    let mut killed_followers = BTreeSet::new();
    for round in 0..settings.kills {
        (_, latest) = kill_round(
            &mut nodes,
            &mut live,
            round,
            &mut killed_followers,
            &settings,
            CHECKPOINTS_COMPLETED,
            latest,
        );
        output.assert_committed_once(&format!("round {round}"), &ids);
        move_chunks(if round % 2 == 0 { "sh2" } else { "sh1" });
    }
    let reader = source_reader(&nodes, CHANGELOG.name);
    latest = pause_reader(
        &mut nodes,
        &mut live,
        &settings,
        "the changelog",
        reader,
        |nodes| source_reader(nodes, CHANGELOG.name) != reader,
        latest,
    );
    steady_phase(
        &mut nodes,
        &mut live,
        settings.steady,
        CHECKPOINTS_COMPLETED,
    );
    let revisions = writer.stop();
    let written = ids.load(Ordering::Acquire);
    let documents = block_on(documents(&source_uri, &changed));
    let expected = buckets(&documents);
    let epoch = converged_reads(&mut nodes, &expected, &settings, latest);
    output.converge(&documents, &ids, revisions);
    // A killed node can rejoin before a survivor opens the other sources.
    let owners = source_owners(&nodes, CHANGELOG.name);
    eprintln!(
        "soak: MongoDB copy ({deployment:?}, {delivery:?}) across {NODES} nodes: {seed} seeded documents, ids \
         0..{written} written, every node read the {} buckets of {} documents at epoch {epoch} and \
         the output holds them; changelog owners={owners:?} kills={} (followers {killed_followers:?})",
        expected.len(),
        documents.len(),
        settings.kills
    );
    drop(nodes);
    if let Output::Replica { postgres, table } = &output {
        postgres.delete(table);
    }
    block_on(async {
        for collection in &collections {
            connect(&source_uri, collection)
                .await
                .drop()
                .await
                .expect("drop a copied collection");
        }
    });
}

/// Kill the node copying the changelog once a cut inside its copy has committed, require a survivor
/// to continue the copy from that cut, and rejoin the killed node. Returns the checkpoint the
/// cluster commits after it rejoined.
fn copier_kill_round(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    mut latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    // The checkpoint in flight may predate the first copied document; the next one does not.
    for _ in 0..2 {
        latest = wait_for_converged_durable_checkpoint(
            nodes,
            Instant::now() + settings.recovery_ceiling,
            "a committed cut inside the copy",
            Some(latest),
        );
    }
    let copier = source_reader(nodes, CHANGELOG.name);
    kill_reader(
        nodes,
        live,
        settings,
        "the collection it copies",
        copier,
        |nodes, live| {
            assert!(
                CHANGELOG.copy_event(&nodes[copier], "finished").is_none(),
                "the copy ended before the kill: raise LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS"
            );
            wait_for(
                "a survivor to continue the copy",
                settings.recovery_ceiling,
                || {
                    live();
                    nodes.iter().any(|node| {
                        node.id != copier
                            && CHANGELOG
                                .copy_event(node, "started")
                                .is_some_and(|event| event.contains("resumed=true"))
                    })
                },
            );
            eprintln!("soak: a survivor continues the copy in place of node {copier}");
        },
        latest,
    )
}

/// Wait until every source's copy has ended, and require its snapshot to be younger than
/// [`COPY_WINDOW`] by then.
fn wait_for_copies(nodes: &[Node], live: &mut dyn FnMut(), sources: &[CopyingSource]) {
    for source in sources {
        let mut finished = None;
        wait_for(
            &format!("source {} to end its copy", source.name),
            COPY_WINDOW,
            || {
                live();
                assert!(
                    !nodes
                        .iter()
                        .any(|node| node.log_since(0).contains("SnapshotTooOld")),
                    "a copy outlasted MongoDB's snapshot window: lower \
                     LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS"
                );
                finished = nodes
                    .iter()
                    .find_map(|node| source.copy_event(node, "finished"));
                finished.is_some()
            },
        );
        let finished = finished.expect("the wait returned an event");
        let age = log_line_u64_field(&finished, "snapshot_age_secs")
            .expect("the event names the snapshot's age");
        eprintln!(
            "soak: source {} ended its copy with its snapshot {age} s old",
            source.name
        );
        assert!(
            age < COPY_WINDOW.as_secs(),
            "source {}'s copy outlasted MongoDB's snapshot window: lower \
             LAMINAR_SOAK_MONGODB_SEED_DOCUMENTS",
            source.name
        );
    }
}

/// Create the collection and seed ids `0..seed`.
async fn create_and_seed(uri: &str, name: &str, deployment: Deployment, seed: i64) {
    create_with_images(uri, name).await;
    if deployment == Deployment::ShardedCluster {
        shard_by_hashed_id(uri, name).await;
    }
    let collection = connect(uri, name).await;
    for first in (0..seed).step_by(SEED_BATCH) {
        let last = seed.min(first + i64::try_from(SEED_BATCH).expect("batch fits i64"));
        collection
            .insert_many((first..last).map(document))
            // In order, a mongos would send each run of ids on one shard by itself.
            .ordered(false)
            .await
            .expect("seed a copied collection");
    }
}

/// Document `id` at its first version, 1 KiB wide.
fn document(id: i64) -> Document {
    doc! {"_id": id, "id": id, "amount": id % 100, "note": "x".repeat(1024)}
}

/// Every [`COMMIT_INTERVAL`], in one transaction, insert new ids above the seed, update every seventh
/// recent id, delete some even recent ones, and update a few seeded ids and delete one, wherever the
/// copy stands.
/// `inserted` takes the inserts and the deletes only. The ids written are `0..ids`, which covers an
/// insert before it is sent. Returns how many updates and deletions MongoDB made in `changed`.
fn spawn_writer(
    uri: String,
    changed: String,
    inserted: Option<String>,
    seed: i64,
    rps: u64,
    ids: Arc<AtomicU64>,
) -> Worker {
    let per_insert = (i64::try_from(rps).expect("rps fits i64") / 2).max(1);
    Worker::spawn("collection writer", move |stop| async move {
        let changed = connect(&uri, &changed).await;
        let database = changed.client().database(SOURCE_DATABASE);
        let inserted = inserted.map(|name| database.collection::<Document>(&name));
        let mut session = changed
            .client()
            .start_session()
            .await
            .expect("start the writer's session");
        let increment = doc! {"$inc": {"amount": 1_i64}};
        let mut next_id = seed;
        let mut revisions = 0;
        let mut round = 0_i64;
        while !stop.load(Ordering::Acquire) {
            tokio::time::sleep(COMMIT_INTERVAL).await;
            let recent = next_id - per_insert * RECENT_INSERTS;
            let seeded = (round * 7_919).rem_euclid(seed);
            ids.store((next_id + per_insert).unsigned_abs(), Ordering::Release);
            let new = || (next_id..next_id + per_insert).map(document);
            let dropped = doc! {"$or": [
                {"_id": {"$gte": recent, "$mod": [22, round % 11 * 2]}},
                {"_id": (round * 104_729).rem_euclid(seed)},
            ]};
            let write = async |session: &mut ClientSession| {
                changed.insert_many(new()).session(&mut *session).await?;
                let mut revised = 0;
                for updated in [
                    doc! {"_id": {"$gte": recent, "$mod": [7, round % 7]}},
                    doc! {"_id": {"$gte": seeded, "$lte": seeded + 20}},
                ] {
                    let update = changed.update_many(updated, increment.clone());
                    revised += update.session(&mut *session).await?.modified_count;
                }
                let delete = changed.delete_many(dropped.clone());
                revised += delete.session(&mut *session).await?.deleted_count;
                if let Some(inserted) = &inserted {
                    inserted.insert_many(new()).session(&mut *session).await?;
                    let delete = inserted.delete_many(dropped.clone());
                    delete.session(&mut *session).await?;
                }
                Ok(revised)
            };
            revisions += session
                .start_transaction()
                .and_run2(write)
                .await
                .unwrap_or_else(|error| panic!("writer round {round}: {error}"));
            next_id += per_insert;
            round += 1;
        }
        revisions
    })
}

async fn documents(uri: &str, name: &str) -> Documents {
    connect(uri, name)
        .await
        .find(doc! {})
        .projection(doc! {"amount": 1})
        .await
        .expect("read the collection")
        .map_ok(|document| {
            (
                document.get_i64("_id").expect("a document id"),
                document.get_i64("amount").expect("a document amount"),
            )
        })
        .try_collect()
        .await
        .expect("read the documents")
}

async fn replica_documents(postgres: &Postgres, table: &str) -> Documents {
    postgres
        .client()
        .await
        .query(&format!("SELECT id, amount FROM {table}"), &[])
        .await
        .expect("read the replica")
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The view's rows over the collection.
fn buckets(documents: &Documents) -> Buckets {
    let mut buckets = BTreeMap::<i64, [i64; 4]>::new();
    for (id, amount) in documents {
        let bucket = id % BUCKETS;
        let [_, n, total, peak] = buckets.entry(bucket).or_insert([bucket, 0, 0, i64::MIN]);
        *n += 1;
        *total += amount;
        *peak = (*peak).max(*amount);
    }
    buckets.into_values().collect()
}
