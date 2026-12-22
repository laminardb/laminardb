//! Exactly-once windows over a MongoDB insert stream whose event time moves on while the
//! collection is quiet, across process kills. The parent inserts bursts of documents with ids
//! `0..` while a child process (this test binary, re-executed) writes each id to one Delta append
//! table and the one-second windows that count them to another. No insert follows a burst until
//! its last window has closed, so only the source's event-time floor, which follows the server's
//! cluster time, closes that window. The parent kills the child without warning twice per burst:
//! once the ids are committed and their last window is still open, so the next generation's floor
//! must close it, and again once that window is committed, when the committed resume token is one
//! the server gave for an empty read.
//!
//! One writer inserts the ids in order, so each window counts a run of consecutive ids. The first
//! table must hold every id once. The second must hold every window once, and the runs must
//! follow each other without a gap or an overlap from the first id the pipeline read to the last
//! one written. This is process-kill evidence only; it does not model power loss.
//!
//! Needs `docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait`. Tests skip when
//! MongoDB is unreachable unless `LAMINAR_REQUIRE_MONGODB_CDC=1`.

#![cfg(all(feature = "mongodb-cdc", feature = "delta-lake"))]

use std::ffi::OsStr;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use mongodb::bson::{doc, DateTime, Document};
use mongodb::{Collection, Database};

#[path = "common/delta_table.rs"]
mod delta_table;
#[path = "common/killed_pipeline.rs"]
// This test times its own kills.
#[allow(dead_code)]
mod killed_pipeline;
#[path = "common/mongodb.rs"]
// An insert stream needs neither images nor the three-member replica set.
#[allow(dead_code)]
mod mongodb_fixture;

use delta_table::query_table;
use killed_pipeline::{location, run_until_killed, ChildPipeline};
use mongodb_fixture::{mongo, unique, MONGO_URI};

const CHILD_DIR: &str = "LAMINAR_MONGODB_IDLE_DIR";
const CHILD_DATABASE: &str = "LAMINAR_MONGODB_IDLE_DATABASE";
const CHILD_EVENT_TIME: &str = "LAMINAR_MONGODB_IDLE_EVENT_TIME";
const BURSTS: u32 = 3;
const BURST: i64 = 20;
/// Between inserts.
const INSERT_INTERVAL: Duration = Duration::from_millis(10);
/// How often another collection changes, so the server's empty reads carry a new resume token.
const TICK: Duration = Duration::from_millis(100);
/// How long a generation may take to commit what it is waited for.
const COMMIT: Duration = Duration::from_secs(60);

/// Where a document's event time comes from.
#[derive(Clone, Copy, Debug)]
enum EventTime {
    /// The server's time of each insert, with `change.time.idle.advance`.
    Change,
    /// A field the writer sets, with `event.time.idle.column` and a declared lag.
    Document,
}

impl EventTime {
    fn name(self) -> &'static str {
        match self {
            Self::Change => "change",
            Self::Document => "document",
        }
    }

    fn statements(self, database: &str, dir: &Path) -> Vec<String> {
        let (column, options) = match self {
            Self::Change => (
                "changed_at",
                "'change.time.column' = 'changed_at', 'change.time.idle.advance' = 'true'",
            ),
            Self::Document => (
                "ts",
                "'event.time.idle.column' = 'ts', 'event.time.idle.max.lag.ms' = '1000'",
            ),
        };
        vec![
            format!(
                "CREATE SOURCE events (_id BIGINT NOT NULL, {column} TIMESTAMP NOT NULL, \
                 WATERMARK FOR {column} AS {column} - INTERVAL '100' MILLISECOND) \
                 FROM \"mongodb-cdc\" ('connection.uri' = '{MONGO_URI}', \
                 'database' = '{database}', 'collection' = 'events', 'output.mode' = 'insert', \
                 {options})"
            ),
            format!(
                "CREATE STREAM per_second AS SELECT tumble({column}, INTERVAL '1' SECOND) \
                 AS window_start, MIN(_id) AS first_id, MAX(_id) AS last_id, COUNT(*) AS n, \
                 SUM(_id) AS id_sum FROM events GROUP BY tumble({column}, INTERVAL '1' SECOND) \
                 EMIT ON WINDOW CLOSE"
            ),
            "CREATE STREAM forwarded AS SELECT _id FROM events".to_string(),
            append_sink("ids", "forwarded", &ids_table(dir)),
            append_sink("windows", "per_second", &windows_table(dir)),
        ]
    }
}

fn append_sink(name: &str, stream: &str, table: &Path) -> String {
    format!(
        "CREATE SINK {name} FROM {stream} INTO \"delta-lake\" ('table.path' = '{}', \
         'write.mode' = 'append', 'auto.create' = 'true')",
        location(table)
    )
}

fn ids_table(dir: &Path) -> PathBuf {
    dir.join("ids")
}

fn windows_table(dir: &Path) -> PathBuf {
    dir.join("windows")
}

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn idle_child_pipeline() {
    let (Some(dir), Ok(database), Ok(event_time)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_DATABASE),
        std::env::var(CHILD_EVENT_TIME),
    ) else {
        return;
    };
    let event_time = match event_time.as_str() {
        "change" => EventTime::Change,
        "document" => EventTime::Document,
        other => panic!("unknown event time {other}"),
    };
    run_until_killed(
        &dir.join("storage"),
        &event_time.statements(&database, &dir),
        laminar_db::DeliveryGuarantee::ExactlyOnce,
        None,
    )
    .await;
}

fn spawn_child(dir: &Path, database: &str, event_time: EventTime) -> ChildPipeline {
    ChildPipeline::spawn(
        "idle_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_DATABASE, OsStr::new(database)),
            (CHILD_EVENT_TIME, OsStr::new(event_time.name())),
        ],
    )
}

async fn insert(events: &Collection<Document>, id: i64) {
    events
        .insert_one(doc! { "_id": id, "ts": DateTime::now() })
        .await
        .expect("insert");
    tokio::time::sleep(INSERT_INTERVAL).await;
}

/// Change a document of another collection until aborted.
async fn tick(db: Database) {
    let ticks = db.collection::<Document>("ticks");
    loop {
        ticks
            .update_one(doc! { "_id": 0 }, doc! { "$inc": { "n": 1_i64 } })
            .upsert(true)
            .await
            .expect("tick");
        tokio::time::sleep(TICK).await;
    }
}

/// The second of the server's cluster time, which no resume token it has given is past.
async fn cluster_second(db: &Database) -> i64 {
    let reply = db.run_command(doc! { "ping": 1 }).await.expect("ping");
    let at = reply.get_timestamp("operationTime").expect("operationTime");
    i64::from(at.time)
}

/// The ids committed to the first table; each must be there once, without a gap.
async fn committed_ids(dir: &Path) -> Range<i64> {
    let batches = query_table(
        &ids_table(dir),
        "SELECT MIN(_id), MAX(_id), COUNT(*), COUNT(DISTINCT _id) FROM t HAVING COUNT(*) > 0",
    )
    .await;
    let Some(batch) = batches.iter().find(|batch| batch.num_rows() > 0) else {
        return 0..0;
    };
    let value = |index| batch.column(index).as_primitive::<Int64Type>().value(0);
    let (ids, rows, distinct) = (value(0)..value(1) + 1, value(2), value(3));
    assert!(
        rows == distinct && rows == ids.end - ids.start,
        "{rows} rows hold {distinct} of the ids {ids:?}"
    );
    ids
}

/// One committed row of the second table: a closed window and the ids it counted.
#[derive(Debug)]
struct ClosedWindow {
    /// In seconds; the window is one second long.
    start: i64,
    first_id: i64,
    last_id: i64,
    rows: i64,
    id_sum: i64,
}

/// The committed windows by start, then by first id.
async fn closed_windows(dir: &Path) -> Vec<ClosedWindow> {
    query_table(
        &windows_table(dir),
        "SELECT to_unixtime(window_start), first_id, last_id, n, id_sum FROM t ORDER BY 1, 2",
    )
    .await
    .iter()
    .flat_map(|batch| {
        let column = |index| batch.column(index).as_primitive::<Int64Type>().values();
        let [starts, first, last, rows, id_sums] = [0, 1, 2, 3, 4].map(column);
        (0..batch.num_rows()).map(|row| ClosedWindow {
            start: starts[row],
            first_id: first[row],
            last_id: last[row],
            rows: rows[row],
            id_sum: id_sums[row],
        })
    })
    .collect()
}

/// The ids `windows` counted; each window must be there once, and count a full run of ids that
/// starts where the previous window's ended. A stream cannot use `COUNT(DISTINCT)`, so the sum
/// catches a repeated id that makes up for a lost one in the row count.
fn counted_ids(windows: &[ClosedWindow]) -> Range<i64> {
    let first = windows.first().map_or(0, |window| window.first_id);
    let mut counted = first..first;
    let mut previous_start = i64::MIN;
    for window in windows {
        assert!(
            window.start > previous_start
                && window.first_id == counted.end
                && window.rows == window.last_id + 1 - window.first_id
                && 2 * window.id_sum == (window.first_id + window.last_id) * window.rows,
            "{window:?} does not follow the window at {previous_start}, which ended before id {}",
            counted.end
        );
        previous_start = window.start;
        counted.end = window.last_id + 1;
    }
    counted
}

/// Wait until `committed` returns ids up to `end`, while `child` runs.
async fn committed_up_to(
    child: &mut ChildPipeline,
    end: i64,
    committed: impl AsyncFn() -> Range<i64>,
) -> Range<i64> {
    let deadline = Instant::now() + COMMIT;
    loop {
        let ids = committed().await;
        if ids.end >= end {
            return ids;
        }
        child.assert_running();
        assert!(
            Instant::now() < deadline,
            "ids {ids:?} are committed, not all below {end}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Kill the child pipeline twice per burst, with the burst's last window open and then closed,
/// and require every insert in the ids once and in one window once.
async fn process_kills_count_every_insert_once(event_time: EventTime) {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let Some(client) = mongo(MONGO_URI).await else {
        return;
    };
    let database = unique(&format!("idle_{}", event_time.name()));
    let db = client.database(&database);
    db.create_collection("events").await.expect("create events");
    let events = db.collection::<Document>("events");
    let dir = tempfile::tempdir().expect("dir");
    let ids = async || committed_ids(dir.path()).await;
    let windows = async || counted_ids(&closed_windows(dir.path()).await);
    let ticker = tokio::spawn(tick(db.clone()));

    // The stream starts at the latest change, so the first committed id is the first it read.
    let spawn = || spawn_child(dir.path(), &database, event_time);
    let mut child = spawn();
    let mut written = 0;
    let started = Instant::now();
    while ids().await.is_empty() {
        child.assert_running();
        assert!(started.elapsed() < COMMIT, "the pipeline committed no id");
        insert(&events, written).await;
        written += 1;
    }
    let first = ids().await.start;

    let mut killed_with_an_open_window = 0;
    for _ in 0..BURSTS {
        for _ in 0..BURST {
            insert(&events, written).await;
            written += 1;
        }
        committed_up_to(&mut child, written, ids).await;
        child.kill();
        let killed_at = cluster_second(&db).await;
        child = spawn();
        committed_up_to(&mut child, written, windows).await;
        let last_window = closed_windows(dir.path()).await.pop().expect("a window");
        // A window missing from the table may be closed in a checkpoint whose sink has yet to
        // publish it. The killed generation saw no floor above `killed_at`, though, and the
        // watermark trails the floor, so up to the window's end no checkpoint holds it closed.
        if killed_at <= last_window.start + 1 {
            killed_with_an_open_window += 1;
        }
        child.kill();
        child = spawn();
    }
    insert(&events, written).await;
    written += 1;
    for committed in [
        committed_up_to(&mut child, written, ids).await,
        committed_up_to(&mut child, written, windows).await,
    ] {
        assert_eq!(committed, first..written);
    }
    drop(child);
    ticker.abort();
    let _ = db.drop().await;
    assert!(
        killed_with_an_open_window > 0,
        "no kill is known to have left its window open"
    );
    eprintln!(
        "exactly-once windows on {} time: {} kills, at least {killed_with_an_open_window} with an \
         open window, ids {first}..{written} counted once",
        event_time.name(),
        2 * BURSTS
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_count_every_insert_once_on_change_time() {
    process_kills_count_every_insert_once(EventTime::Change).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_count_every_insert_once_on_document_time() {
    process_kills_count_every_insert_once(EventTime::Document).await;
}
