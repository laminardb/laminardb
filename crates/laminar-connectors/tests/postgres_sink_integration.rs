//! Integration tests for the PostgreSQL sink connector.
//!
//! These tests require Docker. They spin up a real PostgreSQL container via
//! `testcontainers` and verify that data written through [`PostgresSink`]
//! is observable with `SELECT` queries.
//!
//! Run with: `cargo test -p laminar-connectors --features postgres-sink --test postgres_sink_integration`

#![cfg(feature = "postgres-sink")]
#![cfg(not(target_os = "windows"))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    BinaryViewArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, TimestampMillisecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use testcontainers::runners::AsyncRunner;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::NoTls;

use laminar_connectors::config::{ConnectorConfig, ConnectorState};
use laminar_connectors::connector::SinkConnector;
use laminar_connectors::error::ConnectorError;
use laminar_connectors::postgres::{
    register_postgres_sink, PostgresSink, PostgresSinkConfig, WriteMode,
};
use laminar_connectors::registry::ConnectorRegistry;

// ── Helpers ─────────────────────────────────────────────────────────

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
    ]))
}

fn make_batch(ids: &[i64], names: &[&str], values: &[f64]) -> RecordBatch {
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Float64Array::from(values.to_vec())),
        ],
    )
    .expect("test batch")
}

fn sink_config(host: &str, port: u16, mode: WriteMode) -> PostgresSinkConfig {
    let mut cfg = PostgresSinkConfig::new(host, "postgres", "test_events");
    cfg.username = "postgres".into();
    cfg.password = "postgres".into();
    cfg.port = port;
    cfg.write_mode = mode;
    cfg.auto_create_table = true;
    cfg.ssl_mode = laminar_connectors::postgres::SslMode::Disable;
    if mode == WriteMode::Upsert {
        cfg.primary_key_columns = vec!["id".to_string()];
    }
    cfg
}

async fn connect(host: &str, port: u16) -> tokio_postgres::Client {
    let conn_str =
        format!("host={host} port={port} user=postgres password=postgres dbname=postgres");
    let (client, conn) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .expect("direct pg connect");
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            eprintln!("pg connection error: {e}");
        }
    });
    client
}

/// Starts a Postgres container and returns (host, port).
async fn start_pg() -> (testcontainers::ContainerAsync<Postgres>, String, u16) {
    let container = Postgres::default()
        .start()
        .await
        .expect("start postgres container");
    let host = container.get_host().await.expect("get host").to_string();
    let port = container.get_host_port_ipv4(5432).await.expect("get port");
    (container, host, port)
}

#[tokio::test]
async fn test_factory_schema_drives_ddl_and_duplicate_upsert_is_last_row_wins() {
    let (_container, host, port) = start_pg().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("sequence", DataType::Int64, false),
        Field::new("enabled", DataType::Boolean, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let mut config = ConnectorConfig::new("postgres-sink");
    config.set("hostname", host.as_str());
    config.set("port", port.to_string());
    config.set("database", "postgres");
    config.set("username", "postgres");
    config.set("password", "postgres");
    config.set("table.name", "factory_events");
    config.set("write.mode", "upsert");
    config.set("primary.key", "tenant, sequence");
    config.set("auto.create.table", "true");
    config.set("ssl.mode", "disable");
    config.set(
        "_arrow_schema",
        laminar_connectors::config::encode_arrow_schema_ipc(schema.as_ref()),
    );

    let registry = ConnectorRegistry::new();
    register_postgres_sink(&registry).unwrap();
    let mut sink = registry.create_sink(&config, None).unwrap();
    assert_eq!(sink.schema(), schema);
    sink.open(&config).await.expect("factory sink open");

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["acme", "beta", "acme"])),
            Arc::new(Int64Array::from(vec![7, 8, 7])),
            Arc::new(BooleanArray::from(vec![false, true, true])),
            Arc::new(StringArray::from(vec!["old", "other", "new"])),
        ],
    )
    .unwrap();
    sink.write_batch(&batch).await.expect("upsert batch");
    sink.flush().await.expect("upsert flush");

    let pg = connect(&host, port).await;
    let rows = pg
        .query(
            "SELECT tenant, sequence, enabled, payload \
             FROM public.factory_events ORDER BY tenant",
            &[],
        )
        .await
        .expect("select factory table");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, &str>(0), "acme");
    assert_eq!(rows[0].get::<_, i64>(1), 7);
    assert!(rows[0].get::<_, bool>(2));
    assert_eq!(rows[0].get::<_, &str>(3), "new");
    assert_eq!(rows[1].get::<_, &str>(0), "beta");

    sink.close().await.expect("close");
}

#[tokio::test]
async fn test_quoted_identifiers_uint64_and_negative_timestamp_upsert() {
    let (_container, host, port) = start_pg().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("select", DataType::UInt64, false),
        Field::new(
            "EventTime",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("_private", DataType::Utf8, false),
    ]));
    let mut config = PostgresSinkConfig::new(&host, "postgres", "Order\"Events");
    config.username = "postgres".into();
    config.password = "postgres".into();
    config.port = port;
    config.ssl_mode = laminar_connectors::postgres::SslMode::Disable;
    config.write_mode = WriteMode::Upsert;
    config.primary_key_columns = vec!["select".into()];
    config.auto_create_table = true;

    let mut sink = PostgresSink::new(schema.clone(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open quoted sink");
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![u64::try_from(i64::MAX).unwrap()])),
            Arc::new(TimestampMillisecondArray::from(vec![-1])),
            Arc::new(StringArray::from(vec!["kept"])),
        ],
    )
    .unwrap();
    sink.write_batch(&batch).await.expect("write quoted row");
    sink.flush().await.expect("flush quoted row");

    let pg = connect(&host, port).await;
    let row = pg
        .query_one(
            "SELECT \"select\", \"EventTime\", \"_private\" \
             FROM \"public\".\"Order\"\"Events\"",
            &[],
        )
        .await
        .expect("select quoted row");
    assert_eq!(row.get::<_, i64>(0), i64::MAX);
    let timestamp = row.get::<_, chrono::NaiveDateTime>(1).and_utc();
    assert_eq!(timestamp.timestamp(), -1);
    assert_eq!(timestamp.timestamp_subsec_nanos(), 999_000_000);
    assert_eq!(row.get::<_, &str>(2), "kept");

    sink.close().await.expect("close quoted sink");

    // COPY must use the same BIGINT contract rather than pgpq's native UInt64-to-NUMERIC mapping.
    let copy_schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::UInt64,
        false,
    )]));
    let mut copy_config = PostgresSinkConfig::new(&host, "postgres", "CopyUInt64");
    copy_config.username = "postgres".into();
    copy_config.password = "postgres".into();
    copy_config.port = port;
    copy_config.ssl_mode = laminar_connectors::postgres::SslMode::Disable;
    copy_config.auto_create_table = true;
    let mut copy_sink = PostgresSink::new(copy_schema.clone(), copy_config, None);
    copy_sink
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open UInt64 COPY sink");
    let copy_batch = RecordBatch::try_new(
        copy_schema,
        vec![Arc::new(UInt64Array::from(vec![
            u64::try_from(i64::MAX).unwrap()
        ]))],
    )
    .unwrap();
    copy_sink
        .write_batch(&copy_batch)
        .await
        .expect("write UInt64 COPY row");
    copy_sink.flush().await.expect("flush UInt64 COPY row");
    let copied = pg
        .query_one("SELECT \"value\" FROM \"public\".\"CopyUInt64\"", &[])
        .await
        .unwrap();
    assert_eq!(copied.get::<_, i64>(0), i64::MAX);
    copy_sink.close().await.expect("close UInt64 COPY sink");
}

// ── Append (COPY BINARY) tests ──────────────────────────────────────

#[tokio::test]
async fn test_append_flush_writes_data() {
    let (_container, host, port) = start_pg().await;

    let config = sink_config(&host, port, WriteMode::Append);
    let mut sink = PostgresSink::new(test_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    let batch = make_batch(&[1, 2, 3], &["alice", "bob", "carol"], &[1.0, 2.0, 3.0]);
    sink.write_batch(&batch).await.expect("write");
    sink.flush().await.expect("flush");

    // Verify data in PG.
    let pg = connect(&host, port).await;
    let rows = pg
        .query(
            "SELECT id, name, value FROM public.test_events ORDER BY id",
            &[],
        )
        .await
        .expect("select");

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    assert_eq!(rows[0].get::<_, &str>(1), "alice");
    assert_eq!(rows[1].get::<_, i64>(0), 2);
    assert_eq!(rows[2].get::<_, i64>(0), 3);
    assert!((rows[2].get::<_, f64>(2) - 3.0).abs() < f64::EPSILON);

    sink.close().await.expect("close");
}

#[tokio::test]
async fn test_append_multiple_flushes() {
    let (_container, host, port) = start_pg().await;

    let config = sink_config(&host, port, WriteMode::Append);
    let mut sink = PostgresSink::new(test_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    // Two separate flushes.
    sink.write_batch(&make_batch(&[1], &["a"], &[1.0]))
        .await
        .expect("write1");
    sink.flush().await.expect("flush1");

    sink.write_batch(&make_batch(&[2], &["b"], &[2.0]))
        .await
        .expect("write2");
    sink.flush().await.expect("flush2");

    let pg = connect(&host, port).await;
    let count: i64 = pg
        .query_one("SELECT COUNT(*) FROM public.test_events", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(count, 2);

    sink.close().await.expect("close");
}

// ── Upsert (UNNEST) tests ──────────────────────────────────────────

#[tokio::test]
async fn test_upsert_insert_and_update() {
    let (_container, host, port) = start_pg().await;

    let config = sink_config(&host, port, WriteMode::Upsert);
    let mut sink = PostgresSink::new(test_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    // Insert.
    sink.write_batch(&make_batch(&[1, 2], &["alice", "bob"], &[10.0, 20.0]))
        .await
        .expect("write");
    sink.flush().await.expect("flush");

    // Update id=1.
    sink.write_batch(&make_batch(&[1], &["alice_updated"], &[99.0]))
        .await
        .expect("write update");
    sink.flush().await.expect("flush update");

    let pg = connect(&host, port).await;
    let rows = pg
        .query(
            "SELECT name, value FROM public.test_events WHERE id = 1",
            &[],
        )
        .await
        .expect("select");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, &str>(0), "alice_updated");
    assert!((rows[0].get::<_, f64>(1) - 99.0).abs() < f64::EPSILON);

    // id=2 should be unchanged.
    let row2 = pg
        .query_one("SELECT name FROM public.test_events WHERE id = 2", &[])
        .await
        .expect("select id=2");
    assert_eq!(row2.get::<_, &str>(0), "bob");

    sink.close().await.expect("close");
}

#[tokio::test]
async fn test_generated_column_rejects_input_on_postgres_18() {
    let container = Postgres::default()
        .with_tag("18")
        .start()
        .await
        .expect("start postgres 18 container");
    let host = container.get_host().await.expect("get host").to_string();
    let port = container.get_host_port_ipv4(5432).await.expect("get port");
    let pg = connect(&host, port).await;
    pg.batch_execute(
        "CREATE TABLE public.test_events (id bigint NOT NULL, \
         computed bigint GENERATED ALWAYS AS (id * 2) STORED)",
    )
    .await
    .expect("create generated column");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("computed", DataType::Int64, true),
    ]));
    let mut sink = PostgresSink::new(schema, sink_config(&host, port, WriteMode::Append), None);
    let error = sink
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect_err("generated column cannot accept input");
    assert!(matches!(error, ConnectorError::SchemaMismatch(_)));
    assert!(error.to_string().contains("generated-column policy"));
}

// ── Auto-create table test ──────────────────────────────────────────

#[tokio::test]
async fn test_auto_create_table() {
    let (_container, host, port) = start_pg().await;

    // Verify table doesn't exist before open.
    let pg = connect(&host, port).await;
    let exists: bool = pg
        .query_one(
            "SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'test_events')",
            &[],
        )
        .await
        .expect("check")
        .get(0);
    assert!(!exists, "table should not exist yet");

    let config = sink_config(&host, port, WriteMode::Upsert);
    let mut sink = PostgresSink::new(test_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    // Table should now exist.
    let exists_after: bool = pg
        .query_one(
            "SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'test_events')",
            &[],
        )
        .await
        .expect("check after")
        .get(0);
    assert!(exists_after, "table should exist after open");

    sink.close().await.expect("close");
}

#[tokio::test]
async fn test_statement_timeout_is_applied_to_pool_connections() {
    let (_container, host, port) = start_pg().await;
    let mut config = sink_config(&host, port, WriteMode::Append);
    config.statement_timeout = Duration::from_secs(1);
    let mut sink = PostgresSink::new(test_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    let pg = connect(&host, port).await;
    pg.batch_execute(
        "CREATE FUNCTION slow_sink_insert() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(10); RETURN NEW; END $$; \
         CREATE TRIGGER slow_sink_insert BEFORE INSERT ON public.test_events \
         FOR EACH ROW EXECUTE FUNCTION slow_sink_insert()",
    )
    .await
    .expect("create slow trigger");

    sink.write_batch(&make_batch(&[1], &["slow"], &[1.0]))
        .await
        .expect("buffer slow row");
    let started = Instant::now();
    let error = sink
        .flush()
        .await
        .expect_err("server-side statement timeout must cancel COPY");
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "statement timeout was not applied: {error}"
    );
    assert_eq!(sink.state(), ConnectorState::Failed);
    let retry_error = sink.flush().await.expect_err("failed writer cannot retry");
    assert!(matches!(retry_error, ConnectorError::InvalidState { .. }));
    let close_error = sink
        .close()
        .await
        .expect_err("close reports writer failure");
    assert!(matches!(close_error, ConnectorError::InvalidState { .. }));
    assert_eq!(sink.state(), ConnectorState::Closed);
    assert_eq!(sink.buffered_rows(), 0);
    let count: i64 = pg
        .query_one("SELECT COUNT(*) FROM public.test_events", &[])
        .await
        .expect("timed-out transaction rolled back")
        .get(0);
    assert_eq!(count, 0);
}

// ── Changelog (upsert + delete) test ────────────────────────────────

#[tokio::test]
async fn test_changelog_upsert_and_delete() {
    changelog_upsert_and_delete(DataType::Utf8).await;
}

#[tokio::test]
async fn test_changelog_view_operations_upsert_and_delete() {
    changelog_upsert_and_delete(DataType::Utf8View).await;
}

async fn changelog_upsert_and_delete(operation_type: DataType) {
    let (_container, host, port) = start_pg().await;

    let changelog_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
        Field::new("_op", operation_type.clone(), false),
    ]));

    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.changelog_mode = true;
    let mut sink = PostgresSink::new(changelog_schema.clone(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    // Insert three rows, delete one.
    let batch = RecordBatch::try_new(
        changelog_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 2])),
            Arc::new(StringArray::from(vec!["alice", "bob", "carol", "bob"])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 2.0])),
            arrow_cast::cast(
                &StringArray::from(vec!["I", "I", "I", "D"]),
                &operation_type,
            )
            .unwrap(),
        ],
    )
    .expect("changelog batch");

    sink.write_batch(&batch).await.expect("write");
    sink.flush().await.expect("flush");

    let pg = connect(&host, port).await;
    let rows = pg
        .query("SELECT id, name FROM public.test_events ORDER BY id", &[])
        .await
        .expect("select");

    // id=2 was inserted then deleted → should not exist.
    // id=1 and id=3 remain.
    assert_eq!(rows.len(), 2, "expected 2 rows after delete");
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    assert_eq!(rows[1].get::<_, i64>(0), 3);

    sink.close().await.expect("close");
}

// ── At-least-once replay into a changelog target ───────────────────

/// A failed attempt wrote a row's insert; the replay after it flushes the insert and its delete
/// together. Netting the pair to nothing would leave the row behind; the delete must still apply.
#[tokio::test]
async fn test_changelog_replay_deletes_a_row_a_failed_attempt_wrote() {
    let (_container, host, port) = start_pg().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
        Field::new("__weight", DataType::Int64, false),
    ]));
    let batch = |weights: &[i64]| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![7; weights.len()])),
                Arc::new(StringArray::from(vec!["seven"; weights.len()])),
                Arc::new(Float64Array::from(vec![7.0; weights.len()])),
                Arc::new(Int64Array::from(weights.to_vec())),
            ],
        )
        .expect("weighted batch")
    };
    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.changelog_mode = true;

    let mut failed_attempt = PostgresSink::new(Arc::clone(&schema), config.clone(), None);
    failed_attempt
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");
    failed_attempt
        .write_batch(&batch(&[1]))
        .await
        .expect("write");
    failed_attempt.flush().await.expect("flush the insert");
    failed_attempt.close().await.expect("close");

    let mut replay = PostgresSink::new(Arc::clone(&schema), config, None);
    replay
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");
    replay.write_batch(&batch(&[1, -1])).await.expect("write");
    replay.flush().await.expect("flush the replay");
    replay.close().await.expect("close");

    let rows: i64 = connect(&host, port)
        .await
        .query_one("SELECT COUNT(*) FROM public.test_events", &[])
        .await
        .expect("count rows")
        .get(0);
    assert_eq!(rows, 0, "the replay left the row its delete retracts");
}

// ── A target shared by key across cluster nodes ────────────────────

/// A changelog target that several cluster nodes write by key refuses a unique constraint beyond
/// its key, even a deferrable one that a single writer defers; and its sessions end a transaction
/// left idle, so a frozen writer cannot hold row locks against its successor.
#[tokio::test]
async fn test_changelog_target_shared_by_key_refuses_other_unique_constraints() {
    let (_container, host, port) = start_pg().await;
    let pg = connect(&host, port).await;
    pg.batch_execute(
        "CREATE TABLE public.test_events (id BIGINT PRIMARY KEY, name TEXT, value DOUBLE PRECISION, \
         CONSTRAINT unique_name UNIQUE (name) DEFERRABLE)",
    )
    .await
    .expect("create target");
    let changelog_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
        Field::new("_op", DataType::Utf8, false),
    ]));
    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.changelog_mode = true;
    config.statement_timeout = Duration::from_secs(1);

    let mut one_writer = PostgresSink::new(Arc::clone(&changelog_schema), config.clone(), None);
    one_writer
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("one writer defers the constraint to commit");
    one_writer.close().await.expect("close");

    let mut shared = PostgresSink::new(Arc::clone(&changelog_schema), config.clone(), None);
    shared.share_destination_by_key(destination_writer(1));
    let unset = ConnectorConfig::new("postgres-sink");
    let refused = shared.check_destination(&unset).await;
    let error = shared
        .open(&unset)
        .await
        .expect_err("a constraint spanning keys was admitted on a shared target");
    let message = error.to_string();
    assert_eq!(refused.expect_err("the check passed").to_string(), message);
    assert!(
        message.contains("written by several cluster nodes") && message.contains("unique_name"),
        "{message}"
    );

    // Without the extra constraint, the shared writer's sessions carry the idle bound.
    pg.batch_execute(
        "ALTER TABLE public.test_events DROP CONSTRAINT unique_name; \
         CREATE TABLE public.session_bounds (bound TEXT); \
         CREATE FUNCTION record_session_bound() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO public.session_bounds \
         VALUES (current_setting('idle_in_transaction_session_timeout')); RETURN NEW; END $$; \
         CREATE TRIGGER record_session_bound BEFORE INSERT ON public.test_events \
         FOR EACH ROW EXECUTE FUNCTION record_session_bound()",
    )
    .await
    .expect("record the writer's session bound");
    let mut shared = PostgresSink::new(Arc::clone(&changelog_schema), config, None);
    shared.share_destination_by_key(destination_writer(1));
    shared
        .check_destination(&unset)
        .await
        .expect("check the shared target");
    shared
        .open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open shared writer");
    let batch = RecordBatch::try_new(
        changelog_schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["alice"])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(StringArray::from(vec!["I"])),
        ],
    )
    .expect("changelog batch");
    shared.write_batch(&batch).await.expect("write");
    shared.flush().await.expect("flush");
    shared.close().await.expect("close");
    let bounds: Vec<String> = pg
        .query("SELECT bound FROM public.session_bounds", &[])
        .await
        .expect("read session bounds")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(bounds, ["500ms"]);
}

// ── Arrow view types, which SQL string casts produce ────────────────

fn view_batch(
    schema: &SchemaRef,
    tags: &[&str],
    payloads: &[Option<&[u8]>],
    weights: Option<&[i64]>,
) -> RecordBatch {
    let mut columns: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(StringViewArray::from(tags.to_vec())),
        Arc::new(BinaryViewArray::from(payloads.to_vec())),
    ];
    if let Some(weights) = weights {
        columns.push(Arc::new(Int64Array::from(weights.to_vec())));
    }
    RecordBatch::try_new(Arc::clone(schema), columns).expect("view batch")
}

async fn tagged_payloads(
    pg: &tokio_postgres::Client,
    table: &str,
) -> Vec<(String, Option<Vec<u8>>)> {
    pg.query(
        &format!("SELECT tag, payload FROM public.{table} ORDER BY tag"),
        &[],
    )
    .await
    .expect("select view rows")
    .iter()
    .map(|row| (row.get(0), row.get(1)))
    .collect()
}

/// `Utf8View` and `BinaryView` columns are written by COPY in append mode and by UNNEST, keyed on
/// the view column, in upsert mode, deletes included.
#[tokio::test]
async fn test_view_typed_columns_are_written_by_copy_and_unnest() {
    let (_container, host, port) = start_pg().await;
    let pg = connect(&host, port).await;
    let append_schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Utf8View, false),
        Field::new("payload", DataType::BinaryView, true),
    ]));
    let mut config = sink_config(&host, port, WriteMode::Append);
    config.table_name = "view_append".into();
    let mut sink = PostgresSink::new(Arc::clone(&append_schema), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open append");
    let long = "a tag longer than the twelve bytes a view keeps inline";
    sink.write_batch(&view_batch(
        &append_schema,
        &["short", long],
        &[Some(b"\x00\x01".as_slice()), None],
        None,
    ))
    .await
    .expect("write append");
    sink.flush().await.expect("flush append");
    sink.close().await.expect("close append");
    assert_eq!(
        tagged_payloads(&pg, "view_append").await,
        [
            (long.to_owned(), None),
            ("short".to_owned(), Some(vec![0, 1])),
        ]
    );

    let upsert_schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Utf8View, false),
        Field::new("payload", DataType::BinaryView, true),
        Field::new("__weight", DataType::Int64, false),
    ]));
    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.table_name = "view_upsert".into();
    config.primary_key_columns = vec!["tag".into()];
    config.changelog_mode = true;
    let mut sink = PostgresSink::new(Arc::clone(&upsert_schema), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open upsert");
    sink.write_batch(&view_batch(
        &upsert_schema,
        &["kept", long],
        &[Some(b"old".as_slice()), Some(b"gone".as_slice())],
        Some(&[1, 1]),
    ))
    .await
    .expect("write inserts");
    sink.flush().await.expect("flush inserts");
    sink.write_batch(&view_batch(
        &upsert_schema,
        &["kept", "kept", long],
        &[
            Some(b"old".as_slice()),
            Some(b"new".as_slice()),
            Some(b"gone".as_slice()),
        ],
        Some(&[-1, 1, -1]),
    ))
    .await
    .expect("write update and delete");
    sink.flush().await.expect("flush update and delete");
    sink.close().await.expect("close upsert");
    assert_eq!(
        tagged_payloads(&pg, "view_upsert").await,
        [("kept".to_owned(), Some(b"new".to_vec()))]
    );
}

// ── Z-set changelog collapse (incremental MV → upsert) ──────────────

fn changelog_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
        Field::new("__weight", DataType::Int64, false),
    ]))
}

fn make_changelog(ids: &[i64], names: &[&str], values: &[f64], weights: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        changelog_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Float64Array::from(values.to_vec())),
            Arc::new(Int64Array::from(weights.to_vec())),
        ],
    )
    .expect("changelog batch")
}

/// A Z-set (`__weight`) changelog from an incremental MV is collapsed per primary key before the
/// UNNEST upsert: retract+insert nets to an update, and a key with only net-negative weight becomes
/// a DELETE. Without the collapse the raw changelog has no `_op` and fails the split.
#[tokio::test]
async fn test_upsert_collapses_zset_changelog() {
    let (_container, host, port) = start_pg().await;

    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.changelog_mode = true;
    let mut sink = PostgresSink::new(changelog_schema(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");

    // Epoch 1: three groups appear.
    sink.write_batch(&make_changelog(
        &[1, 2, 3],
        &["alice", "bob", "carol"],
        &[10.0, 20.0, 30.0],
        &[1, 1, 1],
    ))
    .await
    .expect("write epoch 1");
    sink.flush().await.expect("flush epoch 1");

    // Epoch 2: id=1 updates (retract 10, insert 15); id=3 is removed (retract only).
    sink.write_batch(&make_changelog(
        &[1, 1, 3],
        &["alice", "alice", "carol"],
        &[10.0, 15.0, 30.0],
        &[-1, 1, -1],
    ))
    .await
    .expect("write epoch 2");
    sink.flush().await.expect("flush epoch 2");

    let pg = connect(&host, port).await;
    let rows = pg
        .query("SELECT id, value FROM public.test_events ORDER BY id", &[])
        .await
        .expect("select");
    assert_eq!(
        rows.len(),
        2,
        "id=3 deleted, id=1 updated in place, id=2 kept"
    );
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    assert!(
        (rows[0].get::<_, f64>(1) - 15.0).abs() < f64::EPSILON,
        "id=1 collapsed to its latest value 15"
    );
    assert_eq!(rows[1].get::<_, i64>(0), 2);
    assert!((rows[1].get::<_, f64>(1) - 20.0).abs() < f64::EPSILON);

    sink.close().await.expect("close");
}

// ── Decimal ↔ NUMERIC ───────────────────────────────────────────────

fn decimal_array(
    values: &[Option<i128>],
    precision: u8,
    scale: i8,
) -> arrow_array::Decimal128Array {
    arrow_array::Decimal128Array::from(values.to_vec())
        .with_precision_and_scale(precision, scale)
        .unwrap()
}

async fn numeric_text(
    pg: &tokio_postgres::Client,
    column: &str,
    order: &str,
) -> Vec<Option<String>> {
    pg.query(
        &format!("SELECT {column}::text FROM public.test_events ORDER BY {order}"),
        &[],
    )
    .await
    .expect("select")
    .iter()
    .map(|row| row.get(0))
    .collect()
}

/// COPY BINARY carries pre-encoded NUMERIC values; zero digit groups next to the decimal point
/// (`1.00005`, `0.00001234`) must survive, as must sign, zero, null, and the full precision.
#[tokio::test]
async fn test_append_decimals_round_trip_exactly() {
    let (_container, host, port) = start_pg().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Decimal128(20, 8), true),
    ]));
    let mut sink = PostgresSink::new(
        schema.clone(),
        sink_config(&host, port, WriteMode::Append),
        None,
    );
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");
    let amounts = [
        Some(100_005_000),
        Some(1234),
        Some(-1_234_567_000_000),
        Some(0),
        Some(99_999_999_999_999_999_999),
        None,
    ];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((1..=6).collect::<Vec<i64>>())),
            Arc::new(decimal_array(&amounts, 20, 8)),
        ],
    )
    .unwrap();
    sink.write_batch(&batch).await.expect("write");
    sink.flush().await.expect("flush");

    let pg = connect(&host, port).await;
    let column = pg
        .query_one(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = 'public.test_events'::regclass AND attname = 'amount'",
            &[],
        )
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(column, "numeric(20,8)");
    assert_eq!(
        numeric_text(&pg, "amount", "id").await,
        [
            Some("1.00005000".to_string()),
            Some("0.00001234".to_string()),
            Some("-12345.67000000".to_string()),
            Some("0.00000000".to_string()),
            Some("999999999999.99999999".to_string()),
            None,
        ]
    );
    sink.close().await.expect("close");
}

/// UNNEST upserts and key-only deletes send decimals as exact text, including a decimal key.
#[tokio::test]
async fn test_changelog_decimal_key_upsert_and_delete() {
    let (_container, host, port) = start_pg().await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Decimal128(38, 4), false),
        Field::new("amount", DataType::Decimal128(10, 5), true),
        Field::new("_op", DataType::Utf8, false),
    ]));
    let mut config = sink_config(&host, port, WriteMode::Upsert);
    config.changelog_mode = true;
    let mut sink = PostgresSink::new(schema.clone(), config, None);
    sink.open(&ConnectorConfig::new("postgres-sink"))
        .await
        .expect("open");
    let batch = |ids: &[i128], amounts: &[Option<i128>], ops: &[&str]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(decimal_array(
                    &ids.iter().copied().map(Some).collect::<Vec<_>>(),
                    38,
                    4,
                )),
                Arc::new(decimal_array(amounts, 10, 5)),
                Arc::new(StringArray::from(ops.to_vec())),
            ],
        )
        .unwrap()
    };
    sink.write_batch(&batch(
        &[15_000, 20_001, 30_000],
        &[Some(100_005), Some(1), None],
        &["U", "U", "U"],
    ))
    .await
    .expect("write puts");
    sink.flush().await.expect("flush puts");
    sink.write_batch(&batch(&[20_001, 15_000], &[None, Some(-5)], &["D", "U"]))
        .await
        .expect("write delete and update");
    sink.flush().await.expect("flush delete and update");

    let pg = connect(&host, port).await;
    assert_eq!(
        numeric_text(&pg, "id", "id").await,
        [Some("1.5000".to_string()), Some("3.0000".to_string())]
    );
    assert_eq!(
        numeric_text(&pg, "amount", "id").await,
        [Some("-0.00005".to_string()), None]
    );
    sink.close().await.expect("close");
}

fn destination_writer(node_id: u64) -> laminar_connectors::connector::DestinationWriter {
    laminar_connectors::connector::DestinationWriter {
        sink_id: "orders".into(),
        process: laminar_core::checkpoint::CheckpointParticipant {
            node_id,
            boot_incarnation: uuid::Uuid::from_u128(u128::from(node_id)),
        },
    }
}
