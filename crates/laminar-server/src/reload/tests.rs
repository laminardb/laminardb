use super::*;
use crate::config::*;

fn empty_config() -> ServerConfig {
    ServerConfig {
        server: ServerSection::default(),
        checkpoint: CheckpointSection::default(),
        supervision: Default::default(),
        sources: vec![],
        lookups: vec![],
        pipelines: vec![],
        sinks: vec![],
        process_functions: vec![],
        discovery: None,
        node_id: None,
        sql: None,
        ai: Default::default(),
        models: Default::default(),
    }
}

fn make_source(name: &str) -> SourceConfig {
    SourceConfig {
        name: name.to_string(),
        connector: "kafka".to_string(),
        format: Some("json".to_string()),
        properties: toml::Table::new(),
        schema: vec![],
        primary_key: vec![],
        watermark: None,
    }
}

fn make_pipeline(name: &str, sql: &str) -> PipelineConfig {
    PipelineConfig {
        name: name.to_string(),
        sql: sql.to_string(),
    }
}

fn make_sink(name: &str, pipeline: &str) -> SinkConfig {
    SinkConfig {
        name: name.to_string(),
        pipeline: pipeline.to_string(),
        connector: "kafka".to_string(),
        format: None,
        properties: toml::Table::new(),
    }
}

fn make_lookup(name: &str) -> LookupConfig {
    LookupConfig {
        name: name.to_string(),
        connector: "postgres".to_string(),
        strategy: LookupStrategy::Replicated,
        cache: LookupCacheConfig::default(),
        properties: toml::Table::new(),
        primary_key: vec![],
        schema: vec![],
    }
}

#[test]
fn commit_reloadable_config_replaces_only_live_sections() {
    let mut current = empty_config();
    current.sources.push(make_source("old_source"));
    current.lookups.push(make_lookup("old_lookup"));
    current
        .pipelines
        .push(make_pipeline("old_pipeline", "SELECT 1"));
    current.sinks.push(make_sink("old_sink", "old_pipeline"));
    current.server.bind = "127.0.0.1:8100".to_owned();
    current.server.console_token = Some(Secret::new("old-console-token"));
    current.checkpoint.url = "file:///old-checkpoints".to_owned();
    current.supervision.max_restarts = Some(3);
    current.sql = Some("CREATE SOURCE retained (id BIGINT)".to_owned());
    current.discovery = Some(DiscoverySection {
        strategy: "static".to_owned(),
        seeds: vec!["127.0.0.1:9000".to_owned()],
        gossip_port: 9_001,
        advertise_host: Some("127.0.0.1".to_owned()),
        failure_domain: Some("rack=old".to_owned()),
        placement_isolation_tier: 0,
        cluster_tls_cert: None,
        cluster_tls_key: None,
        cluster_tls_client_ca: None,
        cluster_tls_server_name: None,
    });
    current.node_id = Some("old-node".to_owned());
    current
        .ai
        .defaults
        .insert("classify".to_owned(), "old-model".to_owned());
    current.models.insert(
        "old-model".to_owned(),
        ModelConfig {
            kind: "local".to_owned(),
            task: TaskSpec::One("classify".to_owned()),
            provider: None,
            model: None,
            source: Some("file:///old-model".to_owned()),
        },
    );

    let retained_server = current.server.clone();
    let retained_checkpoint = current.checkpoint.clone();
    let retained_supervision = current.supervision.clone();
    let retained_sql = current.sql.clone();
    let retained_discovery = current.discovery.clone();
    let retained_node_id = current.node_id.clone();
    let retained_ai = current.ai.clone();
    let retained_models = current.models.clone();

    let mut new = current.clone();
    new.sources = vec![make_source("new_source")];
    new.lookups = vec![make_lookup("new_lookup")];
    new.pipelines = vec![make_pipeline("new_pipeline", "SELECT 2")];
    new.sinks = vec![make_sink("new_sink", "new_pipeline")];
    new.server.bind = "127.0.0.1:8200".to_owned();
    new.server.console_token = Some(Secret::new("new-console-token"));
    new.checkpoint.url = "file:///new-checkpoints".to_owned();
    new.supervision.max_restarts = Some(9);
    new.sql = Some("CREATE SOURCE replaced (id BIGINT)".to_owned());
    new.discovery.as_mut().unwrap().strategy = "gossip".to_owned();
    new.node_id = Some("new-node".to_owned());
    new.ai.defaults.clear();
    new.models.clear();

    commit_reloadable_config(&mut current, new);

    assert_eq!(current.sources, vec![make_source("new_source")]);
    assert_eq!(current.lookups, vec![make_lookup("new_lookup")]);
    assert_eq!(
        current.pipelines,
        vec![make_pipeline("new_pipeline", "SELECT 2")]
    );
    assert_eq!(current.sinks, vec![make_sink("new_sink", "new_pipeline")]);
    assert_eq!(current.server, retained_server);
    assert_eq!(
        current.server.console_token.as_ref().unwrap().expose(),
        "old-console-token"
    );
    assert_eq!(current.checkpoint, retained_checkpoint);
    assert_eq!(current.supervision, retained_supervision);
    assert_eq!(current.sql, retained_sql);
    assert_eq!(current.discovery, retained_discovery);
    assert_eq!(current.node_id, retained_node_id);
    assert_eq!(current.ai, retained_ai);
    assert_eq!(current.models, retained_models);
}

// -- diff_configs tests --

#[test]
fn test_diff_empty_configs() {
    let old = empty_config();
    let new = empty_config();
    let diff = diff_configs(&old, &new);
    assert!(diff.is_empty());
    assert!(diff.warnings.is_empty());
}

#[test]
fn test_diff_identical_configs() {
    let mut old = empty_config();
    old.sources.push(make_source("s1"));
    old.pipelines.push(make_pipeline("p1", "SELECT 1"));
    let new = old.clone();
    let diff = diff_configs(&old, &new);
    assert!(diff.is_empty());
}

#[test]
fn test_diff_source_added() {
    let old = empty_config();
    let mut new = empty_config();
    new.sources.push(make_source("new_src"));
    let diff = diff_configs(&old, &new);
    assert_eq!(diff.sources_added.len(), 1);
    assert_eq!(diff.sources_added[0].name, "new_src");
    assert!(diff.sources_removed.is_empty());
    assert!(diff.sources_changed.is_empty());
}

#[test]
fn test_diff_source_removed() {
    let mut old = empty_config();
    old.sources.push(make_source("old_src"));
    let new = empty_config();
    let diff = diff_configs(&old, &new);
    assert!(diff.sources_added.is_empty());
    assert_eq!(diff.sources_removed.len(), 1);
    assert_eq!(diff.sources_removed[0].name, "old_src");
}

#[test]
fn test_diff_source_changed() {
    let mut old = empty_config();
    old.sources.push(make_source("s1"));
    let mut new = empty_config();
    let mut changed = make_source("s1");
    changed.format = Some("avro".to_string());
    new.sources.push(changed);
    let diff = diff_configs(&old, &new);
    assert!(diff.sources_added.is_empty());
    assert!(diff.sources_removed.is_empty());
    assert_eq!(diff.sources_changed.len(), 1);
    assert_eq!(diff.sources_changed[0].format.as_deref(), Some("avro"));
}

#[test]
fn test_diff_pipeline_sql_changed() {
    let mut old = empty_config();
    old.pipelines.push(make_pipeline("p1", "SELECT 1"));
    let mut new = empty_config();
    new.pipelines.push(make_pipeline("p1", "SELECT 2"));
    let diff = diff_configs(&old, &new);
    assert_eq!(diff.pipelines_changed.len(), 1);
    assert_eq!(diff.pipelines_changed[0].sql, "SELECT 2");
}

#[test]
fn test_diff_sink_changed() {
    let mut old = empty_config();
    old.sinks.push(make_sink("out", "p1"));
    let mut new = empty_config();
    let mut changed = make_sink("out", "p1");
    changed.properties.insert(
        "topic".to_string(),
        toml::Value::String("new-topic".to_string()),
    );
    new.sinks.push(changed);
    let diff = diff_configs(&old, &new);
    assert_eq!(diff.sinks_changed.len(), 1);
}

#[test]
fn test_diff_lookup_changed() {
    let mut old = empty_config();
    old.lookups.push(make_lookup("lk1"));
    let mut new = empty_config();
    let mut changed = make_lookup("lk1");
    changed.strategy = LookupStrategy::OnDemand;
    new.lookups.push(changed);
    let diff = diff_configs(&old, &new);
    assert_eq!(diff.lookups_changed.len(), 1);
}

#[test]
fn test_diff_non_reloadable_warnings() {
    let old = empty_config();
    let mut new = empty_config();
    new.server.bind = "0.0.0.0:9999".to_string();
    new.checkpoint.url = "file:///data/checkpoints".to_owned();
    new.ai
        .defaults
        .insert("classify".to_string(), "m".to_string());
    let diff = diff_configs(&old, &new);
    assert!(diff.is_empty()); // no reloadable changes
    assert!(diff.warnings.iter().any(|w| w.contains("[server]")));
    assert!(diff.warnings.iter().any(|w| w.contains("[checkpoint]")));
    assert!(diff.warnings.iter().any(|w| w.contains("[ai]")));
}

#[test]
fn test_diff_multiple_sections_changed() {
    let old = empty_config();
    let mut new = empty_config();
    new.sources.push(make_source("s1"));
    new.pipelines.push(make_pipeline("p1", "SELECT 1"));
    new.sinks.push(make_sink("out", "p1"));
    let diff = diff_configs(&old, &new);
    assert_eq!(diff.sources_added.len(), 1);
    assert_eq!(diff.pipelines_added.len(), 1);
    assert_eq!(diff.sinks_added.len(), 1);
    assert!(!diff.is_empty());
}

#[test]
fn test_is_empty_on_default() {
    let diff = ConfigDiff::default();
    assert!(diff.is_empty());
}

// -- ReloadGuard tests --

#[test]
fn test_guard_acquire_release() {
    let guard = ReloadGuard::new();
    {
        let handle = guard.try_acquire();
        assert!(handle.is_some());
        // While held, second acquire fails
        assert!(guard.try_acquire().is_none());
    }
    // After drop, can acquire again
    assert!(guard.try_acquire().is_some());
}

#[test]
fn test_guard_concurrent_reject() {
    let guard = ReloadGuard::new();
    let _handle = guard.try_acquire().unwrap();
    assert!(guard.try_acquire().is_none());
    assert!(guard.try_acquire().is_none());
}

#[test]
fn test_guard_raii_drop() {
    let guard = ReloadGuard::new();
    let handle = guard.try_acquire().unwrap();
    drop(handle);
    let handle2 = guard.try_acquire();
    assert!(handle2.is_some());
}

// -- apply_reload tests (using real LaminarDB) --

#[tokio::test]
async fn test_apply_add_source() {
    let db = LaminarDB::open().unwrap();
    let mut diff = ConfigDiff::default();
    diff.sources_added.push(SourceConfig {
        name: "test_src".to_string(),
        connector: "kafka".to_string(),
        format: Some("json".to_string()),
        properties: toml::Table::new(),
        schema: vec![ColumnDef {
            name: "id".to_string(),
            data_type: "BIGINT".to_string(),
            nullable: false,
        }],
        primary_key: vec![],
        watermark: None,
    });
    let result = apply_reload(&db, &diff).await;
    // Connector may not be available in test builds; verify the op was attempted
    let total = result.applied.len() + result.failed.len();
    assert_eq!(total, 1, "expected exactly one create operation");
    if result.success {
        assert_eq!(result.applied[0].action, "create");
        assert_eq!(result.applied[0].name, "test_src");
    } else {
        assert_eq!(result.failed[0].action, "create");
        assert_eq!(result.failed[0].name, "test_src");
    }
}

#[tokio::test]
async fn test_apply_remove_source() {
    let db = LaminarDB::open().unwrap();
    // First create the source
    db.execute("CREATE SOURCE rm_src (id BIGINT)")
        .await
        .unwrap();

    let mut diff = ConfigDiff::default();
    diff.sources_removed.push(make_source("rm_src"));
    let result = apply_reload(&db, &diff).await;
    assert!(result.success);
    assert_eq!(result.applied.len(), 1);
    assert_eq!(result.applied[0].action, "drop");
}

#[tokio::test]
async fn test_apply_change_pipeline() {
    let db = LaminarDB::open().unwrap();
    // Create source and initial pipeline
    db.execute("CREATE SOURCE cp_src (id BIGINT, val DOUBLE)")
        .await
        .unwrap();
    db.execute("CREATE STREAM cp_pipe AS SELECT id, val FROM cp_src")
        .await
        .unwrap();

    // Change pipeline SQL
    let mut diff = ConfigDiff::default();
    diff.pipelines_changed
        .push(make_pipeline("cp_pipe", "SELECT id FROM cp_src"));
    let result = apply_reload(&db, &diff).await;
    assert!(result.success);
    // Should have 2 ops: drop + create
    assert_eq!(result.applied.len(), 2);
}

#[tokio::test]
async fn test_apply_ordered_removal() {
    let db = LaminarDB::open().unwrap();
    // Create a full pipeline chain: source → pipeline → sink
    db.execute("CREATE SOURCE ord_src (id BIGINT)")
        .await
        .unwrap();
    db.execute("CREATE STREAM ord_pipe AS SELECT id FROM ord_src")
        .await
        .unwrap();

    // Remove all in one diff — should respect dependency order
    let mut diff = ConfigDiff::default();
    diff.sources_removed.push(make_source("ord_src"));
    diff.pipelines_removed
        .push(make_pipeline("ord_pipe", "SELECT id FROM ord_src"));

    let result = apply_reload(&db, &diff).await;
    assert!(result.success);
    // Pipeline should be dropped before source
    let drop_names: Vec<&str> = result
        .applied
        .iter()
        .filter(|op| op.action == "drop")
        .map(|op| op.name.as_str())
        .collect();
    let pipe_idx = drop_names.iter().position(|n| *n == "ord_pipe");
    let src_idx = drop_names.iter().position(|n| *n == "ord_src");
    assert!(pipe_idx < src_idx, "pipeline must be dropped before source");
}

#[tokio::test]
async fn test_apply_empty_diff() {
    let db = LaminarDB::open().unwrap();
    let diff = ConfigDiff::default();
    let result = apply_reload(&db, &diff).await;
    assert!(result.success);
    assert!(result.applied.is_empty());
    assert!(result.failed.is_empty());
}

#[tokio::test]
async fn test_apply_warnings_passed_through() {
    let db = LaminarDB::open().unwrap();
    let mut diff = ConfigDiff::default();
    diff.warnings
        .push("[server] section changed — requires restart".to_string());
    let result = apply_reload(&db, &diff).await;
    assert!(result.success);
    assert_eq!(result.warnings.len(), 1);
    assert!(result.warnings[0].contains("[server]"));
}

#[tokio::test]
async fn process_functions_wait_for_a_restart_without_a_topology_catalog() {
    let old = empty_config();
    let mut added = old.clone();
    added.process_functions = toml::from_str::<ServerConfig>(
        r#"
[[process_function]]
source = "events"
output = "activity"
source_sql = "CREATE SOURCE events (id BIGINT)"
manifest = "manifest.json"
handler_file = "handler.py"
"#,
    )
    .unwrap()
    .process_functions;
    let mut changed = added.clone();
    changed.process_functions[0].max_in_flight = 1;

    for (from, to, expected) in [
        (&old, &added, "sections added or removed"),
        (&added, &old, "sections added or removed"),
        (&added, &changed, "section of output 'activity' changed"),
    ] {
        let current = parking_lot::RwLock::new(from.clone());
        let AppliedReload { result, status } =
            reload_to(&LaminarDB::open().unwrap(), &current, to).await;
        assert_eq!(status, ReloadStatus::Applied);
        let [warning] = result.warnings.as_slice() else {
            panic!("{:?}", result.warnings);
        };
        assert!(
            warning.contains(expected) && warning.contains("requires restart"),
            "{warning}"
        );
        assert_eq!(*current.read(), *from);
    }
}

const GENERATED: &str = "CREATE SOURCE gen FROM GENERATOR ('rows.per.second' = '1000')";
const SPARE: &str = "CREATE SOURCE spare FROM GENERATOR ('rows.per.second' = '1000')";
const TOTALS: &str = "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen";
const PEAK: &str = "CREATE MATERIALIZED VIEW peak AS SELECT MAX(seq) AS highest FROM gen";

fn sql_config(definitions: &[&str]) -> ServerConfig {
    ServerConfig {
        sql: Some(definitions.join(";\n")),
        ..empty_config()
    }
}

/// A running database that has committed a checkpoint of `config`'s definitions.
async fn running_checkpointed(storage: &std::path::Path, config: &ServerConfig) -> Arc<LaminarDB> {
    let db = LaminarDB::builder()
        .storage_dir(storage)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .register_connector(register_empty_snapshot)
        .build()
        .await
        .unwrap();
    db.execute(config.sql.as_deref().unwrap()).await.unwrap();
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    db
}

async fn reload_to(
    db: &Arc<LaminarDB>,
    current: &parking_lot::RwLock<ServerConfig>,
    new: &ServerConfig,
) -> AppliedReload {
    let diff = diff_configs(&current.read(), new);
    apply_config_reload(
        db,
        current,
        new.clone(),
        &diff,
        #[cfg(feature = "process-remote")]
        None,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpointed_reload_is_one_migration_including_sql() {
    let storage = tempfile::tempdir().unwrap();
    let original = sql_config(&[GENERATED, SPARE, TOTALS]);
    let db = running_checkpointed(storage.path(), &original).await;
    let current = parking_lot::RwLock::new(original);

    let reloaded = sql_config(&[GENERATED, TOTALS, PEAK]);
    let AppliedReload { result, status } = reload_to(&db, &current, &reloaded).await;
    assert_eq!(status, ReloadStatus::Applied, "{:?}", result.failed);
    let receipt = result
        .topology_migration
        .as_ref()
        .expect("the reload migrated");
    assert_eq!(receipt.phase, laminar_db::TopologyMigrationPhase::Active);
    assert_eq!(
        applied(&result),
        [
            ("create", "materialized view", "peak"),
            ("drop", "source", "spare")
        ]
    );
    assert!(result.warnings.is_empty(), "{:?}", result.warnings);
    assert_eq!(*current.read(), reloaded, "the sql field is committed");
    assert!(db.checkpoint().await.unwrap().success);
    db.execute("SELECT highest FROM peak").await.unwrap();
    db.shutdown().await.unwrap();
}

/// A `[[lookup]]` connector whose snapshot loads no rows.
const EMPTY_SNAPSHOT: &str = "empty-snapshot";

/// A replicated lookup table resolves its fields through a lookup factory and loads through its
/// table source.
struct LoadedWhole;

#[async_trait::async_trait]
impl laminar_connectors::registry::LookupSourceFactory for LoadedWhole {
    async fn build(
        &self,
        _config: laminar_connectors::config::ConnectorConfig,
        _declared_schema: Option<arrow_schema::SchemaRef>,
    ) -> Result<
        std::sync::Arc<dyn laminar_core::lookup::source::LookupSourceDyn>,
        laminar_connectors::error::ConnectorError,
    > {
        Err(
            laminar_connectors::error::ConnectorError::ConfigurationError(
                "an empty-snapshot table loads whole".into(),
            ),
        )
    }
}

fn register_empty_snapshot(
    registry: &laminar_connectors::registry::ConnectorRegistry,
) -> Result<(), laminar_connectors::error::ConnectorError> {
    let info = laminar_connectors::config::ConnectorInfo {
        schema_capabilities: laminar_connectors::schema::resolution::SchemaCapabilities::declared(
            false,
        ),
        name: EMPTY_SNAPSHOT.into(),
        display_name: EMPTY_SNAPSHOT.into(),
        version: "1".into(),
        is_source: true,
        is_sink: false,
        config_keys: Vec::new(),
    };
    registry.register_table_source(
        EMPTY_SNAPSHOT,
        info.clone(),
        std::sync::Arc::new(|_, _| {
            Ok(Box::new(
                laminar_connectors::reference::MockReferenceTableSource::empty(),
            ))
        }),
    )?;
    registry.register_lookup_source(EMPTY_SNAPSHOT, info, std::sync::Arc::new(LoadedWhole))
}

fn lookup_from(name: &str, connector: &str) -> LookupConfig {
    let column = |name: &str| ColumnDef {
        name: name.into(),
        data_type: "BIGINT".into(),
        nullable: false,
    };
    LookupConfig {
        connector: connector.into(),
        primary_key: vec!["k".into()],
        schema: vec![column("k"), column("rate")],
        ..make_lookup(name)
    }
}

fn applied(result: &ReloadResult) -> Vec<(&str, &str, &str)> {
    result
        .applied
        .iter()
        .map(|op| {
            (
                op.action.as_str(),
                op.object_type.as_str(),
                op.name.as_str(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpointed_reload_adds_and_drops_lookup_tables() {
    let storage = tempfile::tempdir().unwrap();
    let original = sql_config(&[GENERATED, TOTALS]);
    let db = running_checkpointed(storage.path(), &original).await;
    let current = parking_lot::RwLock::new(original.clone());

    let with_lookup = ServerConfig {
        lookups: vec![lookup_from("rates", EMPTY_SNAPSHOT)],
        ..original.clone()
    };
    for (reloaded, change) in [(&with_lookup, "create"), (&original, "drop")] {
        let AppliedReload { result, status } = reload_to(&db, &current, reloaded).await;
        assert_eq!(status, ReloadStatus::Applied, "{:?}", result.failed);
        assert!(result.topology_migration.is_some(), "{result:?}");
        assert_eq!(applied(&result), [(change, "lookup table", "rates")]);
        assert_eq!(*current.read(), *reloaded);
        assert!(db.checkpoint().await.unwrap().success);
    }

    let with_static = ServerConfig {
        lookups: vec![lookup_from("fixed", "static")],
        ..original.clone()
    };
    let AppliedReload { result, status } = reload_to(&db, &current, &with_static).await;
    assert_eq!(status, ReloadStatus::Refused);
    assert!(
        result.failed[0]
            .error
            .contains("leaves the pipeline unchanged"),
        "{:?}",
        result.failed
    );
    assert_eq!(*current.read(), original);
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trailing_line_comment_ends_only_its_definition() {
    let storage = tempfile::tempdir().unwrap();
    let original = sql_config(&[GENERATED, TOTALS]);
    let db = running_checkpointed(storage.path(), &original).await;
    let current = parking_lot::RwLock::new(original.clone());

    let reloaded = ServerConfig {
        pipelines: vec![PipelineConfig {
            name: "doubled".into(),
            sql: "SELECT seq * 2 AS twice FROM gen -- every row".into(),
        }],
        ..original
    };
    let AppliedReload { result, status } = reload_to(&db, &current, &reloaded).await;
    assert_eq!(status, ReloadStatus::Applied, "{:?}", result.failed);
    let created = result
        .applied
        .iter()
        .map(|op| (op.action.as_str(), op.name.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(created, [("create", "doubled")]);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_reload_applies_and_commits_nothing() {
    let storage = tempfile::tempdir().unwrap();
    let original = sql_config(&[GENERATED, SPARE, TOTALS]);
    let db = running_checkpointed(storage.path(), &original).await;
    let current = parking_lot::RwLock::new(original.clone());

    let mut reloaded = sql_config(&[
        GENERATED,
        "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen WHERE seq >= 0",
    ]);
    reloaded.sources.push(make_source("added"));
    let AppliedReload { result, status } = reload_to(&db, &current, &reloaded).await;
    assert_eq!(status, ReloadStatus::Refused);
    assert!(result.applied.is_empty());
    assert!(
        result.failed[0]
            .error
            .contains("'totals' differs from the running definition"),
        "{:?}",
        result.failed
    );
    assert_eq!(*current.read(), original);
    assert!(
        db.checkpoint().await.unwrap().success,
        "the pipeline still runs"
    );
    db.execute("SELECT * FROM spare").await.unwrap();
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_uncheckpointed_reload_applies_statements_and_leaves_sql_for_a_restart() {
    let db = LaminarDB::open().unwrap();
    db.execute("CREATE SOURCE events (id BIGINT)")
        .await
        .unwrap();
    let current = parking_lot::RwLock::new(empty_config());
    let mut reloaded = sql_config(&[GENERATED]);
    reloaded
        .pipelines
        .push(make_pipeline("ids", "SELECT id FROM events"));

    let AppliedReload { result, status } = reload_to(&db, &current, &reloaded).await;
    assert_eq!(status, ReloadStatus::Applied, "{:?}", result.failed);
    assert!(result.topology_migration.is_none());
    assert!(result
        .warnings
        .iter()
        .any(|warning| warning.contains("sql field changed")));
    let current = current.read();
    assert_eq!(current.pipelines, reloaded.pipelines);
    assert_eq!(current.sql, None, "the sql field waits for a restart");
}
