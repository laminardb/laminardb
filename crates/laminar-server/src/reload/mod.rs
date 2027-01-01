//! Hot-reload: config diff engine and incremental DDL application.
//!
//! On a checkpointed single-node database whose checkpoint has committed, the new configuration
//! is declared as the whole topology, which applies as one topology migration or not at all.
//! Otherwise its changes apply statement by statement.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use futures::FutureExt as _;
use serde::Serialize;
use tracing::{info, warn};

use laminar_db::{DbError, LaminarDB, ObjectChange, TopologyDeclaration, TopologyMigrationReceipt};

use crate::config::{
    LookupConfig, PipelineConfig, ProcessFunctionConfig, ServerConfig, SinkConfig, SourceConfig,
};
#[cfg(feature = "process-remote")]
use crate::process_functions::ProcessWorkers;
use crate::server;

#[derive(Debug, Default)]
pub struct ConfigDiff {
    pub sources_added: Vec<SourceConfig>,
    pub sources_removed: Vec<SourceConfig>,
    pub sources_changed: Vec<SourceConfig>,

    pub lookups_added: Vec<LookupConfig>,
    pub lookups_removed: Vec<LookupConfig>,
    pub lookups_changed: Vec<LookupConfig>,

    pub pipelines_added: Vec<PipelineConfig>,
    pub pipelines_removed: Vec<PipelineConfig>,
    pub pipelines_changed: Vec<PipelineConfig>,

    pub sinks_added: Vec<SinkConfig>,
    pub sinks_removed: Vec<SinkConfig>,
    pub sinks_changed: Vec<SinkConfig>,

    pub process_functions_added: Vec<ProcessFunctionConfig>,
    pub process_functions_removed: Vec<ProcessFunctionConfig>,
    /// These wait for a restart.
    pub process_functions_changed: Vec<ProcessFunctionConfig>,

    /// The `sql` field changed; only a declared topology applies it live.
    pub is_sql_changed: bool,

    pub warnings: Vec<String>,
}

impl ConfigDiff {
    pub fn is_empty(&self) -> bool {
        self.sources_added.is_empty()
            && self.sources_removed.is_empty()
            && self.sources_changed.is_empty()
            && self.lookups_added.is_empty()
            && self.lookups_removed.is_empty()
            && self.lookups_changed.is_empty()
            && self.pipelines_added.is_empty()
            && self.pipelines_removed.is_empty()
            && self.pipelines_changed.is_empty()
            && self.sinks_added.is_empty()
            && self.sinks_removed.is_empty()
            && self.sinks_changed.is_empty()
            && !self.are_process_functions_added_or_removed()
            && !self.is_sql_changed
    }

    /// Only a declared topology adds and removes process functions live.
    fn are_process_functions_added_or_removed(&self) -> bool {
        !self.process_functions_added.is_empty() || !self.process_functions_removed.is_empty()
    }
}

#[derive(Debug, Serialize)]
pub struct ReloadResult {
    pub success: bool,
    pub applied: Vec<ReloadOp>,
    pub failed: Vec<ReloadFailure>,
    pub warnings: Vec<String>,
    /// The topology migration the reload recorded, if it recorded one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topology_migration: Option<Box<TopologyMigrationReceipt>>,
}

impl ReloadResult {
    /// The result of applying a diff statement by statement, which leaves the `sql` field and the
    /// process functions for a restart.
    fn from_statements(
        applied: Vec<ReloadOp>,
        failed: Vec<ReloadFailure>,
        diff: &ConfigDiff,
    ) -> Self {
        let mut warnings = diff.warnings.clone();
        if diff.is_sql_changed {
            warnings.push("sql field changed — requires restart".to_string());
        }
        if diff.are_process_functions_added_or_removed() {
            warnings.push(
                "[[process_function]] sections added or removed — requires restart".to_string(),
            );
        }
        Self {
            success: failed.is_empty(),
            applied,
            failed,
            warnings,
            topology_migration: None,
        }
    }
}

/// How a reload ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReloadStatus {
    /// Everything applied, and the configuration was committed.
    Applied,
    /// Some statements failed; the configuration was not committed.
    PartiallyApplied,
    /// The declared topology was refused; nothing applied or was committed.
    Refused,
    /// The topology migration was recorded but the pipeline did not start again; the
    /// configuration was committed, and the next start runs the migration.
    NotStarted,
    /// A terminal fault fenced the database, possibly after the catalog recorded the migration;
    /// the configuration was not committed, and the next start decides what the topology is.
    Terminal,
}

/// A reload's result and how it ended.
pub(crate) struct AppliedReload {
    pub result: ReloadResult,
    pub status: ReloadStatus,
}

impl AppliedReload {
    fn refused(error: &dyn std::fmt::Display, diff: &ConfigDiff) -> Self {
        Self {
            result: ReloadResult {
                success: false,
                applied: Vec::new(),
                failed: vec![topology_failure(error)],
                warnings: diff.warnings.clone(),
                topology_migration: None,
            },
            status: ReloadStatus::Refused,
        }
    }

    /// Log how the reload `trigger` started ended, and its warnings.
    pub(crate) fn log(&self, trigger: &str) {
        let result = &self.result;
        match self.status {
            ReloadStatus::Applied => {
                info!("{trigger} applied {} operations", result.applied.len());
            }
            ReloadStatus::PartiallyApplied => warn!(
                "{trigger} partially failed: {} applied, {} failed",
                result.applied.len(),
                result.failed.len()
            ),
            ReloadStatus::Refused => warn!("{trigger} refused: {:?}", result.failed),
            ReloadStatus::NotStarted => warn!(
                "{trigger} migrated the topology but the pipeline did not start: {:?}",
                result.failed
            ),
            ReloadStatus::Terminal => warn!(
                "{trigger} fenced the database; restart the server: {:?}",
                result.failed
            ),
        }
        for warning in &result.warnings {
            warn!("{trigger} warning: {warning}");
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ReloadOp {
    pub action: String,
    pub object_type: String,
    pub name: String,
}

#[derive(Debug, Serialize)]
pub struct ReloadFailure {
    pub action: String,
    pub object_type: String,
    pub name: String,
    pub error: String,
}

/// Compute the diff between an old and new configuration.
pub fn diff_configs(old: &ServerConfig, new: &ServerConfig) -> ConfigDiff {
    let mut diff = ConfigDiff::default();

    // Diff named sections
    diff_named_section(
        &old.sources,
        &new.sources,
        |s| &s.name,
        &mut diff.sources_added,
        &mut diff.sources_removed,
        &mut diff.sources_changed,
    );

    diff_named_section(
        &old.lookups,
        &new.lookups,
        |l| &l.name,
        &mut diff.lookups_added,
        &mut diff.lookups_removed,
        &mut diff.lookups_changed,
    );

    diff_named_section(
        &old.pipelines,
        &new.pipelines,
        |p| &p.name,
        &mut diff.pipelines_added,
        &mut diff.pipelines_removed,
        &mut diff.pipelines_changed,
    );

    diff_named_section(
        &old.sinks,
        &new.sinks,
        |s| &s.name,
        &mut diff.sinks_added,
        &mut diff.sinks_removed,
        &mut diff.sinks_changed,
    );

    diff_named_section(
        &old.process_functions,
        &new.process_functions,
        |function| &function.output,
        &mut diff.process_functions_added,
        &mut diff.process_functions_removed,
        &mut diff.process_functions_changed,
    );

    // Non-reloadable section warnings
    if old.server != new.server {
        diff.warnings
            .push("[server] section changed — requires restart".to_string());
    }
    if old.checkpoint != new.checkpoint {
        diff.warnings
            .push("[checkpoint] section changed — requires restart".to_string());
    }
    if old.discovery != new.discovery {
        diff.warnings
            .push("[discovery] section changed — requires restart".to_string());
    }
    diff.is_sql_changed = old.sql != new.sql;
    // Restart policy / coordinated recovery is captured once at startup (to_policy /
    // enable_supervision), so a live edit needs a restart rather than being silently dropped.
    if old.supervision != new.supervision {
        diff.warnings
            .push("[supervision] section changed — requires restart".to_string());
    }
    for function in &diff.process_functions_changed {
        diff.warnings.push(format!(
            "[[process_function]] section of output '{}' changed — requires restart",
            function.output
        ));
    }
    if old.node_id != new.node_id {
        diff.warnings
            .push("node_id changed — requires restart".to_string());
    }
    // The AI runtime (providers, models, defaults) is built once at startup and
    // isn't hot-swappable, so changes need a restart rather than being ignored.
    if old.ai != new.ai {
        diff.warnings
            .push("[ai] section changed — requires restart".to_string());
    }
    if old.models != new.models {
        diff.warnings
            .push("[models] section changed — requires restart".to_string());
    }

    diff
}

/// Commit the configuration sections that a reload applies in every mode.
pub(crate) fn commit_reloadable_config(current: &mut ServerConfig, new: ServerConfig) {
    current.sources = new.sources;
    current.lookups = new.lookups;
    current.pipelines = new.pipelines;
    current.sinks = new.sinks;
}

/// The configuration that a declared topology runs after `current`: `new` with the sections that
/// wait for a restart as they are.
fn declared_config(current: &ServerConfig, new: ServerConfig) -> ServerConfig {
    let mut declared = current.clone();
    declared.sql.clone_from(&new.sql);
    declared.process_functions = new
        .process_functions
        .iter()
        .map(|function| {
            let mut running = current.process_functions.iter();
            let running = running.find(|running| running.output == function.output);
            running.unwrap_or(function).clone()
        })
        .collect();
    commit_reloadable_config(&mut declared, new);
    declared
}

/// Apply `diff`, the change from `current` to `new_config`, and commit what it applied to
/// `current`: as the declared topology of a checkpointed database, which also applies the `sql`
/// field and adds and removes process functions, or otherwise statement by statement.
pub(crate) async fn apply_config_reload(
    db: &Arc<LaminarDB>,
    current: &parking_lot::RwLock<ServerConfig>,
    new_config: ServerConfig,
    diff: &ConfigDiff,
    #[cfg(feature = "process-remote")] workers: Option<&ProcessWorkers>,
) -> AppliedReload {
    let has_catalog = if diff.is_empty() {
        Ok(false)
    } else {
        db.has_topology_catalog().await
    };
    let is_declared = match has_catalog {
        Ok(has_catalog) => has_catalog,
        Err(error) => return AppliedReload::refused(&error, diff),
    };
    if !is_declared {
        return apply_statements(db, current, new_config, diff).await;
    }
    let declared = declared_config(&current.read(), new_config);
    #[cfg(feature = "process-remote")]
    if let Some(workers) = workers {
        if let Err(error) = workers.offer(&diff.process_functions_added).await {
            return AppliedReload::refused(&error, diff);
        }
    }
    let applied = declare_config(db, &declared, diff).await;
    let is_committed = matches!(
        applied.status,
        ReloadStatus::Applied | ReloadStatus::NotStarted
    );
    if is_committed {
        *current.write() = declared;
    }
    #[cfg(feature = "process-remote")]
    if let Some(workers) = workers.filter(|_| applied.status != ReloadStatus::Terminal) {
        let ended = if is_committed {
            &diff.process_functions_removed
        } else {
            &diff.process_functions_added
        };
        for function in ended {
            if let Err(error) = workers.withdraw(&function.output).await {
                warn!(output = %function.output, %error, "process function did not end cleanly");
            }
        }
    }
    applied
}

/// Migrate the topology to the one that `declared` defines.
async fn declare_config(
    db: &Arc<LaminarDB>,
    declared: &ServerConfig,
    diff: &ConfigDiff,
) -> AppliedReload {
    let declaration = match server::config_declaration(declared) {
        Ok(sql) => db.declare_topology_with_process_functions(&sql).await,
        Err(error) => Err(DbError::Config(error.to_string())),
    };
    let (status, receipt, failed) = match declaration {
        Ok(TopologyDeclaration::Unchanged) => (ReloadStatus::Applied, None, Vec::new()),
        Ok(TopologyDeclaration::Migrated(receipt)) => {
            (ReloadStatus::Applied, Some(receipt), Vec::new())
        }
        Ok(TopologyDeclaration::Uncataloged) => {
            let error = DbError::InvalidOperation("the topology catalog is not there".into());
            return AppliedReload::refused(&error, diff);
        }
        Err(DbError::TopologyMigrationNotStarted { receipt, source }) => (
            ReloadStatus::NotStarted,
            Some(receipt),
            vec![topology_failure(&source)],
        ),
        Err(error @ DbError::PipelineTerminal(_)) => {
            (ReloadStatus::Terminal, None, vec![topology_failure(&error)])
        }
        Err(error) => return AppliedReload::refused(&error, diff),
    };
    AppliedReload {
        result: ReloadResult {
            success: status == ReloadStatus::Applied,
            applied: receipt.as_deref().map_or_else(Vec::new, migrated_objects),
            failed,
            warnings: diff.warnings.clone(),
            topology_migration: receipt,
        },
        status,
    }
}

async fn apply_statements(
    db: &LaminarDB,
    current: &parking_lot::RwLock<ServerConfig>,
    new_config: ServerConfig,
    diff: &ConfigDiff,
) -> AppliedReload {
    let result = apply_reload(db, diff).await;
    if !result.success {
        return AppliedReload {
            result,
            status: ReloadStatus::PartiallyApplied,
        };
    }
    commit_reloadable_config(&mut current.write(), new_config);
    AppliedReload {
        result,
        status: ReloadStatus::Applied,
    }
}

fn topology_failure(error: &dyn std::fmt::Display) -> ReloadFailure {
    ReloadFailure {
        action: "migrate".to_string(),
        object_type: "topology".to_string(),
        name: "configuration".to_string(),
        error: error.to_string(),
    }
}

/// The objects a migration added and removed, as reload operations.
fn migrated_objects(receipt: &TopologyMigrationReceipt) -> Vec<ReloadOp> {
    receipt
        .objects
        .iter()
        .filter_map(|object| {
            let action = match object.change {
                ObjectChange::Kept => return None,
                ObjectChange::Added => "create",
                ObjectChange::Removed => "drop",
            };
            Some(ReloadOp {
                action: action.to_string(),
                object_type: object.kind.to_string(),
                name: object.name.clone(),
            })
        })
        .collect()
}

fn diff_named_section<T: Clone + PartialEq>(
    old: &[T],
    new: &[T],
    name_fn: fn(&T) -> &str,
    added: &mut Vec<T>,
    removed: &mut Vec<T>,
    changed: &mut Vec<T>,
) {
    // Build name → item maps
    let old_map: std::collections::HashMap<&str, &T> =
        old.iter().map(|item| (name_fn(item), item)).collect();
    let new_map: std::collections::HashMap<&str, &T> =
        new.iter().map(|item| (name_fn(item), item)).collect();

    // Removed: in old but not in new
    for (name, item) in &old_map {
        if !new_map.contains_key(name) {
            removed.push((*item).clone());
        }
    }

    // Added or changed: in new
    for (name, new_item) in &new_map {
        match old_map.get(name) {
            None => added.push((*new_item).clone()),
            Some(old_item) => {
                if *old_item != *new_item {
                    changed.push((*new_item).clone());
                }
            }
        }
    }
}

/// Apply a config diff to a live `LaminarDB` instance via incremental DDL.
///
/// Remove phase (reverse dependency order): sinks → streams → lookups → sources.
/// Create phase (dependency order): sources → lookups → pipelines → sinks.
pub async fn apply_reload(db: &LaminarDB, diff: &ConfigDiff) -> ReloadResult {
    let mut applied = Vec::new();
    let mut failed = Vec::new();

    // Remove phase (reverse dependency order)
    for sink in diff.sinks_removed.iter().chain(diff.sinks_changed.iter()) {
        let ddl = format!("DROP SINK IF EXISTS {} CASCADE", sink.name);
        exec_ddl(
            db,
            &ddl,
            "drop",
            "sink",
            &sink.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }
    for p in diff
        .pipelines_removed
        .iter()
        .chain(diff.pipelines_changed.iter())
    {
        let ddl = format!("DROP STREAM IF EXISTS {} CASCADE", p.name);
        exec_ddl(
            db,
            &ddl,
            "drop",
            "stream",
            &p.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }
    for l in diff
        .lookups_removed
        .iter()
        .chain(diff.lookups_changed.iter())
    {
        let ddl = format!("DROP LOOKUP TABLE IF EXISTS {} CASCADE", l.name);
        exec_ddl(
            db,
            &ddl,
            "drop",
            "lookup",
            &l.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }
    for s in diff
        .sources_removed
        .iter()
        .chain(diff.sources_changed.iter())
    {
        let ddl = format!("DROP SOURCE IF EXISTS {} CASCADE", s.name);
        exec_ddl(
            db,
            &ddl,
            "drop",
            "source",
            &s.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }

    // Create phase (dependency order)
    for s in diff.sources_added.iter().chain(diff.sources_changed.iter()) {
        let ddl = server::source_to_ddl(s);
        exec_ddl(
            db,
            &ddl,
            "create",
            "source",
            &s.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }
    for l in diff.lookups_added.iter().chain(diff.lookups_changed.iter()) {
        match server::lookup_to_ddl(l) {
            Ok(ddl) => {
                exec_ddl(
                    db,
                    &ddl,
                    "create",
                    "lookup",
                    &l.name,
                    &mut applied,
                    &mut failed,
                )
                .await;
            }
            Err(e) => {
                warn!("Invalid lookup config '{}': {e}", l.name);
                failed.push(ReloadFailure {
                    action: "create".to_string(),
                    object_type: "lookup".to_string(),
                    name: l.name.clone(),
                    error: e.to_string(),
                });
            }
        }
    }
    for p in diff
        .pipelines_added
        .iter()
        .chain(diff.pipelines_changed.iter())
    {
        let ddl = server::pipeline_to_ddl(p);
        exec_ddl(
            db,
            &ddl,
            "create",
            "stream",
            &p.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }
    for sink in diff.sinks_added.iter().chain(diff.sinks_changed.iter()) {
        let ddl = server::sink_to_ddl(sink);
        exec_ddl(
            db,
            &ddl,
            "create",
            "sink",
            &sink.name,
            &mut applied,
            &mut failed,
        )
        .await;
    }

    ReloadResult::from_statements(applied, failed, diff)
}

async fn exec_ddl(
    db: &LaminarDB,
    ddl: &str,
    action: &str,
    object_type: &str,
    name: &str,
    applied: &mut Vec<ReloadOp>,
    failed: &mut Vec<ReloadFailure>,
) {
    // Boxed: the type of its future is too deep for the compiler to check inside a task.
    let executed = db.execute_statement_by_statement(ddl).boxed();
    match executed.await {
        Ok(_) => {
            info!("{action} {object_type}: {name}");
            applied.push(ReloadOp {
                action: action.to_string(),
                object_type: object_type.to_string(),
                name: name.to_string(),
            });
        }
        Err(e) => {
            warn!("Failed to {action} {object_type} '{name}': {e}");
            failed.push(ReloadFailure {
                action: action.to_string(),
                object_type: object_type.to_string(),
                name: name.to_string(),
                error: e.to_string(),
            });
        }
    }
}

/// Prevents concurrent reloads via CAS on an `AtomicBool`.
#[derive(Clone)]
pub struct ReloadGuard {
    in_progress: Arc<AtomicBool>,
}

impl ReloadGuard {
    pub fn new() -> Self {
        Self {
            in_progress: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn try_acquire(&self) -> Option<ReloadGuardHandle> {
        let was_free =
            self.in_progress
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire);
        if was_free.is_ok() {
            Some(ReloadGuardHandle {
                flag: Arc::clone(&self.in_progress),
            })
        } else {
            None
        }
    }
}

pub struct ReloadGuardHandle {
    flag: Arc<AtomicBool>,
}

impl Drop for ReloadGuardHandle {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;
