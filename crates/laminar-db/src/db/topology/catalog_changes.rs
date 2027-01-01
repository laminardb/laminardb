//! Apply supported DDL to an isolated catalog, retaining an exact request and parent inventory.

use std::collections::{BTreeMap, BTreeSet};

use laminar_connectors::connector::DeliveryGuarantee;
use laminar_core::cluster::control::{
    CatalogManifest, CatalogManifestEntry, CatalogManifestStore, CatalogObjectKind,
    TopologyCatalogState, TopologyError,
};
use laminar_core::schema_binding::SchemaBinding;
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};

use super::{DbError, DbState, LaminarDB};
use crate::process_function::{
    defines_process_stream, definition_without_contract, lacks_contract,
};

pub(super) fn parse_one_change(sql: &str) -> Result<StreamingStatement, DbError> {
    let statement = parse_single(sql)?;
    let allowed = match &statement {
        StreamingStatement::CreateSource(_)
        | StreamingStatement::CreateSink(_)
        | StreamingStatement::CreateStream { .. } => true,
        StreamingStatement::CreateMaterializedView { or_replace, .. } => !or_replace,
        StreamingStatement::DropSource { cascade, .. }
        | StreamingStatement::DropStream { cascade, .. }
        | StreamingStatement::DropMaterializedView { cascade, .. }
        | StreamingStatement::DropSink { cascade, .. } => !cascade,
        _ => false,
    };
    if !allowed {
        return Err(TopologyError::Unsupported(
            "topology validation supports CREATE, CREATE OR REPLACE and DROP SOURCE/STREAM/SINK, \
             CREATE and DROP MATERIALIZED VIEW, without CASCADE"
                .into(),
        )
        .into());
    }
    Ok(statement)
}

fn parse_single(sql: &str) -> Result<StreamingStatement, DbError> {
    let mut parsed = parse_streaming_sql(sql)?;
    if parsed.len() != 1 {
        return Err(TopologyError::Invalid(
            "each validation entry must contain exactly one topology DDL statement".into(),
        )
        .into());
    }
    parsed
        .pop()
        .ok_or_else(|| TopologyError::Invalid("empty validation entry".into()).into())
}

/// The entries of `manifest` that define anything but an output of a process function.
pub(super) fn entries_without_process_streams(
    manifest: &CatalogManifest,
) -> Result<Vec<&CatalogManifestEntry>, DbError> {
    let mut entries = Vec::with_capacity(manifest.entries.len());
    for entry in &manifest.entries {
        if !defines_process_stream(&parse_single(&entry.ddl)?)? {
            entries.push(entry);
        }
    }
    Ok(entries)
}

/// Whether `manifest` defines the output of a process function that `ddl` defines. The `statement`
/// of a user names no contract.
pub(super) fn holds_process_stream(
    manifest: &CatalogManifest,
    ddl: &str,
    statement: &StreamingStatement,
) -> Result<bool, DbError> {
    if !lacks_contract(statement)? {
        return Ok(manifest.entries.iter().any(|entry| entry.ddl == ddl));
    }
    let definition = definition_without_contract(statement.clone());
    for entry in &manifest.entries {
        if definition_without_contract(parse_single(&entry.ddl)?) == definition {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn statement_identity(
    candidate: &LaminarDB,
    sql: &str,
    statement: &StreamingStatement,
) -> Result<(String, CatalogObjectKind, &'static str), DbError> {
    let drop = match statement {
        StreamingStatement::DropSource { name, .. } => {
            Some((name, CatalogObjectKind::Source, "DROP SOURCE"))
        }
        StreamingStatement::DropStream { name, .. } => {
            Some((name, CatalogObjectKind::Stream, "DROP STREAM"))
        }
        StreamingStatement::DropSink { name, .. } => {
            Some((name, CatalogObjectKind::Sink, "DROP SINK"))
        }
        StreamingStatement::DropMaterializedView { name, .. } => Some((
            name,
            CatalogObjectKind::MaterializedView,
            "DROP MATERIALIZED VIEW",
        )),
        _ => None,
    };
    if let Some((name, kind, operation)) = drop {
        if crate::db::catalog_ddl_contains_comment(sql)? {
            return Err(TopologyError::Unsupported(
                "DROP requires one typed statement without SQL comments".into(),
            )
            .into());
        }
        return Ok((crate::db::canonical_object_name(name)?, kind, operation));
    }
    super::super::validate_cluster_catalog_create(candidate, sql, statement)
}

pub(super) async fn apply_statement(
    candidate: &LaminarDB,
    sql: &str,
    statement: &StreamingStatement,
    name: &str,
) -> Result<(), DbError> {
    let ddl = create_definition(sql, statement)?;
    let mut create = statement.clone();
    match &mut create {
        StreamingStatement::CreateSource(create) => create.or_replace = false,
        StreamingStatement::CreateSink(create) => create.or_replace = false,
        StreamingStatement::CreateStream { or_replace, .. } => *or_replace = false,
        _ => {}
    }
    // The exception belongs to this unstarted catalog. Active runtime DDL uses admission.
    let result = super::super::CATALOG_MANIFEST_REPLAY
        .scope(
            (),
            futures::FutureExt::boxed(candidate.execute_parsed_single(&ddl, &create)),
        )
        .await?;
    if !matches!(result, crate::handle::ExecuteResult::Ddl(ref info) if info.applied && info.object_name == name)
    {
        return Err(TopologyError::Invalid(format!(
            "candidate DDL for '{name}' did not apply exactly once"
        ))
        .into());
    }
    Ok(())
}

/// Whether an object that a migration drops may be created again in the same one.
fn validate_recreation(
    candidate: &LaminarDB,
    parent: &CatalogManifest,
    created: &CreatedObject,
) -> Result<(), DbError> {
    let CreatedObject {
        name,
        kind,
        statement,
        ..
    } = created;
    let dropped = parent
        .entries
        .iter()
        .find(|entry| entry.canonical_name == *name && entry.kind == *kind);
    let refusal = match (dropped, kind) {
        (None, _) => "recreation must retain the catalog kind".into(),
        (Some(dropped), CatalogObjectKind::Stream)
            if defines_process_stream(statement)?
                || defines_process_stream(&parse_single(&dropped.ddl)?)? =>
        {
            format!(
                "'{name}', an output of a process function, cannot be dropped and recreated in one \
                 migration; drop it in one migration and create it in a later one, which starts it \
                 empty"
            )
        }
        // A cut keys a view's committed frontier and log by name, so a view recreated in the same
        // migration would continue the dropped view's.
        (Some(_), CatalogObjectKind::MaterializedView) => format!(
            "materialized view '{name}' cannot be dropped and recreated in one migration; drop it \
             in one migration and create it in a later one"
        ),
        // The recreated sink's first commit would look in its own destination for the cut that the
        // dropped sink published under the same name.
        (Some(_), CatalogObjectKind::Sink)
            if candidate.config.delivery_guarantee == DeliveryGuarantee::ExactlyOnce =>
        {
            format!(
                "exactly-once sink '{name}' cannot be dropped and recreated in one migration; \
                 create it under a new name in the same migration, which leaves no gap in its \
                 output, or drop it in one migration and create it in a later one"
            )
        }
        _ => return Ok(()),
    };
    Err(TopologyError::Unsupported(refusal).into())
}

/// A function publishes all its outputs or none, so no other stream can take the place of one.
fn validate_replacement(candidate: &LaminarDB, name: &str) -> Result<(), DbError> {
    let manager = candidate.connector_manager.lock();
    let Some(main_output) = manager.process_function_of(name) else {
        return Ok(());
    };
    Err(TopologyError::Unsupported(format!(
        "'{name}' is an output of process function '{main_output}', so it cannot be replaced; drop \
         '{main_output}' in one migration and create the new stream in a later one"
    ))
    .into())
}

/// Apply a definition under its schema in `resolved`, and return that schema. Without `resolved` the
/// connector resolves it.
async fn apply_migrated_definition(
    candidate: &LaminarDB,
    sql: &str,
    statement: &StreamingStatement,
    name: &str,
    resolved: Option<&CatalogManifest>,
) -> Result<Option<SchemaBinding>, DbError> {
    let binding = match (resolved, statement) {
        (Some(target), _) => target
            .entries
            .iter()
            .find(|entry| entry.canonical_name == name)
            .and_then(|entry| entry.schema_binding.clone()),
        (None, StreamingStatement::CreateSource(create)) => {
            let prepared = candidate.prepare_source_definition(create, sql, None);
            Box::pin(prepared).await?.map(|(_, binding)| binding)
        }
        (None, StreamingStatement::CreateSink(create)) => {
            Box::pin(candidate.resolve_migrated_sink(create))
                .await
                .map_err(|error| TopologyError::Unsupported(error.to_string()))?
        }
        (None, _) => None,
    };
    crate::ddl::schema_resolution::RESOLVED_SCHEMA
        .scope(binding, apply_statement(candidate, sql, statement, name))
        .await?;
    Ok(candidate
        .connector_manager
        .lock()
        .schema_binding(name)
        .cloned())
}

/// An object that a statement of a migration creates or replaces.
struct CreatedObject {
    sql: String,
    statement: StreamingStatement,
    name: String,
    kind: CatalogObjectKind,
}

impl CreatedObject {
    /// What `statement` creates: one object, or every output of a process function.
    fn all_of(
        candidate: &LaminarDB,
        sql: &str,
        statement: StreamingStatement,
    ) -> Result<Vec<Self>, DbError> {
        let Some(function) = candidate.process_function_created_by(&statement)? else {
            return Ok(vec![Self::of(candidate, sql, statement)?]);
        };
        let outputs = function.catalog_statements()?.into_iter();
        outputs
            .map(|sql| Self::of(candidate, &sql, parse_single(&sql)?))
            .collect()
    }

    fn of(
        candidate: &LaminarDB,
        sql: &str,
        statement: StreamingStatement,
    ) -> Result<Self, DbError> {
        let (name, kind, _) = statement_identity(candidate, sql, &statement)?;
        Ok(Self {
            sql: sql.to_owned(),
            statement,
            name,
            kind,
        })
    }
}

/// The catalog of `candidate` while the statements of a migration change it.
struct ChangingCatalog<'a> {
    candidate: &'a LaminarDB,
    parent: &'a CatalogManifest,
    retired_generations: &'a BTreeMap<String, u64>,
    /// The schemas to use instead of resolving them again.
    resolved: Option<&'a CatalogManifest>,
    entries: Vec<CatalogManifestEntry>,
    dropped: BTreeSet<String>,
    created_or_replaced: BTreeSet<String>,
    added: usize,
}

impl ChangingCatalog<'_> {
    /// Drop an object, and with the main output of a process function its other ones.
    async fn drop_object(
        &mut self,
        sql: &str,
        statement: &StreamingStatement,
    ) -> Result<(), DbError> {
        let (name, kind, operation) = statement_identity(self.candidate, sql, statement)?;
        if self.dropped.contains(&name) || self.created_or_replaced.contains(&name) {
            return Err(TopologyError::Unsupported(format!(
                "'{name}' may be dropped only once, before its optional recreation"
            ))
            .into());
        }
        let is_dropped =
            |entry: &CatalogManifestEntry| entry.canonical_name == name && entry.kind == kind;
        if !self.entries.iter().any(is_dropped) {
            return Err(TopologyError::Unsupported(format!(
                "{operation} '{name}' requires an existing parent object of the same kind; a missing name cannot establish a migration cut"
            ))
            .into());
        }
        let mut dropped = self.candidate.process_side_outputs(&name);
        apply_statement(self.candidate, sql, statement, &name).await?;
        dropped.push(name);
        self.entries
            .retain(|entry| !dropped.contains(&entry.canonical_name));
        self.dropped.extend(dropped);
        Ok(())
    }

    async fn create_or_replace(&mut self, object: CreatedObject) -> Result<(), DbError> {
        if !self.created_or_replaced.insert(object.name.clone()) {
            return Err(TopologyError::Unsupported(format!(
                "'{}' may be created or replaced only once in one migration",
                object.name
            ))
            .into());
        }
        let mut entries = self.entries.iter();
        match entries.position(|entry| entry.canonical_name == object.name) {
            Some(index) => self.replace(index, object).await,
            None => self.create(object).await,
        }
    }

    async fn replace(&mut self, index: usize, object: CreatedObject) -> Result<(), DbError> {
        let CreatedObject {
            sql,
            statement,
            name,
            kind,
        } = object;
        if !is_replacement(&statement) || self.entries[index].kind != kind {
            return Err(TopologyError::Unsupported(format!(
                "'{name}' already exists; use CREATE OR REPLACE to preserve compatible state, or ordered DROP/CREATE for an explicit future-only reset (an exactly-once sink under a new name)"
            )).into());
        }
        validate_replacement(self.candidate, &name)?;
        // This private catalog has no actors. The final compiler must prove preservation,
        // including every dependent's unchanged contract, before any admission can occur.
        self.candidate
            .rollback_catalog_create(&name, kind, "isolated topology replacement")?;
        self.entries[index].schema_binding =
            apply_migrated_definition(self.candidate, &sql, &statement, &name, self.resolved)
                .await?;
        self.entries[index].ddl = create_definition(&sql, &statement)?;
        Ok(())
    }

    async fn create(&mut self, object: CreatedObject) -> Result<(), DbError> {
        if self.dropped.contains(&object.name) {
            validate_recreation(self.candidate, self.parent, &object)?;
        }
        self.added += 1;
        if self.parent.entries.len() + self.added > super::planning::MAX_VALIDATION_OBJECTS {
            return Err(TopologyError::Unsupported(
                "candidate exceeds the 256 object mapping bound".into(),
            )
            .into());
        }
        let CreatedObject {
            sql,
            statement,
            name,
            kind,
        } = object;
        let mut parent = self.parent.entries.iter();
        let previous_generation = parent
            .find(|entry| entry.canonical_name == name)
            .map(|entry| entry.catalog_generation)
            .or_else(|| self.retired_generations.get(&name).copied());
        let catalog_generation = previous_generation
            .unwrap_or_default()
            .checked_add(1)
            .ok_or_else(|| TopologyError::Invalid("catalog incarnation exhausted".into()))?;
        let schema_binding =
            apply_migrated_definition(self.candidate, &sql, &statement, &name, self.resolved)
                .await?;
        self.entries.push(CatalogManifestEntry {
            schema_binding,
            canonical_name: name,
            kind,
            catalog_generation,
            ddl: create_definition(&sql, &statement)?,
        });
        Ok(())
    }
}

pub(super) async fn apply_catalog_changes(
    candidate: &LaminarDB,
    parent: &CatalogManifest,
    statements: &[String],
    retired_generations: &BTreeMap<String, u64>,
    resolved: Option<&CatalogManifest>,
) -> Result<CatalogManifest, DbError> {
    let mut catalog = ChangingCatalog {
        candidate,
        parent,
        retired_generations,
        resolved,
        entries: parent.entries.clone(),
        dropped: BTreeSet::new(),
        created_or_replaced: BTreeSet::new(),
        added: 0,
    };
    for sql in statements {
        let statement = parse_one_change(sql)?;
        if matches!(
            statement,
            StreamingStatement::DropSource { .. }
                | StreamingStatement::DropStream { .. }
                | StreamingStatement::DropMaterializedView { .. }
                | StreamingStatement::DropSink { .. }
        ) {
            catalog.drop_object(sql, &statement).await?;
        } else {
            for object in CreatedObject::all_of(candidate, sql, statement)? {
                catalog.create_or_replace(object).await?;
            }
        }
    }
    let target = CatalogManifest::new(catalog.entries).map_err(TopologyError::from)?;
    candidate.reconcile_catalog_manifest_inventory(&target)?;
    Ok(target)
}

pub(super) fn is_replacement(statement: &StreamingStatement) -> bool {
    match statement {
        StreamingStatement::CreateSource(create) => create.or_replace,
        StreamingStatement::CreateSink(create) => create.or_replace,
        StreamingStatement::CreateStream { or_replace, .. } => *or_replace,
        _ => false,
    }
}

fn create_definition(sql: &str, statement: &StreamingStatement) -> Result<String, DbError> {
    if !is_replacement(statement) {
        return Ok(sql.to_owned());
    }
    // Comments were rejected by typed DDL validation. Retain the exact definition suffix so
    // cold replay executes CREATE without invoking local OR REPLACE mutation semantics.
    let mut suffix = sql.trim_start();
    for keyword in ["CREATE", "OR", "REPLACE"] {
        let boundary = suffix.find(char::is_whitespace).ok_or_else(|| {
            TopologyError::Invalid("replacement has an invalid CREATE prefix".into())
        })?;
        if !suffix[..boundary].eq_ignore_ascii_case(keyword) {
            return Err(
                TopologyError::Invalid("replacement has an invalid CREATE prefix".into()).into(),
            );
        }
        suffix = suffix[boundary..].trim_start();
    }
    Ok(format!("CREATE {suffix}"))
}

pub(in crate::db) fn validate_manifest_ddl(manifest: &CatalogManifest) -> Result<(), DbError> {
    for entry in &manifest.entries {
        if crate::db::catalog_ddl_contains_comment(&entry.ddl)? {
            return Err(DbError::Pipeline(format!(
                    "[{}] catalog manifest entry '{}' contains SQL comments rather than one canonical typed definition",
                    laminar_core::error_codes::RECOVERY_FAILED,
                    entry.canonical_name
                )));
        }
        let statements = parse_streaming_sql(&entry.ddl).map_err(|error| {
            DbError::Pipeline(format!(
                "[{}] catalog manifest entry '{}' is not valid topology DDL: {error}",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            ))
        })?;
        if statements.len() != 1 {
            return Err(DbError::Pipeline(format!(
                "[{}] catalog manifest entry '{}' must contain exactly one typed CREATE statement",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            )));
        }
        let Some((name, kind, _)) = crate::db::catalog_create_identity(&statements[0])? else {
            return Err(DbError::Pipeline(format!(
                "[{}] catalog manifest entry '{}' must contain exactly one typed CREATE statement",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            )));
        };
        if name != entry.canonical_name || kind != entry.kind {
            return Err(DbError::Pipeline(format!(
                "[{}] catalog manifest entry '{}' does not match its typed DDL identity",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            )));
        }
        if crate::db::connector_source_requires_schema_discovery(&statements[0])
            && entry.schema_binding.is_none()
        {
            return Err(DbError::Pipeline(format!(
                "[{}] legacy catalog source '{}' lacks an explicit durable schema and a committed schema contract; resolve it through a controlled catalog migration before activation",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            )));
        }
        if let Some(key) = crate::db::sensitive_catalog_property(&statements[0]) {
            return Err(DbError::Pipeline(format!(
                "[{}] catalog manifest entry '{}' contains secret property '{key}'",
                laminar_core::error_codes::RECOVERY_FAILED,
                entry.canonical_name
            )));
        }
    }
    Ok(())
}

impl LaminarDB {
    pub(in crate::db) async fn reconcile_superseded_catalog_objects(
        &self,
        manifest: &CatalogManifest,
        store: &CatalogManifestStore,
        topology: &TopologyCatalogState,
    ) -> Result<(), DbError> {
        let superseded: Vec<_> = self
            .catalog_manifest_inventory()?
            .into_iter()
            .filter(|local| !manifest.entries.iter().any(|entry| entry == local))
            .collect();
        if superseded.is_empty() {
            return Ok(());
        }
        let retired = store.retired_topology_names().await?;
        let parent = store
            .parent_topology_catalog(&manifest.reference().map_err(TopologyError::from)?)
            .await?;
        if superseded.iter().any(|entry| {
            !matches!(
                entry.kind,
                CatalogObjectKind::Source
                    | CatalogObjectKind::Stream
                    | CatalogObjectKind::MaterializedView
                    | CatalogObjectKind::Sink
            ) || if manifest
                .entries
                .iter()
                .any(|target| target.canonical_name == entry.canonical_name)
            {
                !parent
                    .as_ref()
                    .is_some_and(|parent| parent.entries.contains(entry))
            } else {
                !retired.contains(&entry.canonical_name)
            }
        }) {
            return Err(TopologyError::Conflict("local inventory conflicts with catalog manifest without a certified parent replacement or retirement".into()).into());
        }
        let (current, current_topology) = store
            .load_with_topology()
            .await?
            .ok_or(TopologyError::Fenced)?;
        if current != *manifest
            || current_topology != *topology
            || !matches!(
                DbState::load(&self.state),
                DbState::Created | DbState::Starting
            )
            || self.runtime_handle.lock().await.is_some()
            || !self.owned_source_tasks.lock().is_empty()
            || !self.owned_sink_handles.lock().is_empty()
            || !self.owned_connector_task_fences.lock().is_empty()
        {
            return Err(TopologyError::Fenced.into());
        }
        // The manifest is in dependency order; retire dependents before their inputs. An owner's
        // stages replay from its DDL, so they leave with it.
        for entry in superseded.into_iter().rev() {
            self.require_catalog_kind(&entry.canonical_name, entry.kind, false)?;
            let stages = self.stream_stage_targets(&entry.canonical_name);
            let retired = std::iter::once((entry.canonical_name, entry.kind))
                .chain(stages.into_iter().map(|stage| (stage.name, stage.kind)));
            for (name, kind) in retired {
                self.rollback_catalog_create(
                    &name,
                    kind,
                    "committed topology replacement or retirement",
                )?;
            }
        }
        Ok(())
    }
}
