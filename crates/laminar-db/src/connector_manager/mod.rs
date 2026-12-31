//! Connector Manager: SQL-to-Runtime bridge.
//!
//! Accumulates DDL registrations (CREATE SOURCE/SINK/STREAM) and translates
//! them into live connector instances when `start()` is called.
#![allow(clippy::disallowed_types)] // cold path

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use laminar_connectors::config::ConnectorConfig;

use crate::error::DbError;
use crate::exchange_plan::{EventTime, EventTimeOrigin};

#[derive(Debug, Clone)]
pub(crate) struct SourceRegistration {
    pub schema_binding: Option<laminar_core::schema_binding::SchemaBinding>,
    pub catalog_generation: u64,
    pub name: String,
    pub connector_type: Option<String>,
    pub connector_options: HashMap<String, String>,
    pub format: Option<String>,
    pub format_options: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub(crate) struct SinkRegistration {
    pub schema_binding: Option<laminar_core::schema_binding::SchemaBinding>,
    pub catalog_generation: u64,
    pub name: String,
    pub input: String,
    pub query_inputs: Vec<String>,
    pub connector_type: Option<String>,
    pub connector_options: HashMap<String, String>,
    pub format: Option<String>,
    pub format_options: HashMap<String, String>,
    pub filter_expr: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct StreamRegistration {
    pub name: String,
    pub query_sql: String,
    pub emit_clause: Option<laminar_sql::parser::EmitClause>,
    pub window_config: Option<laminar_sql::translator::WindowOperatorConfig>,
    pub order_config: Option<laminar_sql::translator::OrderOperatorConfig>,
    pub join_config: Option<Vec<laminar_sql::translator::JoinOperatorConfig>>,
    pub has_analytic: bool,
    pub has_frame: bool,
    /// Marks a changelog materialized view: its stream emits weighted deltas into the view's vnode
    /// slices. Decided at DDL time; drives the operator and the store mode.
    pub incremental: bool,
    /// Planner-owned stable output distribution for a potentially subscribable stream.
    pub subscription_output: Option<crate::subscription::distribution::PlannedSubscriptionOutput>,
    /// Durable output-log byte cap for checkpoint replay; zero admits tail only.
    pub subscription_retention_bytes: u64,
    /// Durable object incarnation from the authoritative catalog manifest.
    pub catalog_generation: u64,
    /// Fully bound runtime certificate; populated before cluster graph construction.
    #[cfg_attr(not(feature = "cluster"), allow(dead_code))]
    pub subscription_certificate: Option<laminar_core::checkpoint::OutputDistributionCertificate>,
}

impl StreamRegistration {
    /// The streams, sources and tables the stream reads. The generic SQL parse misses a temporal
    /// join's `FOR SYSTEM_TIME AS OF` inputs, so join inputs come from the join configuration.
    pub(crate) fn input_names(&self) -> rustc_hash::FxHashSet<String> {
        use laminar_sql::translator::JoinOperatorConfig;

        let mut inputs = crate::sql_analysis::extract_table_references(&self.query_sql);
        for join in self.join_config.iter().flatten() {
            let (left, right) = match join {
                JoinOperatorConfig::StreamStream(config) => {
                    (&config.left_table, &config.right_table)
                }
                JoinOperatorConfig::Temporal(config) => (&config.left_table, &config.right_table),
                JoinOperatorConfig::Lookup(_) => continue,
            };
            inputs.extend([left.clone(), right.clone()]);
        }
        inputs
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TableRegistration {
    pub catalog_generation: u64,
    pub name: String,
    pub schema_binding: Option<laminar_core::schema_binding::SchemaBinding>,
    pub primary_key: String,
    pub connector_type: Option<String>,
    pub connector_options: HashMap<String, String>,
    pub format: Option<String>,
    pub format_options: HashMap<String, String>,
    /// Whether misses are served directly by a lookup-source factory.
    pub on_demand: bool,
    pub cache_max_bytes: Option<usize>,
    pub cache_ttl: Option<std::time::Duration>,
}

/// Connector identifiers are ASCII case-insensitive; punctuation remains provider-owned.
pub(crate) fn normalize_connector_type(raw: &str) -> String {
    raw.to_ascii_lowercase()
}

pub(crate) fn validate_connector_format_options(
    kind: &str,
    connector_options: &HashMap<String, String>,
    format: Option<&str>,
    format_options: &HashMap<String, String>,
) -> Result<(), DbError> {
    if format.is_none() && !format_options.is_empty() {
        return Err(DbError::Connector(format!(
            "{kind} format options require an explicit FORMAT clause"
        )));
    }
    if connector_options
        .keys()
        .chain(format_options.keys())
        .any(|key| key.eq_ignore_ascii_case("format"))
    {
        return Err(DbError::Connector(format!(
            "{kind} option 'format' is unsupported; declare the format with the FORMAT clause"
        )));
    }
    if let Some(key) = format_options.keys().find(|format_key| {
        connector_options
            .keys()
            .any(|connector_key| connector_key.eq_ignore_ascii_case(format_key))
    }) {
        return Err(DbError::Connector(format!(
            "{kind} option '{key}' is declared in both connector options and FORMAT WITH"
        )));
    }
    let reserved: &[&str] = if kind.eq_ignore_ascii_case("source") {
        &["laminar.source.name", "_arrow_schema"]
    } else if kind.eq_ignore_ascii_case("sink") {
        &["delivery.guarantee", "_arrow_schema"]
    } else {
        &[]
    };
    if let Some(key) = connector_options
        .keys()
        .chain(format_options.keys())
        .find(|key| {
            reserved
                .iter()
                .any(|reserved| key.eq_ignore_ascii_case(reserved))
        })
    {
        return Err(DbError::Connector(format!(
            "{kind} option '{key}' is owned by the runtime and cannot be configured"
        )));
    }
    Ok(())
}

/// Validate a format using its connector's codec family.
pub(crate) fn validate_format(connector: &str, format: Option<&str>) -> Result<(), DbError> {
    if let Some(fmt_str) = format {
        if connector == "websocket" && fmt_str.eq_ignore_ascii_case("binary") {
            return Ok(());
        }
        #[cfg(feature = "files")]
        if connector == "files" {
            return laminar_connectors::files::FileFormat::parse(fmt_str)
                .map(|_| ())
                .map_err(DbError::from);
        }
        #[cfg(not(feature = "files"))]
        let _ = connector;
        laminar_connectors::serde::Format::parse(&fmt_str.to_lowercase())
            .map_err(|e| DbError::Connector(format!("Unknown format '{fmt_str}': {e}")))?;
    }
    Ok(())
}

/// Build a `ConnectorConfig` from any registration that has connector fields.
fn build_connector_config(
    kind: &str,
    name: &str,
    connector_type: Option<&str>,
    connector_options: &HashMap<String, String>,
    format: Option<&str>,
    format_options: &HashMap<String, String>,
) -> Result<ConnectorConfig, DbError> {
    let ct = connector_type
        .ok_or_else(|| DbError::Connector(format!("{kind} '{name}' has no connector type")))?;
    validate_connector_format_options(kind, connector_options, format, format_options)?;
    let mut config = ConnectorConfig::new(normalize_connector_type(ct));
    for (k, v) in connector_options {
        config.set(k.clone(), v.clone());
    }
    if let Some(fmt_str) = format {
        let lower = fmt_str.to_lowercase();
        validate_format(config.connector_type(), Some(&lower)).map_err(|e| {
            DbError::Connector(format!(
                "Invalid format '{fmt_str}' for {kind} '{name}': {e}"
            ))
        })?;
        config.set("format".to_string(), lower);
    }
    for (k, v) in format_options {
        config.set(k.clone(), v.clone());
    }
    Ok(config)
}

pub(crate) fn build_source_config(reg: &SourceRegistration) -> Result<ConnectorConfig, DbError> {
    let mut config = build_connector_config(
        "Source",
        &reg.name,
        reg.connector_type.as_deref(),
        &reg.connector_options,
        reg.format.as_deref(),
        &reg.format_options,
    )?;
    config.set("laminar.source.name", reg.name.clone());
    if let Some(binding) = &reg.schema_binding {
        config.set_schema_binding(binding.clone())?;
    }
    Ok(config)
}

pub(crate) fn build_sink_config(
    reg: &SinkRegistration,
    delivery_guarantee: laminar_connectors::connector::DeliveryGuarantee,
) -> Result<ConnectorConfig, DbError> {
    let mut config = build_connector_config(
        "Sink",
        &reg.name,
        reg.connector_type.as_deref(),
        &reg.connector_options,
        reg.format.as_deref(),
        &reg.format_options,
    )?;
    // Internal connector behavior follows the one pipeline-wide delivery contract.
    config.set("delivery.guarantee", delivery_guarantee.to_string());
    if let Some(binding) = &reg.schema_binding {
        config.set_schema_binding(binding.clone())?;
    }
    Ok(config)
}

/// [`build_sink_config`] with the schema of the rows that the sink receives.
#[cfg(feature = "cluster")]
pub(crate) fn build_sink_input_config(
    reg: &SinkRegistration,
    delivery_guarantee: laminar_connectors::connector::DeliveryGuarantee,
    input: &arrow_schema::Schema,
) -> Result<ConnectorConfig, DbError> {
    let mut config = build_sink_config(reg, delivery_guarantee)?;
    config.set(
        "_arrow_schema",
        crate::pipeline_callback::encode_arrow_schema(input),
    );
    Ok(config)
}

pub(crate) fn build_table_config(reg: &TableRegistration) -> Result<ConnectorConfig, DbError> {
    let mut config = build_connector_config(
        "Table",
        &reg.name,
        reg.connector_type.as_deref(),
        &reg.connector_options,
        reg.format.as_deref(),
        &reg.format_options,
    )?;
    if let Some(binding) = &reg.schema_binding {
        config.set_schema_binding(binding.clone())?;
    }
    Ok(config)
}

/// A stream that the catalog holds for a process function.
struct ProcessStream {
    main_output: String,
    /// The bound of the watermark of the function's input, `None` when that has none.
    max_out_of_orderness: Option<Duration>,
}

/// Accumulates DDL registrations; pipeline lifecycle reads them at start.
pub struct ConnectorManager {
    sources: HashMap<String, SourceRegistration>,
    sinks: HashMap<String, SinkRegistration>,
    streams: HashMap<String, StreamRegistration>,
    process_functions: BTreeMap<String, crate::process_function::ProcessFunctionRegistration>,
    /// Streams of process functions that the catalog holds.
    process_streams: HashMap<String, ProcessStream>,
    tables: HashMap<String, TableRegistration>,
    ddl_store: HashMap<String, String>,
    // Creation order for dependency-safe catalog manifest replay.
    ddl_order: Vec<String>,
}

impl ConnectorManager {
    pub(crate) fn schema_binding(
        &self,
        name: &str,
    ) -> Option<&laminar_core::schema_binding::SchemaBinding> {
        self.sources
            .get(name)
            .and_then(|reg| reg.schema_binding.as_ref())
            .or_else(|| {
                self.sinks
                    .get(name)
                    .and_then(|reg| reg.schema_binding.as_ref())
            })
            .or_else(|| {
                self.tables
                    .get(name)
                    .and_then(|reg| reg.schema_binding.as_ref())
            })
    }
    pub(crate) fn set_local_schema_generation(&mut self, name: &str, generation: u64) {
        if let Some(source) = self.sources.get_mut(name) {
            source.catalog_generation = generation;
        }
        if let Some(sink) = self.sinks.get_mut(name) {
            sink.catalog_generation = generation;
        }
        if let Some(table) = self.tables.get_mut(name) {
            table.catalog_generation = generation;
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn set_schema_binding(
        &mut self,
        name: &str,
        binding: laminar_core::schema_binding::SchemaBinding,
    ) -> Result<(), DbError> {
        let registration = self
            .sinks
            .get_mut(name)
            .ok_or_else(|| DbError::Config(format!("sink '{name}' has no registration")))?;
        registration.schema_binding = Some(binding);
        Ok(())
    }

    pub fn new() -> Self {
        Self {
            sources: HashMap::new(),
            sinks: HashMap::new(),
            streams: HashMap::new(),
            process_functions: BTreeMap::new(),
            process_streams: HashMap::new(),
            tables: HashMap::new(),
            ddl_store: HashMap::new(),
            ddl_order: Vec::new(),
        }
    }

    /// Store DDL text for SHOW CREATE. OR REPLACE updates in place without reordering.
    pub fn store_ddl(&mut self, name: &str, ddl: &str) {
        if self
            .ddl_store
            .insert(name.to_string(), ddl.to_string())
            .is_none()
        {
            self.ddl_order.push(name.to_string());
        }
    }

    pub fn get_ddl(&self, name: &str) -> Option<&str> {
        self.ddl_store.get(name).map(String::as_str)
    }

    pub fn remove_ddl(&mut self, name: &str) {
        if self.ddl_store.remove(name).is_some() {
            self.ddl_order.retain(|n| n != name);
        }
    }

    /// Returns stored DDL in creation order for catalog manifest replay.
    pub fn ordered_ddl(&self) -> Vec<(String, String, u64)> {
        self.ddl_order
            .iter()
            .filter_map(|name| {
                self.ddl_store.get(name).map(|ddl| {
                    let generation = self
                        .streams
                        .get(name)
                        .map(|stream| stream.catalog_generation)
                        .or_else(|| {
                            self.sources
                                .get(name)
                                .map(|source| source.catalog_generation)
                        })
                        .or_else(|| self.sinks.get(name).map(|sink| sink.catalog_generation))
                        .or_else(|| self.tables.get(name).map(|table| table.catalog_generation))
                        .unwrap_or(1);
                    (name.clone(), ddl.clone(), generation)
                })
            })
            .collect()
    }

    pub fn register_source(&mut self, reg: SourceRegistration) {
        self.sources.insert(reg.name.clone(), reg);
    }

    pub fn register_sink(&mut self, reg: SinkRegistration) {
        self.sinks.insert(reg.name.clone(), reg);
    }

    pub fn register_stream(&mut self, reg: StreamRegistration) {
        self.streams.insert(reg.name.clone(), reg);
    }

    pub(crate) fn register_process_function(
        &mut self,
        registration: crate::process_function::ProcessFunctionRegistration,
    ) {
        self.process_functions
            .insert(registration.output_name.clone(), registration);
    }

    /// Register the functions of `live`, whose definitions this database compiles.
    pub(crate) fn copy_process_functions(&mut self, live: &Self) {
        self.process_functions.clone_from(&live.process_functions);
    }

    /// Enter a stream of the function `main_output`, whose input has a watermark that trails its
    /// rows by at most `max_out_of_orderness`.
    pub(crate) fn register_process_stream(
        &mut self,
        stream: &str,
        main_output: &str,
        max_out_of_orderness: Option<Duration>,
    ) {
        let process_stream = ProcessStream {
            main_output: main_output.into(),
            max_out_of_orderness,
        };
        self.process_streams.insert(stream.into(), process_stream);
    }

    /// The streams of process functions that the catalog holds.
    pub(crate) fn process_stream_names(&self) -> impl Iterator<Item = &String> {
        self.process_streams.keys()
    }

    /// The main output of the process function that publishes `stream`.
    pub(crate) fn process_function_of(&self, stream: &str) -> Option<&str> {
        let process_stream = self.process_streams.get(stream)?;
        Some(&process_stream.main_output)
    }

    /// The process function whose main output is the stream `name`. A function that waits for its
    /// source publishes nothing, and another object can have that name.
    pub(crate) fn process_function_publishing(
        &self,
        name: &str,
    ) -> Option<&crate::process_function::ProcessFunctionRegistration> {
        self.process_function_of(name)
            .filter(|main_output| *main_output == name)
            .and_then(|main_output| self.process_functions.get(main_output))
    }

    /// The functions whose input the catalog does not hold yet.
    pub(crate) fn waiting_process_functions(
        &self,
    ) -> impl Iterator<Item = &crate::process_function::ProcessFunctionRegistration> {
        let functions = self.process_functions.values();
        functions.filter(|function| {
            self.process_function_publishing(&function.output_name)
                .is_none()
        })
    }

    /// The streams that the catalog holds of the function whose main output is `main_output`.
    pub(crate) fn published_process_streams(&self, main_output: &str) -> Vec<String> {
        let published = self.process_streams.iter();
        published
            .filter(|(_, stream)| stream.main_output == main_output)
            .map(|(stream, _)| stream.clone())
            .collect()
    }

    /// The output of a process function that the catalog holds as `stream`.
    pub(crate) fn process_output(
        &self,
        stream: &str,
    ) -> Option<crate::process_function::OutputStream> {
        let main_output = self.process_function_of(stream)?;
        let mut outputs = self.process_functions.get(main_output)?.output_streams();
        outputs.find(|output| output.name == stream)
    }

    /// The event time that an output of a process function carries. Dead letters carry none.
    pub(crate) fn process_event_time(&self, stream: &str) -> Option<EventTime> {
        Some(EventTime {
            column: self.process_output(stream)?.event_time_column?,
            max_out_of_orderness: self.process_streams.get(stream)?.max_out_of_orderness,
            origin: EventTimeOrigin::ProcessFunction,
        })
    }

    /// What a stream of a process function reads: the function's input, for the main output, or the
    /// main output, for each other one.
    pub(crate) fn process_stream_input(&self, stream: &str) -> Option<String> {
        let main_output = self.process_function_of(stream)?;
        if stream != main_output {
            return Some(main_output.to_owned());
        }
        self.process_function_input(stream).map(str::to_owned)
    }

    /// The input of the process function that publishes `stream`.
    pub(crate) fn process_function_input(&self, stream: &str) -> Option<&str> {
        let function = self
            .process_functions
            .get(self.process_function_of(stream)?)?;
        Some(&function.input_name)
    }

    /// The sources whose rows reach `input`, itself a source or a stream, and the tables that the
    /// streams between them read.
    pub(crate) fn sources_and_tables_below(&self, input: &str) -> BTreeSet<String> {
        let mut roots = BTreeSet::new();
        let mut seen = std::collections::HashSet::new();
        let mut inputs = vec![input.to_owned()];
        while let Some(input) = inputs.pop() {
            if !seen.insert(input.clone()) {
                continue;
            }
            if let Some(upstream) = self.process_stream_input(&input) {
                inputs.push(upstream);
            } else if let Some(stream) = self.streams.get(&input) {
                inputs.extend(stream.input_names());
            } else {
                roots.insert(input);
            }
        }
        roots
    }

    /// Bind the complete replayed inventory to its authoritative order and incarnations.
    pub(crate) fn apply_catalog_generations(
        &mut self,
        entries: &[laminar_core::catalog::CatalogManifestEntry],
    ) -> Result<(), DbError> {
        use laminar_core::catalog::CatalogObjectKind;
        if entries.len() != self.ddl_store.len()
            || entries
                .iter()
                .any(|entry| self.get_ddl(&entry.canonical_name) != Some(entry.ddl.as_str()))
        {
            return Err(DbError::Checkpoint(
                "replayed definitions differ from the complete catalog manifest".into(),
            ));
        }
        for entry in entries {
            if let Some(source) = self.sources.get_mut(&entry.canonical_name) {
                source.schema_binding.clone_from(&entry.schema_binding);
            }
            if let Some(sink) = self.sinks.get_mut(&entry.canonical_name) {
                sink.schema_binding.clone_from(&entry.schema_binding);
            }
            if let Some(table) = self.tables.get_mut(&entry.canonical_name) {
                table.schema_binding.clone_from(&entry.schema_binding);
                table.catalog_generation = entry.catalog_generation;
            }
            if entry.kind == CatalogObjectKind::Stream
                && self.process_function_of(&entry.canonical_name).is_some()
            {
                if entry.catalog_generation != 1 {
                    return Err(DbError::Checkpoint(
                        "process binding catalog generation is immutable".into(),
                    ));
                }
                continue;
            }
            // Programmatic sources live in the catalog bridge rather than connector registrations.
            // They have only the original incarnation and remain outside migration admission.
            if entry.kind == CatalogObjectKind::Source
                && entry.catalog_generation == 1
                && !self.sources.contains_key(&entry.canonical_name)
            {
                continue;
            }
            let generation = match entry.kind {
                CatalogObjectKind::Source => self
                    .sources
                    .get_mut(&entry.canonical_name)
                    .map(|source| &mut source.catalog_generation),
                CatalogObjectKind::Sink => self
                    .sinks
                    .get_mut(&entry.canonical_name)
                    .map(|sink| &mut sink.catalog_generation),
                CatalogObjectKind::Stream | CatalogObjectKind::MaterializedView => self
                    .streams
                    .get_mut(&entry.canonical_name)
                    .map(|stream| &mut stream.catalog_generation),
                CatalogObjectKind::Table | CatalogObjectKind::LookupTable => continue,
            }
            .ok_or_else(|| {
                DbError::Checkpoint(format!(
                    "catalog manifest object '{}' was not registered during replay",
                    entry.canonical_name
                ))
            })?;
            *generation = entry.catalog_generation;
            for stage in self.streams.values_mut().filter(|stream| {
                crate::sql_analysis::stage_owner(&stream.name) == Some(&entry.canonical_name)
            }) {
                stage.catalog_generation = entry.catalog_generation;
            }
        }
        self.ddl_order = entries
            .iter()
            .map(|entry| entry.canonical_name.clone())
            .collect();
        Ok(())
    }

    /// Publish the runtime-bound subscription certificates after complete startup binding.
    #[cfg(feature = "cluster")]
    pub(crate) fn install_stream_subscription_certificates(
        &mut self,
        bound: &HashMap<String, StreamRegistration>,
    ) -> Result<(), DbError> {
        if self.streams.len() != bound.len() {
            return Err(DbError::InvalidOperation(
                "stream registrations changed while binding subscription certificates".into(),
            ));
        }
        for (name, candidate) in bound {
            let registered = self.streams.get(name).ok_or_else(|| {
                DbError::InvalidOperation(format!(
                    "stream registration '{name}' disappeared during subscription binding"
                ))
            })?;
            if registered.catalog_generation != candidate.catalog_generation
                || registered.query_sql != candidate.query_sql
                || registered.subscription_output != candidate.subscription_output
            {
                return Err(DbError::InvalidOperation(format!(
                    "stream registration '{name}' changed during subscription binding"
                )));
            }
        }
        self.streams.clone_from(bound);
        Ok(())
    }

    /// Returns `true` if it existed.
    pub fn unregister_source(&mut self, name: &str) -> bool {
        self.remove_ddl(name);
        self.sources.remove(name).is_some()
    }

    /// Returns `true` if it existed.
    pub fn unregister_sink(&mut self, name: &str) -> bool {
        self.remove_ddl(name);
        self.sinks.remove(name).is_some()
    }

    /// Returns `true` if it existed.
    pub fn unregister_stream(&mut self, name: &str) -> bool {
        self.remove_ddl(name);
        let sql = self.streams.remove(name).is_some();
        let process = self.process_streams.remove(name).is_some();
        sql || process
    }

    /// Forget the function whose main output is `main_output`, which was dropped.
    pub(crate) fn unregister_process_function(&mut self, main_output: &str) {
        self.process_functions.remove(main_output);
    }

    pub fn register_table(&mut self, reg: TableRegistration) {
        self.tables.insert(reg.name.clone(), reg);
    }

    /// Returns `true` if it existed.
    pub fn unregister_table(&mut self, name: &str) -> bool {
        self.remove_ddl(name);
        self.tables.remove(name).is_some()
    }

    pub fn tables(&self) -> &HashMap<String, TableRegistration> {
        &self.tables
    }

    /// True if any registration has a non-`None` connector type.
    pub fn has_external_connectors(&self) -> bool {
        self.sources.values().any(|s| s.connector_type.is_some())
            || self.sinks.values().any(|s| s.connector_type.is_some())
            || self.tables.values().any(|t| t.connector_type.is_some())
    }

    pub fn sources(&self) -> &HashMap<String, SourceRegistration> {
        &self.sources
    }

    pub fn sinks(&self) -> &HashMap<String, SinkRegistration> {
        &self.sinks
    }

    pub fn streams(&self) -> &HashMap<String, StreamRegistration> {
        &self.streams
    }

    pub(crate) fn process_functions(
        &self,
    ) -> &BTreeMap<String, crate::process_function::ProcessFunctionRegistration> {
        &self.process_functions
    }
}

#[cfg(test)]
impl ConnectorManager {
    pub fn table_names(&self) -> Vec<String> {
        self.tables.keys().cloned().collect()
    }

    pub fn source_names(&self) -> Vec<String> {
        self.sources.keys().cloned().collect()
    }

    pub fn sink_names(&self) -> Vec<String> {
        self.sinks.keys().cloned().collect()
    }

    pub fn stream_names(&self) -> Vec<String> {
        self.streams.keys().cloned().collect()
    }

    pub fn get_source(&self, name: &str) -> Option<&SourceRegistration> {
        self.sources.get(name)
    }

    pub fn get_sink(&self, name: &str) -> Option<&SinkRegistration> {
        self.sinks.get(name)
    }

    pub fn registration_count(&self) -> usize {
        self.sources.len() + self.sinks.len() + self.streams.len() + self.tables.len()
    }

    pub fn clear(&mut self) {
        self.sources.clear();
        self.sinks.clear();
        self.streams.clear();
        self.tables.clear();
        self.ddl_store.clear();
        self.ddl_order.clear();
    }
}

impl Default for ConnectorManager {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ConnectorManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorManager")
            .field("sources", &self.sources.len())
            .field("sinks", &self.sinks.len())
            .field("streams", &self.streams.len())
            .field("process_functions", &self.process_functions.len())
            .field("process_streams", &self.process_streams.len())
            .field("tables", &self.tables.len())
            .field("ddl_entries", &self.ddl_store.len())
            .field("ddl_order", &self.ddl_order.len())
            .finish()
    }
}

#[cfg(test)]
mod tests;
