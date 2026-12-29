//! The topology a configuration defines, applied before the first start.

use std::sync::Arc;

use tracing::info;

use laminar_db::{LaminarDB, TopologyDeclaration};

use super::{lookup_to_ddl, pipeline_to_ddl, sink_to_ddl, source_to_ddl, ServerError};
use crate::config::{ConfigTopology, ServerConfig};

/// The section of a definition that `source_sql` of a `[[process_function]]` gives.
const PROCESS_SOURCE: &str = "process source";

/// One definition of the configuration.
struct ConfigDefinition {
    section: &'static str,
    name: String,
    sql: String,
}

/// The definitions of the `[[source]]`, `[[process_function]]`, `[[lookup]]`, `[[pipeline]]` and
/// `[[sink]]` sections and the `sql` field, in the order they are created.
fn config_definitions(config: &ServerConfig) -> Result<Vec<ConfigDefinition>, ServerError> {
    let definition = |section, name: &str, sql| ConfigDefinition {
        section,
        name: name.to_owned(),
        sql,
    };
    let mut definitions = Vec::new();
    for source in &config.sources {
        definitions.push(definition("source", &source.name, source_to_ddl(source)));
    }
    for function in &config.process_functions {
        definitions.push(definition(
            PROCESS_SOURCE,
            &function.source,
            function.source_sql.clone(),
        ));
    }
    for lookup in &config.lookups {
        definitions.push(definition("lookup", &lookup.name, lookup_to_ddl(lookup)?));
    }
    for pipeline in &config.pipelines {
        definitions.push(definition(
            "pipeline",
            &pipeline.name,
            pipeline_to_ddl(pipeline),
        ));
    }
    for sink in &config.sinks {
        definitions.push(definition("sink", &sink.name, sink_to_ddl(sink)));
    }
    if let Some(sql) = config.sql.as_deref().map(str::trim) {
        if !sql.is_empty() {
            let name = sql.chars().take(80).collect::<String>();
            definitions.push(definition("sql", &name, sql.to_owned()));
        }
    }
    Ok(definitions)
}

/// The configuration's definitions as one script, the topology it declares.
pub(crate) fn config_declaration(config: &ServerConfig) -> Result<String, ServerError> {
    Ok(config_definitions(config)?
        .into_iter()
        .map(|definition| definition.sql)
        .collect::<Vec<_>>()
        // A trailing line comment must not swallow the separator.
        .join("\n;\n"))
}

/// Apply the configuration's definitions before the first start. With `config_topology =
/// "migrate"`, a checkpointed database first migrates to the topology they declare; the start
/// then runs it, and the definitions are not issued again.
pub(crate) async fn apply_config_topology(
    db: &Arc<LaminarDB>,
    config: &ServerConfig,
) -> Result<(), ServerError> {
    if config.server.config_topology == ConfigTopology::Migrate {
        let declaration = db
            .declare_topology(&config_declaration(config)?)
            .await
            .map_err(|source| ServerError::Ddl {
                section: "server.config_topology".into(),
                name: "migrate".into(),
                source: Box::new(source),
            })?;
        if let TopologyDeclaration::Migrated(receipt) = declaration {
            info!(
                catalog_version = receipt.catalog_version,
                parent_epoch = receipt.parent_epoch,
                "Migrated the topology to the configuration"
            );
            return Ok(());
        }
    }
    execute_config_ddl(db, config, false).await
}

/// Execute DDL for all config sections (sources, lookups, pipelines, sinks, raw SQL).
pub(crate) async fn execute_config_ddl(
    db: &LaminarDB,
    config: &ServerConfig,
    cluster_bootstrap: bool,
) -> Result<(), ServerError> {
    let definitions = config_definitions(config)?;
    #[cfg(feature = "cluster")]
    if cluster_bootstrap {
        let mut sql = Vec::new();
        for definition in definitions {
            sql.push(definition.sql);
            let mut functions = config.process_functions.iter();
            let function = functions.find(|function| {
                definition.section == PROCESS_SOURCE && function.source == definition.name
            });
            if let Some(function) = function {
                let outputs = db.process_function_bootstrap_sql(&function.output);
                sql.extend(outputs.map_err(|source| ServerError::Ddl {
                    section: "process binding".into(),
                    name: function.output.clone(),
                    source: Box::new(source),
                })?);
            }
        }
        db.execute_cluster_bootstrap_batch(&sql)
            .await
            .map_err(|source| ServerError::Ddl {
                section: "cluster catalog".to_string(),
                name: "startup inventory".to_string(),
                source: Box::new(source),
            })?;
        info!(entries = sql.len(), "Sealed cluster catalog inventory");
        return Ok(());
    }
    #[cfg(not(feature = "cluster"))]
    let _ = cluster_bootstrap;

    for ConfigDefinition { section, name, sql } in definitions {
        db.execute(&sql).await.map_err(|source| ServerError::Ddl {
            section: section.to_string(),
            name: name.clone(),
            source: Box::new(source),
        })?;
        info!(section, %name, "Applied configuration DDL");
    }
    Ok(())
}
