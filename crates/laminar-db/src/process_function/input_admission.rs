//! What a process function may read.

use arrow_schema::Schema;
use laminar_connectors::connector::{DeliveryGuarantee, SourceContract, SourceInputMode};
use laminar_core::catalog::CatalogObjectKind;

use super::schema::has_same_columns;
use super::{ProcessFunctionDescriptor, ProcessFunctionRegistration};
use crate::db::exact_table_reference;
use crate::exchange_plan::{source_event_time, EventTime, EventTimeOrigin};
use crate::{DbError, LaminarDB};

impl LaminarDB {
    /// Require that each of `functions` can read `input`, which the catalog holds.
    pub(super) async fn admit_process_input(
        &self,
        input: &str,
        functions: &[ProcessFunctionRegistration],
    ) -> Result<(), DbError> {
        if functions.is_empty() {
            return Ok(());
        }
        if self.catalog.get_source(input).is_some() {
            return functions
                .iter()
                .try_for_each(|function| self.admit_process_source(function));
        }
        let kind = self.catalog_namespace.lock().get(input).copied();
        if kind != Some(CatalogObjectKind::Stream) {
            return Err(neither_source_nor_stream(&functions[0]));
        }
        let event_time = self.input_event_time(input).await?;
        let provider = self
            .ctx
            .table_provider(exact_table_reference(input))
            .await?;
        functions.iter().try_for_each(|function| {
            self.admit_process_stream(function, event_time.as_ref(), &provider.schema())
        })
    }

    pub(super) fn admit_process_source(
        &self,
        function: &ProcessFunctionRegistration,
    ) -> Result<(), DbError> {
        let ProcessFunctionRegistration {
            output_name,
            input_name,
            descriptor,
            ..
        } = function;
        let source = self.catalog.get_source(input_name).ok_or_else(|| {
            DbError::Unsupported(format!(
                "process function '{output_name}' reads '{input_name}', which is not a source: in \
                 a cluster a process function reads a source"
            ))
        })?;
        self.admit_sources_below([function])?;
        if source.schema.as_ref() != descriptor.input_schema.as_ref() {
            return Err(DbError::InvalidOperation(
                "process descriptor input schema differs from its source".into(),
            ));
        }
        let is_ordered = source_event_time(&source)
            .is_some_and(|event_time| event_time.column == descriptor.event_time_column);
        if !is_ordered || !source.primary_key.is_empty() {
            return Err(DbError::Unsupported(
                "process source requires an append-only event-time watermark on the declared column"
                    .into(),
            ));
        }
        Ok(())
    }

    fn admit_process_stream(
        &self,
        function: &ProcessFunctionRegistration,
        event_time: Option<&EventTime>,
        schema: &Schema,
    ) -> Result<(), DbError> {
        let ProcessFunctionRegistration {
            output_name,
            input_name,
            descriptor,
            ..
        } = function;
        let refuse = |reason: String| {
            Err(DbError::Unsupported(format!(
                "process function '{output_name}' cannot read '{input_name}': {reason}"
            )))
        };
        let column = &descriptor.event_time_column;
        let Some(event_time) = event_time.filter(|event_time| event_time.column == *column) else {
            return refuse(format!(
                "it is not an append-only stream that carries event time on '{column}'"
            ));
        };
        if !descriptor.can_read(schema, event_time) {
            return refuse(format!(
                "its columns ({}) do not fit the input schema ({})",
                column_list(schema),
                column_list(&descriptor.input_schema)
            ));
        }
        self.admit_sources_below([function])
    }

    /// Check the registered functions as a start does: each of them has its input, and the sources
    /// below it can serve the delivery guarantee.
    pub(crate) fn admit_registered_process_functions(&self) -> Result<(), DbError> {
        if self.is_cluster_runtime() {
            self.require_cataloged_process_outputs()?;
        }
        let kinds = self.catalog_namespace.lock().clone();
        let (functions, waiting) = {
            let manager = self.connector_manager.lock();
            let waiting = manager.waiting_process_functions().cloned();
            (manager.process_functions().clone(), Vec::from_iter(waiting))
        };
        for function in &waiting {
            if kinds.contains_key(&function.input_name) {
                return Err(neither_source_nor_stream(function));
            }
        }
        if !waiting.is_empty() {
            let inputs = waiting
                .iter()
                .map(|function| {
                    format!("'{}' reads '{}'", function.output_name, function.input_name)
                })
                .collect::<Vec<_>>();
            return Err(DbError::InvalidOperation(format!(
                "a process function reads a source or a stream that does not exist: {}",
                inputs.join(", ")
            )));
        }
        self.admit_sources_below(functions.values())
    }

    /// Require that every source whose rows reach one of `functions` can serve the delivery
    /// guarantee.
    fn admit_sources_below<'a>(
        &self,
        functions: impl IntoIterator<Item = &'a ProcessFunctionRegistration>,
    ) -> Result<(), DbError> {
        if self.config.delivery_guarantee == DeliveryGuarantee::BestEffort {
            return Ok(());
        }
        let kinds = self.catalog_namespace.lock().clone();
        let is_table = |name: &String| {
            let kind = kinds.get(name);
            matches!(
                kind,
                Some(CatalogObjectKind::Table | CatalogObjectKind::LookupTable)
            )
        };
        let manager = self.connector_manager.lock();
        for function in functions {
            let output_name = &function.output_name;
            let mut sources = manager.sources_and_tables_below(&function.input_name);
            sources.retain(|name| !is_table(name));
            for name in sources {
                let (contract, _) = self
                    .resolve_registered_source_contract(&name, manager.sources())?
                    .ok_or_else(|| {
                        DbError::Unsupported(format!(
                            "process function '{output_name}' requires a connector source: rows \
                             pushed into '{name}' cannot be replayed"
                        ))
                    })?;
                admit_source_contract(output_name, &name, contract)?;
            }
        }
        Ok(())
    }

    /// Require that the catalog of the cluster defines every output of every function.
    pub(crate) fn require_cataloged_process_outputs(&self) -> Result<(), DbError> {
        let manager = self.connector_manager.lock();
        let functions = manager.process_functions().values();
        let missing = functions
            .flat_map(|function| {
                let streams = function.output_streams();
                streams.map(|stream| (stream.name, &function.output_name))
            })
            .filter(|(stream, _)| manager.process_function_of(stream).is_none())
            .min();
        match missing {
            Some((stream, function)) => Err(DbError::Unsupported(format!(
                "the catalog of the cluster lacks output '{stream}' of process function \
                 '{function}': its first start must define every output, and a new output needs a \
                 new checkpoint location"
            ))),
            None => Ok(()),
        }
    }
}

impl ProcessFunctionDescriptor {
    /// Whether the rows of a stream fit the declared input: the same columns in their order, and no
    /// null in a required one. SQL types the bounds of a window as nullable, but none is ever null.
    fn can_read(&self, stream: &Schema, event_time: &EventTime) -> bool {
        let is_window_bound = |name: &str| {
            matches!(event_time.origin, EventTimeOrigin::Window(_)) && name == event_time.column
        };
        let mut columns = self.input_schema.fields().iter().zip(stream.fields());
        has_same_columns(stream, &self.input_schema)
            && columns.all(|(declared, column)| {
                declared.is_nullable() || !column.is_nullable() || is_window_bound(column.name())
            })
    }
}

fn neither_source_nor_stream(function: &ProcessFunctionRegistration) -> DbError {
    let ProcessFunctionRegistration {
        output_name,
        input_name,
        ..
    } = function;
    DbError::Unsupported(format!(
        "process function '{output_name}' cannot read '{input_name}': it is neither a source nor \
         a stream"
    ))
}

fn column_list(schema: &Schema) -> String {
    let columns = schema.fields().iter().map(|field| {
        let required = if field.is_nullable() { "" } else { " NOT NULL" };
        format!("{} {}{required}", field.name(), field.data_type())
    });
    columns.collect::<Vec<_>>().join(", ")
}

fn admit_source_contract(
    output_name: &str,
    source_name: &str,
    contract: SourceContract,
) -> Result<(), DbError> {
    let refuse = |reason: &str| {
        Err(DbError::Unsupported(format!(
            "process function '{output_name}' cannot read source '{source_name}': {reason}"
        )))
    };
    if !contract.supports_replay() {
        return refuse("the source cannot be replayed from a checkpoint");
    }
    if contract.input_mode != SourceInputMode::AppendOnly {
        return refuse("the source is not append-only");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use laminar_connectors::connector::{SourceConsistency, SourceTopology};

    use super::*;

    #[test]
    fn admission_requires_a_replayable_append_only_source() {
        let contract = |consistency, input_mode| {
            SourceContract::new(consistency, SourceTopology::Splittable, input_mode)
        };
        for (consistency, input_mode, admitted) in [
            (
                SourceConsistency::Replayable,
                SourceInputMode::AppendOnly,
                true,
            ),
            (
                SourceConsistency::CommitCoupled,
                SourceInputMode::AppendOnly,
                true,
            ),
            (
                SourceConsistency::Ephemeral,
                SourceInputMode::AppendOnly,
                false,
            ),
            (
                SourceConsistency::Replayable,
                SourceInputMode::KeyedUpsert,
                false,
            ),
        ] {
            let contract = contract(consistency, input_mode);
            let result = admit_source_contract("activity", "events", contract);
            assert_eq!(result.is_ok(), admitted, "{contract:?}: {result:?}");
        }
    }
}
