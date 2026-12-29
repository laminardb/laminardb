//! Which sources may feed a process function.
#![allow(clippy::disallowed_types)] // connector-manager registration maps are cold path

use std::collections::HashMap;

use laminar_connectors::connector::{DeliveryGuarantee, SourceContract, SourceInputMode};

use super::ProcessFunctionRegistration;
use crate::connector_manager::SourceRegistration;
use crate::{DbError, LaminarDB};

impl LaminarDB {
    pub(crate) fn admit_registered_process_source(
        &self,
        output_name: &str,
        source_name: &str,
        sources: &HashMap<String, SourceRegistration>,
    ) -> Result<(), DbError> {
        if self.config.delivery_guarantee == DeliveryGuarantee::BestEffort {
            return Ok(());
        }
        let (contract, _) = self
            .resolve_registered_source_contract(source_name, sources)?
            .ok_or_else(|| {
                DbError::Unsupported(format!(
                    "process function '{output_name}' requires a connector source: rows pushed into \
                     '{source_name}' cannot be replayed"
                ))
            })?;
        admit_process_source(output_name, source_name, contract)
    }

    pub(crate) fn admit_registered_process_sources(
        &self,
        registrations: &[ProcessFunctionRegistration],
        sources: &HashMap<String, SourceRegistration>,
    ) -> Result<(), DbError> {
        if self.is_cluster_runtime() {
            self.require_cataloged_process_outputs()?;
        }
        let mut registrations = registrations.iter().collect::<Vec<_>>();
        registrations.sort_unstable_by_key(|registration| &registration.output_name);
        for registration in registrations {
            if self.catalog.get_source(&registration.source_name).is_none() {
                return Err(DbError::InvalidOperation(format!(
                    "process function '{}' reads source '{}', which does not exist",
                    registration.output_name, registration.source_name
                )));
            }
            self.admit_registered_process_source(
                &registration.output_name,
                &registration.source_name,
                sources,
            )?;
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

fn admit_process_source(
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
            let result = admit_process_source("activity", "events", contract);
            assert_eq!(result.is_ok(), admitted, "{contract:?}: {result:?}");
        }
    }
}
