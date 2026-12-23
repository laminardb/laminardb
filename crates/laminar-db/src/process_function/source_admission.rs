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
        if self.config.delivery_guarantee != DeliveryGuarantee::AtLeastOnce {
            return Ok(());
        }
        let (contract, _) = self
            .resolve_registered_source_contract(source_name, sources)?
            .ok_or_else(|| {
                DbError::Unsupported(format!(
                    "at-least-once process function '{output_name}' requires a connector source: \
                     rows pushed into '{source_name}' cannot be replayed"
                ))
            })?;
        admit_process_source(
            output_name,
            source_name,
            contract,
            self.is_cluster_runtime(),
        )
    }

    pub(crate) fn admit_registered_process_sources(
        &self,
        registrations: &[ProcessFunctionRegistration],
        sources: &HashMap<String, SourceRegistration>,
    ) -> Result<(), DbError> {
        let mut registrations = registrations.iter().collect::<Vec<_>>();
        registrations.sort_unstable_by_key(|registration| &registration.output_name);
        for registration in registrations {
            if self.is_cluster_runtime()
                && self
                    .connector_manager
                    .lock()
                    .get_ddl(&registration.output_name)
                    .is_none()
            {
                return Err(DbError::Unsupported(
                    "cluster process binding must be included in startup catalog bootstrap".into(),
                ));
            }
            self.admit_registered_process_source(
                &registration.output_name,
                &registration.source_name,
                sources,
            )?;
        }
        Ok(())
    }

    /// Check the contract of the connector instance that is about to start, which may differ from
    /// the one resolved at registration.
    pub(crate) fn admit_instantiated_process_source(
        &self,
        source_name: &str,
        contract: SourceContract,
    ) -> Result<(), DbError> {
        if self.config.delivery_guarantee != DeliveryGuarantee::AtLeastOnce {
            return Ok(());
        }
        let manager = self.connector_manager.lock();
        let registration = manager
            .process_functions()
            .values()
            .filter(|registration| registration.source_name == source_name)
            .min_by_key(|registration| &registration.output_name);
        registration.map_or(Ok(()), |registration| {
            admit_process_source(
                &registration.output_name,
                source_name,
                contract,
                self.is_cluster_runtime(),
            )
        })
    }
}

fn admit_process_source(
    output_name: &str,
    source_name: &str,
    contract: SourceContract,
    is_cluster: bool,
) -> Result<(), DbError> {
    let refuse = |reason: &str| {
        Err(DbError::Unsupported(format!(
            "at-least-once process function '{output_name}' cannot read source '{source_name}': \
             {reason}"
        )))
    };
    if !contract.supports_replay() {
        return refuse("the source cannot be replayed from a checkpoint");
    }
    if contract.input_mode != SourceInputMode::AppendOnly {
        return refuse("the source is not append-only");
    }
    if is_cluster && !contract.supports_cluster_process_input() {
        return refuse("no connector source may feed a process function in a cluster yet");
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
            let result = admit_process_source("activity", "events", contract, false);
            assert_eq!(result.is_ok(), admitted, "{contract:?}: {result:?}");
            assert!(admit_process_source("activity", "events", contract, true).is_err());

            let fixture = laminar_connectors::testing::with_cluster_process_input(contract);
            let result = admit_process_source("activity", "events", fixture, true);
            assert_eq!(result.is_ok(), admitted, "{contract:?}: {result:?}");
        }
    }
}
