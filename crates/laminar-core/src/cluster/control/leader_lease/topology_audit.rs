//! Verify one journaled operation against every immutable record and artifact it references.

use std::future::Future;

use futures::future::BoxFuture;
use futures::{stream, FutureExt, StreamExt, TryFutureExt, TryStreamExt};

use super::{
    read_authority_record, CatalogManifest, LeaderLeaseStore, LeaseError,
    TOPOLOGY_SUBMISSION_RECORD_VERSION,
};
use crate::cluster::control::controller::CONTROL_ROSTER_IO_CONCURRENCY;
use crate::cluster::control::topology::{
    ClusterTopologyValidation, TopologyAdmissionPlan, TopologyAdmissionStatus, TopologyError,
    TopologyMigrationRoot, TOPOLOGY_SUBMISSION_PROTOCOL_VERSION,
};

/// Journaled operations audited at once.
pub(super) const JOURNAL_AUDIT_CONCURRENCY: usize = 8;

/// Catalogs an admitted plan binds, and the descriptor that certifies the change between them.
pub(super) struct AdmittedTopologyCatalogs {
    pub(super) parent: CatalogManifest,
    pub(super) target: CatalogManifest,
    pub(super) descriptor: Option<ClusterTopologyValidation>,
}

/// Immutable content behind one journaled operation, as its audit verified it.
pub(super) struct AuditedTopologyOperation {
    pub(super) plan: TopologyAdmissionPlan,
    pub(super) catalogs: AdmittedTopologyCatalogs,
    pub(super) root: Option<TopologyMigrationRoot>,
}

fn topology_lease_error(error: TopologyError) -> LeaseError {
    match error {
        TopologyError::Authority(error) => error,
        error => LeaseError::Invalid(error.to_string()),
    }
}

/// Run one read per roster member or journal receipt, a bounded number at once, in order.
pub(super) fn read_roster<'a, T: Send + 'a, E: Send + 'a>(
    reads: impl IntoIterator<Item = impl Future<Output = Result<T, E>> + Send + 'a>,
) -> BoxFuture<'a, Result<Vec<T>, E>> {
    let reads = reads.into_iter().collect::<Vec<_>>();
    stream::iter(reads)
        .buffered(CONTROL_ROSTER_IO_CONCURRENCY)
        .try_collect()
        .boxed()
}

impl LeaderLeaseStore {
    pub(super) async fn load_topology_catalogs(
        &self,
        plan: &TopologyAdmissionPlan,
    ) -> Result<AdmittedTopologyCatalogs, TopologyError> {
        let (parent, target, descriptor) = tokio::try_join!(
            self.load_catalog_manifest(&plan.parent_manifest)
                .err_into::<TopologyError>(),
            self.load_catalog_manifest(&plan.target_manifest).err_into(),
            async {
                match &plan.compatibility {
                    Some(reference) => self.load_topology_compatibility(reference).await.map(Some),
                    None => Ok(None),
                }
            },
        )?;
        if let Some(descriptor) = &descriptor {
            if descriptor.parent_version != plan.expected_parent
                || descriptor.parent_manifest != plan.parent_manifest
                || descriptor.target_manifest != plan.target_manifest
            {
                return Err(TopologyError::Invalid(
                    "descriptor is not bound to the admitted catalog parent/target".into(),
                ));
            }
            descriptor.validate_catalogs(&parent, &target)?;
        }
        Ok(AdmittedTopologyCatalogs {
            parent,
            target,
            descriptor,
        })
    }

    /// Boxed, since callers join it with other reads and would each hold all of its reads inline.
    pub(super) fn audit_topology_operation<'a>(
        &'a self,
        operation: &'a TopologyAdmissionStatus,
    ) -> BoxFuture<'a, Result<AuditedTopologyOperation, LeaseError>> {
        Box::pin(async move {
            let plan = self
                .load_topology_plan(&operation.plan)
                .await
                .map_err(topology_lease_error)?;
            if plan.operation_id != operation.operation_id
                || plan
                    .assignment
                    .participant_incarnation(operation.admitted_by.owner.node_id)
                    != Some(operation.admitted_by.owner.boot_id)
            {
                return Err(LeaseError::Invalid(
                    "topology request differs from its retained payload".into(),
                ));
            }
            if operation.cut.as_ref().is_some_and(|cut| {
                cut.inventory.assignment_fence.as_ref() != Some(&plan.assignment)
            }) {
                return Err(LeaseError::Invalid(
                    "topology cut changed its frozen assignment".into(),
                ));
            }
            let catalogs = self
                .load_topology_catalogs(&plan)
                .await
                .map_err(topology_lease_error)?;
            let descriptor = catalogs.descriptor.as_ref();
            let (root, (), (), (), (), (), _) = tokio::try_join!(
                self.audit_topology_migration_root(operation, &plan, descriptor)
                    .map_err(topology_lease_error),
                self.audit_topology_preparation(operation, &plan, descriptor)
                    .map_err(topology_lease_error),
                self.audit_topology_cut(operation),
                self.audit_topology_target_preparations(operation),
                self.audit_topology_commit(operation, &plan),
                self.audit_topology_activation(operation),
                read_roster(
                    [operation.admitted_sequence, operation.status_sequence]
                        .map(|sequence| self.audit_topology_anchor(operation, &plan, sequence)),
                ),
            )?;
            Ok(AuditedTopologyOperation {
                plan,
                catalogs,
                root,
            })
        })
    }

    /// Audit the operations that changed since this process last found the journal intact.
    pub(super) async fn audit_changed_topology_operations(
        &self,
        operations: &[TopologyAdmissionStatus],
    ) -> Result<(), LeaseError> {
        let audited = self.audited_topology_operations.lock().clone();
        let audits = operations
            .iter()
            .filter(|operation| !audited.contains(operation))
            .map(|operation| self.audit_topology_operation(operation))
            .collect::<Vec<_>>();
        stream::iter(audits)
            .buffer_unordered(JOURNAL_AUDIT_CONCURRENCY)
            .try_for_each(|_| std::future::ready(Ok(())))
            .await?;
        *self.audited_topology_operations.lock() = operations.to_vec();
        Ok(())
    }

    async fn audit_topology_anchor(
        &self,
        operation: &TopologyAdmissionStatus,
        plan: &TopologyAdmissionPlan,
        sequence: u64,
    ) -> Result<(), LeaseError> {
        let record = read_authority_record(self.store.as_ref(), sequence)
            .await?
            .ok_or_else(|| {
                LeaseError::Invalid("topology operation authority anchor is missing".into())
            })?;
        if plan.protocol_version == TOPOLOGY_SUBMISSION_PROTOCOL_VERSION
            && record.version < TOPOLOGY_SUBMISSION_RECORD_VERSION
        {
            return Err(LeaseError::Invalid(
                "public topology plan is missing its authority format 23 gate".into(),
            ));
        }
        let anchored = record
            .topology_operations
            .iter()
            .find(|entry| entry.operation_id == operation.operation_id)
            .ok_or_else(|| {
                LeaseError::Invalid("topology operation is absent from its authority anchor".into())
            })?;
        let valid = if sequence == operation.admitted_sequence {
            anchored.is_planned()
                && anchored.admitted_sequence == sequence
                && anchored.plan == operation.plan
                && anchored.admitted_by == operation.admitted_by
                && anchored
                    .preparation
                    .as_ref()
                    .map(|preparation| &preparation.compatibility)
                    == operation
                        .preparation
                        .as_ref()
                        .map(|preparation| &preparation.compatibility)
                && record.topology_baseline.as_ref().is_some_and(|baseline| {
                    record.committed_topology_identity()
                        == Some((plan.expected_parent, &plan.parent_manifest))
                        && operation
                            .cut
                            .as_ref()
                            .is_none_or(|cut| cut.inventory.deployment_id == baseline.deployment_id)
                })
        } else {
            anchored == operation
        };
        if !valid {
            return Err(LeaseError::Invalid(
                "topology operation differs from its retained authority anchor".into(),
            ));
        }
        Ok(())
    }
}
