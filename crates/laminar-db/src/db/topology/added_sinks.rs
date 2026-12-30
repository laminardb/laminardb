//! Targets of the sinks that a change adds, checked and created while the parent topology still
//! runs. The migration opens its sinks after its Commit, where a refusal would hold the whole
//! cluster.

use futures::future::try_join_all;
use laminar_core::cluster::control::{
    CatalogManifest, CatalogObjectKind, ClusterController, LeaderProof, TopologyError,
};

use crate::connector_manager::{build_sink_input_config, SinkRegistration};
use crate::pipeline_lifecycle::share_keyed_destination;

use super::planning::CompiledTopology;
use super::{ClusterTopologyObjectPlan, ClusterTopologyObjectTransition, DbError, LaminarDB};

impl CompiledTopology {
    /// Confirm that every added sink's target accepts it or, if it is still to be created, that
    /// nothing already rules it out.
    pub(super) async fn check_added_sinks(&self, database: &LaminarDB) -> Result<(), DbError> {
        let added = self.added_sinks()?;
        try_join_all(added.iter().map(|sink| self.check_sink(database, sink))).await?;
        Ok(())
    }

    /// [`Self::check_added_sinks`], with nothing left to create for them. An admitted change names
    /// each target by its identity, which no node may still have to choose.
    pub(super) async fn check_prepared_sinks(&self, database: &LaminarDB) -> Result<(), DbError> {
        if let Some(sink) = self.unprepared_sinks()?.first() {
            return Err(TopologyError::Invalid(format!(
                "sink '{}' was planned without the identity of its target",
                sink.name
            ))
            .into());
        }
        self.check_added_sinks(database).await
    }

    fn added_sinks(&self) -> Result<Vec<SinkRegistration>, DbError> {
        let manager = self.catalog.connector_manager.lock();
        let added = self.validation.objects.iter().filter(|o| is_new_sink(o));
        added
            .map(|sink| {
                manager.sinks().get(&sink.name).cloned().ok_or_else(|| {
                    let name = &sink.name;
                    TopologyError::Invalid(format!("new sink '{name}' has no configured connector"))
                        .into()
                })
            })
            .collect()
    }

    /// The added sinks whose table has to be created, or whose schema has to be registered.
    fn unprepared_sinks(&self) -> Result<Vec<SinkRegistration>, DbError> {
        let registry = &self.catalog.connector_registry;
        let mut sinks = self.added_sinks()?;
        sinks.retain(|sink| {
            let binding = sink.schema_binding.as_ref();
            binding.is_some_and(|binding| registry.sink_needs_preparation(binding))
        });
        Ok(sinks)
    }

    async fn check_sink(
        &self,
        database: &LaminarDB,
        registration: &SinkRegistration,
    ) -> Result<(), DbError> {
        let name = &registration.name;
        let input = self.schemas.get(&registration.input).ok_or_else(|| {
            TopologyError::Invalid(format!("input of new sink '{name}' has no planned schema"))
        })?;
        let delivery = self.catalog.config.delivery_guarantee;
        let config = build_sink_input_config(registration, delivery, input)?;
        let mut sink = self.catalog.connector_registry.create_sink(&config, None)?;
        let contract = sink.contract(&config)?;
        share_keyed_destination(database, sink.as_mut(), name, contract)?;
        sink.check_destination(&config).await.map_err(|error| {
            TopologyError::Unsupported(format!("sink '{name}' cannot start: {error}")).into()
        })
    }
}

impl LaminarDB {
    /// Create what the added sinks of a planned change still lack, then compile the change again
    /// for the targets that are there now. A change that is not admitted afterwards leaves them,
    /// and a retry uses them.
    pub(super) async fn prepare_added_sinks(
        &self,
        planned: CompiledTopology,
        controller: &ClusterController,
        proof: &LeaderProof,
    ) -> Result<CompiledTopology, DbError> {
        let unprepared = planned.unprepared_sinks()?;
        if unprepared.is_empty() {
            return Ok(planned);
        }
        for sink in &unprepared {
            if !controller.proof_is_live(proof) {
                return Err(TopologyError::Fenced.into());
            }
            let prepared = planned.catalog.prepare_registered_sink(sink).await;
            prepared.map_err(|error| {
                TopologyError::Unsupported(format!(
                    "sink '{}' cannot create its target: {error}",
                    sink.name
                ))
            })?;
        }
        let target = CatalogManifest::new(planned.catalog.catalog_manifest_inventory()?)
            .map_err(TopologyError::from)?;
        let prepared = self
            .compile_cluster_topology_change(
                planned.validation.parent_version,
                &planned.validation.statements,
                Some(&target),
            )
            .await?;
        prepared.check_prepared_sinks(self).await?;
        Ok(prepared)
    }
}

fn is_new_sink(object: &ClusterTopologyObjectPlan) -> bool {
    object.kind == CatalogObjectKind::Sink
        && object.transition == ClusterTopologyObjectTransition::AddFutureOnly
}
