//! Destinations of the sinks that a change adds, checked while the parent topology still runs.

use futures::future::join_all;
use laminar_core::cluster::control::{CatalogObjectKind, TopologyError};

use super::planning::CompiledTopology;
use super::{ClusterTopologyObjectPlan, ClusterTopologyObjectTransition, DbError};

impl CompiledTopology {
    /// Confirm that every added sink's destination accepts it. The migration opens its sinks after
    /// its Commit, where a refusal would hold the whole cluster.
    pub(super) async fn check_added_sinks(&self) -> Result<(), DbError> {
        let added = self.validation.objects.iter().filter(|o| is_new_sink(o));
        // Every check runs to its end: a Kafka client dropped in the middle of one blocks its worker.
        let checks = join_all(added.map(|sink| self.check_sink(&sink.name))).await;
        checks.into_iter().collect()
    }

    async fn check_sink(&self, name: &str) -> Result<(), DbError> {
        let registration = self
            .catalog
            .connector_manager
            .lock()
            .sinks()
            .get(name)
            .cloned()
            .ok_or_else(|| {
                TopologyError::Invalid(format!("new sink '{name}' has no configured connector"))
            })?;
        let config = crate::connector_manager::build_sink_config(
            &registration,
            self.catalog.config.delivery_guarantee,
        )?;
        let mut sink = self.catalog.connector_registry.create_sink(&config, None)?;
        sink.check_destination(&config).await.map_err(|error| {
            TopologyError::Unsupported(format!("sink '{name}' cannot start: {error}")).into()
        })
    }
}

fn is_new_sink(object: &ClusterTopologyObjectPlan) -> bool {
    object.kind == CatalogObjectKind::Sink
        && object.transition == ClusterTopologyObjectTransition::AddFutureOnly
}
