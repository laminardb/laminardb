//! Recovering a local topology migration's parent cut for the target pipeline.

use laminar_core::catalog::{
    operator_owner, CatalogObjectKind, LocalTopologyMigration, LocalTopologyTransition,
};
use laminar_core::checkpoint::StateFrameKey;

use super::RecoveredState;

impl RecoveredState {
    /// Keep what the target pipeline of `migration` continues from its parent cut: the kept
    /// sources' offsets, progress and watermarks, and the state of kept objects. Objects it adds
    /// start at the cut, its views from the kept changelogs' rows there.
    pub(crate) fn continue_topology_migration(&mut self, migration: &LocalTopologyMigration) {
        let kept_sources = migration.crossing.kept_source_names();
        let keeps_source = |name: &str| {
            kept_sources
                .binary_search_by(|kept| kept.as_str().cmp(name))
                .is_ok()
        };
        let committed = &mut self.committed;
        committed.source_names.retain(|name| keeps_source(name));
        committed
            .source_offsets
            .retain(|name, _| keeps_source(name));
        committed
            .channel_progress
            .retain(|channel| keeps_source(&channel.source_name));
        committed
            .source_watermarks
            .retain(|name, _| keeps_source(name));

        let names = |transition| {
            migration
                .objects_with(transition)
                .map(|object| object.name.clone())
                .collect()
        };
        self.added_at_cut = names(LocalTopologyTransition::Add);
        self.added_views_at_cut = migration
            .objects_with(LocalTopologyTransition::Add)
            .filter(|object| object.kind == CatalogObjectKind::MaterializedView)
            .map(|object| object.name.clone())
            .collect();
        self.removed_at_cut = names(LocalTopologyTransition::Remove);
        let removed_at_cut = &self.removed_at_cut;
        self.state_frames.retain(|frame| match &frame.key {
            StateFrameKey::OperatorWhole { operator_id }
            | StateFrameKey::Vnode { operator_id, .. } => !operator_id
                .strip_prefix("graph:")
                .is_some_and(|node| removed_at_cut.contains(operator_owner(node))),
        });
    }

    /// Whether an object continues its state from the recovered cut: not one a topology
    /// migration adds or removes there.
    pub(crate) fn restores_at_cut(&self, object: &str) -> bool {
        !self.added_at_cut.contains(object) && !self.removed_at_cut.contains(object)
    }
}
