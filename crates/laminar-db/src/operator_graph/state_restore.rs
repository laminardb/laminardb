//! Strict checkpoint restoration through certified topology mappings.

use std::collections::BTreeSet;

use super::{DbError, FxHashMap, OperatorCheckpoint, OperatorGraph};
#[cfg(feature = "cluster")]
use crate::operator::capability::ManagedStateContract;

impl OperatorGraph {
    /// Restore independently checksummed whole-operator and vnode frames into a newly built graph.
    /// The graph is consumed so a late operator failure drops the partial image.
    #[cfg(test)]
    pub(crate) fn restore_state_frames(
        self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
        vnode_count: u32,
    ) -> Result<(Self, usize), DbError> {
        self.restore_state_frames_after(whole, vnodes, vnode_count, &BTreeSet::new())
    }

    /// Restore the frames of a recovered cut. Managed operators of objects a local topology
    /// migration added after the cut start empty, its views seeded from the kept changelogs they
    /// read; a seed is refused when `seed_can_fail_the_first_cycle`, since it would stop this
    /// start and every later one until the migrated pipeline commits.
    pub(crate) fn restore_recovered_frames(
        self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
        recovered: &crate::recovery_manager::RecoveredState,
        seed_can_fail_the_first_cycle: bool,
    ) -> Result<(Self, usize), DbError> {
        let (mut graph, restored) = self.restore_state_frames_after(
            whole,
            vnodes,
            u32::from(recovered.committed.vnode_count),
            &recovered.added_at_cut,
        )?;
        let seeds =
            graph.added_view_seeds(&recovered.added_views_at_cut, &recovered.added_at_cut)?;
        if seed_can_fail_the_first_cycle {
            if let Some(seed) = seeds.first() {
                return Err(DbError::Config(format!(
                    "{}; a topology migration added it, so start under the backpressure policy, \
                     or without a byte limit and with more than one buffered batch, until the \
                     migrated pipeline commits a checkpoint",
                    seed.fail_policy_conflict()
                )));
            }
        }
        graph.queue_view_seeds(seeds)?;
        Ok((graph, restored))
    }

    fn restore_state_frames_after(
        mut self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
        vnode_count: u32,
        added_at_cut: &BTreeSet<String>,
    ) -> Result<(Self, usize), DbError> {
        #[cfg(feature = "cluster")]
        let owned_vnodes = self.owned_vnodes_for_managed_state()?;
        #[cfg(not(feature = "cluster"))]
        let owned_vnodes = self.local_owned_vnodes_for_managed_state();
        let mut starting_empty = self.unrecorded_sql_aggregates(whole, vnodes);
        starting_empty.extend(self.managed_operators_of(added_at_cut).map(str::to_owned));
        let empty_at_cut: Vec<&str> = starting_empty.iter().map(String::as_str).collect();
        self.restore_state_frames_inner(
            whole,
            vnodes,
            vnode_count,
            owned_vnodes.as_deref().unwrap_or(&[]),
            &empty_at_cut,
        )
    }

    /// The first operator of `objects` whose state cannot start empty at a cut, with its
    /// implementation: one that retains state outside the managed SQL aggregate, window, process
    /// function and view result contracts. A lookup enrichment's state is only the input it has received and not
    /// yet enriched, which an operator added at the cut has none of.
    pub(crate) fn operator_unable_to_start_empty<'a>(
        &'a self,
        objects: &'a BTreeSet<String>,
    ) -> Option<(&'a str, crate::operator::capability::OperatorImplementation)> {
        use crate::operator::capability::{
            ManagedStateContract, OperatorImplementation, OperatorStateClass,
        };

        self.operators_of(objects)
            .find(|node| {
                node.capability.state_class != OperatorStateClass::Stateless
                    && node.capability.implementation != OperatorImplementation::LookupEnrich
                    && !matches!(
                        node.capability.managed_state,
                        Some(
                            ManagedStateContract::SqlAggregateV1
                                | ManagedStateContract::CoreWindowV1
                                | ManagedStateContract::ProcessFunctionV1
                                | ManagedStateContract::ViewResultV1
                        )
                    )
            })
            .map(|node| (&*node.name, node.capability.implementation))
    }

    /// Which of `objects` have an operator that retains state.
    pub(crate) fn objects_with_state(&self, objects: &BTreeSet<String>) -> BTreeSet<String> {
        use crate::operator::capability::OperatorStateClass;

        self.operators_of(objects)
            .filter(|node| node.capability.state_class != OperatorStateClass::Stateless)
            .map(|node| laminar_core::catalog::operator_owner(&node.name).to_owned())
            .collect()
    }

    fn operators_of<'a>(
        &'a self,
        objects: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = &'a super::GraphNode> + 'a {
        self.nodes.iter().filter(move |node| {
            !node.removed && objects.contains(laminar_core::catalog::operator_owner(&node.name))
        })
    }

    /// Managed operators of `objects`, including their internal stages.
    fn managed_operators_of<'a>(
        &'a self,
        objects: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = &'a str> + 'a {
        self.operators_of(objects)
            .filter(|node| node.capability.managed_state.is_some())
            .map(|node| &*node.name)
    }

    /// Aggregates planned by SQL a cluster rejects that the checkpoint holds no frame of: earlier
    /// releases did not checkpoint them, so they start empty.
    fn unrecorded_sql_aggregates(
        &self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
    ) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|node| {
                !node.removed
                    && node.capability.managed_state.is_some()
                    && node.capability.is_cluster_rejected_sql_query()
                    && !whole.iter().any(|(name, _)| name == &*node.name)
                    && !vnodes.iter().any(|(name, ..)| name == &*node.name)
            })
            .map(|node| {
                tracing::warn!(
                    operator = %node.name,
                    "checkpoint holds no state for this aggregate; it starts empty"
                );
                node.name.to_string()
            })
            .collect()
    }

    /// Restore an isolated graph using the frozen local roster from current migration authority.
    /// Existing fenced transport handles are decoding context; this grants no execution ownership.
    #[cfg(feature = "cluster")]
    pub(crate) fn restore_topology_state_frames(
        self,
        recovered: &crate::recovery_manager::RecoveredState,
        input: &laminar_core::cluster::control::TopologyRestoreInput,
    ) -> Result<(Self, usize), DbError> {
        use laminar_core::checkpoint::StateFrameKey;

        if self.pipeline_identity.as_ref() != Some(&input.descriptor().target_pipeline)
            || self.cluster_shuffle.as_ref().is_none_or(|scope| {
                scope.self_id.0 != input.process().participant.node_id
                    || scope.registry.versioned_snapshot().version()
                        != input.assignment().assignment_version
            })
        {
            return Err(DbError::Checkpoint(
                "topology preparation graph differs from its certified target/assignment context"
                    .into(),
            ));
        }
        recovered.validate_topology_assignment(input)?;
        let empty_at_cut = self.empty_state_at_cut(recovered, input)?;
        let empty_at_cut: Vec<&str> = empty_at_cut.iter().map(String::as_str).collect();
        let frames = select_topology_state_frames(recovered, input)?;
        let mut whole = Vec::new();
        let mut vnodes = Vec::new();
        for frame in &frames {
            let operator_id = match &frame.key {
                StateFrameKey::OperatorWhole { operator_id }
                | StateFrameKey::Vnode { operator_id, .. } => operator_id,
            };
            let name = operator_id
                .strip_prefix("graph:")
                .ok_or_else(|| {
                    DbError::Checkpoint("migration restore has no non-graph state mapping".into())
                })?
                .to_owned();
            match &frame.key {
                StateFrameKey::OperatorWhole { .. } => whole.push((name, frame.payload.clone())),
                StateFrameKey::Vnode { vnode, .. } => {
                    vnodes.push((name, u32::from(*vnode), frame.payload.clone()));
                }
            }
        }
        for node in self.nodes.iter().filter(|node| {
            !node.removed
                && node
                    .capability
                    .managed_state
                    .is_some_and(ManagedStateContract::has_whole_frame)
        }) {
            // Zero-vnode processes have no participant state manifest at the selected cut.
            if !input.owned_vnodes().is_empty()
                && !empty_at_cut.contains(&node.name.as_ref())
                && !whole.iter().any(|(name, _)| name == &*node.name)
            {
                return Err(DbError::Checkpoint(format!(
                    "managed operator '{}' has no committed channel/frontier state",
                    node.name
                )));
            }
        }
        let (mut graph, restored) = if recovered.reassigned {
            self.validate_restore_frame_roster(
                &whole,
                &vnodes,
                input.owned_vnodes(),
                &empty_at_cut,
            )?;
            self.restore_reassigned_vnode_state_inner(
                recovered
                    .committed
                    .assignment_fence
                    .as_ref()
                    .ok_or(laminar_core::cluster::control::TopologyError::Fenced)?,
                &recovered.predecessor_owners,
                input.assignment(),
                &frames.into_iter().cloned().collect::<Vec<_>>(),
                &empty_at_cut,
            )?
        } else {
            self.restore_state_frames_inner(
                &whole,
                &vnodes,
                input.plan().assignment.vnode_count,
                input.owned_vnodes(),
                &empty_at_cut,
            )?
        };
        graph.seed_views_at_cut(recovered, input)?;
        Ok((graph, restored))
    }

    /// Managed operators that start empty at the cut: those of objects added by the migration,
    /// with each split stream's stages and each view's result node, when restoring the parent's
    /// checkpoint; none at a target checkpoint.
    #[cfg(feature = "cluster")]
    fn empty_state_at_cut(
        &self,
        recovered: &crate::recovery_manager::RecoveredState,
        input: &laminar_core::cluster::control::TopologyRestoreInput,
    ) -> Result<Vec<String>, DbError> {
        use laminar_core::cluster::control::topology::ClusterTopologyObjectTransition;

        let descriptor = input.descriptor();
        if recovered.committed.pipeline_identity != descriptor.parent_pipeline {
            if recovered.committed.pipeline_identity == descriptor.target_pipeline {
                return Ok(Vec::new());
            }
            return Err(DbError::Checkpoint(
                "topology restore has a foreign checkpoint identity".into(),
            ));
        }
        let added: BTreeSet<String> = descriptor
            .objects
            .iter()
            .filter(|object| {
                object.transition == ClusterTopologyObjectTransition::AddFutureOnly
                    && object.initialization.starts_empty_at_cut()
                    && input
                        .root()
                        .future_only_objects
                        .binary_search(&object.name)
                        .is_ok()
            })
            .map(|object| object.name.clone())
            .collect();
        Ok(self
            .managed_operators_of(&added)
            .map(str::to_owned)
            .collect())
    }

    fn validate_restore_frame_roster(
        &self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
        owned_vnodes: &[u32],
        empty_at_cut: &[&str],
    ) -> Result<(), DbError> {
        let mut whole_names = std::collections::BTreeSet::new();
        for (name, _) in whole {
            if !whole_names.insert(name.as_str()) {
                return Err(DbError::Checkpoint(format!(
                    "checkpoint repeats whole state for operator '{name}'"
                )));
            }
            if !self
                .nodes
                .iter()
                .any(|node| !node.removed && &*node.name == name)
            {
                return Err(DbError::Checkpoint(format!(
                    "[LDB-6029] checkpoint requires missing operator '{name}'"
                )));
            }
        }

        let mut actual_vnodes: FxHashMap<&str, Vec<u32>> = FxHashMap::default();
        for (name, vnode, _) in vnodes {
            let node = self
                .nodes
                .iter()
                .find(|node| !node.removed && &*node.name == name)
                .ok_or_else(|| {
                    DbError::Checkpoint(format!(
                        "[LDB-6029] checkpoint requires missing operator '{name}'"
                    ))
                })?;
            if node.capability.managed_state.is_none() {
                return Err(DbError::Checkpoint(format!(
                    "checkpoint supplies vnode {vnode} for unmanaged operator '{name}'"
                )));
            }
            actual_vnodes.entry(name).or_default().push(*vnode);
        }
        for vnodes in actual_vnodes.values_mut() {
            vnodes.sort_unstable();
            if vnodes.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(DbError::Checkpoint(
                    "checkpoint repeats a logical operator vnode frame".into(),
                ));
            }
        }
        for node in self.nodes.iter().filter(|node| !node.removed) {
            if empty_at_cut.contains(&node.name.as_ref()) {
                if node.capability.managed_state.is_none()
                    || actual_vnodes.contains_key(&*node.name)
                    || whole_names.contains(&*node.name)
                {
                    return Err(DbError::Checkpoint(format!(
                        "new managed operator '{}' must initialize without parent state",
                        node.name
                    )));
                }
                continue;
            }
            if node.capability.managed_state.is_none() {
                continue;
            }
            let required = Self::required_vnodes_for_capability(node.capability, owned_vnodes)?;
            let actual = actual_vnodes
                .get(&*node.name)
                .map_or(&[][..], Vec::as_slice);
            if actual != required {
                return Err(DbError::Checkpoint(format!(
                    "managed operator '{}' restore has vnode roster {actual:?}; expected {required:?}",
                    node.name
                )));
            }
        }

        Ok(())
    }

    fn restore_state_frames_inner(
        mut self,
        whole: &[(String, bytes::Bytes)],
        vnodes: &[(String, u32, bytes::Bytes)],
        vnode_count: u32,
        owned_vnodes: &[u32],
        empty_at_cut: &[&str],
    ) -> Result<(Self, usize), DbError> {
        if !self.whole_restore_open {
            return Err(DbError::Checkpoint(
                "[LDB-6029] operator graph restore is only valid before the first execution cycle"
                    .into(),
            ));
        }
        if vnode_count != u32::from(self.key_group_count) {
            return Err(DbError::Checkpoint(format!(
                "[LDB-6043] checkpoint vnode domain {vnode_count} does not match graph domain {}",
                u32::from(self.key_group_count)
            )));
        }

        self.validate_restore_frame_roster(whole, vnodes, owned_vnodes, empty_at_cut)?;

        let mut restored = 0;
        for (name, bytes) in whole {
            let node_id = self
                .nodes
                .iter()
                .position(|node| !node.removed && &*node.name == name)
                .expect("whole-frame names were validated");
            let node = &mut self.nodes[node_id];
            node.operator
                .restore(OperatorCheckpoint {
                    data: bytes.to_vec(),
                })
                .map_err(|error| {
                    if error.requires_pipeline_halt() {
                        error
                    } else {
                        DbError::Checkpoint(format!(
                            "[LDB-6029] operator '{}' restore failed: {error}",
                            node.name
                        ))
                    }
                })?;
            restored += 1;
        }
        for (name, vnode, bytes) in vnodes {
            let node_id = self
                .nodes
                .iter()
                .position(|node| !node.removed && &*node.name == name)
                .expect("vnode-frame names were validated");
            let node = &mut self.nodes[node_id];
            node.operator
                .restore_vnode(*vnode, vnode_count, bytes)
                .map_err(|error| {
                    if error.requires_pipeline_halt() {
                        error
                    } else {
                        DbError::Checkpoint(format!(
                            "[LDB-6029] operator '{}' vnode {vnode} restore failed: {error}",
                            node.name
                        ))
                    }
                })?;
            restored += 1;
        }
        #[cfg(feature = "cluster")]
        for (node_id, node) in self.nodes.iter_mut().enumerate() {
            if !node.removed {
                if let Some(frontier) = node.operator.restored_output_frontier() {
                    self.output_watermarks[node_id] = frontier.watermark_or_min();
                    self.output_idle[node_id] = frontier.idle;
                }
            }
        }
        self.validate_managed_state_budget("whole-graph restore")?;
        self.whole_restore_open = false;
        Ok((self, restored))
    }
}

#[cfg(feature = "cluster")]
fn select_topology_state_frames<'a>(
    recovered: &'a crate::recovery_manager::RecoveredState,
    input: &laminar_core::cluster::control::TopologyRestoreInput,
) -> Result<Vec<&'a crate::recovery_manager::RecoveredStateFrame>, DbError> {
    use laminar_core::checkpoint::StateFrameKey;
    use laminar_core::cluster::control::topology::ClusterTopologyObjectTransition;

    let parent_cut = recovered.committed.pipeline_identity == input.descriptor().parent_pipeline;
    let mut frames = Vec::new();
    for frame in &recovered.state_frames {
        if frame.participant_id != input.process().participant.node_id {
            return Err(laminar_core::cluster::control::TopologyError::Fenced.into());
        }
        let operator_id = match &frame.key {
            StateFrameKey::OperatorWhole { operator_id }
            | StateFrameKey::Vnode { operator_id, .. } => operator_id,
        };
        let object = input
            .descriptor()
            .objects
            .iter()
            .find(|object| {
                object.owns_state_frame(operator_id)
                    && if parent_cut {
                        object.transition != ClusterTopologyObjectTransition::AddFutureOnly
                    } else {
                        object.transition != ClusterTopologyObjectTransition::Remove
                    }
            })
            .ok_or_else(|| {
                DbError::Checkpoint(format!(
                    "topology checkpoint has no certified state mapping for '{operator_id}'"
                ))
            })?;
        if object.transition == ClusterTopologyObjectTransition::Remove {
            // The root and recovery reader already verified the complete historical cut and
            // these bytes. Only a certified retirement permits omitting a parent frame.
            continue;
        }
        frames.push(frame);
    }
    Ok(frames)
}
