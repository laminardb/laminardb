use datafusion_common::ScalarValue;
use laminar_core::state::KeyGroupCount;
use rustc_hash::{FxHashMap, FxHashSet};

use super::accounting::{
    logical_collection_element_usage, logical_collection_spare_capacity_usage,
    owned_row_payload_usage, retained_changelog_vector_element_usage, topology_element_usage,
    vnode_inline_usage, AggregateStateUsage,
};
use super::group_map::{GroupKey, GroupMap};
use super::{GroupEntry, IncrementalAggState};
use crate::error::DbError;
use crate::operator_graph::VnodeStateLoad;

/// Complete mutable working set owned by one aggregate vnode.
///
/// The box containing this value is the unit of rebalance publication. Keeping logical state,
/// changelog state, and accounting under the same owner prevents a vnode transition from
/// publishing only part of a group's state.
pub(super) struct AggregateVnodeState {
    pub(super) groups: GroupMap,
    pub(super) last_emitted: FxHashMap<arrow::row::OwnedRow, Vec<ScalarValue>>,
    pub(super) emit_dirty_keys: FxHashSet<arrow::row::OwnedRow>,
    /// Every group awaits emission after a restore. Its key is not copied into `emit_dirty_keys`,
    /// so restored state is charged no more than the state it was captured from.
    emit_every_group: bool,
    pub(super) next_output_sequence: u64,
    usage: AggregateStateUsage,
}

/// Fixed vnode address space selected from an aggregate's immutable routing identity.
pub(super) struct AggregateVnodeSlots {
    slots: Box<[Option<Box<AggregateVnodeState>>]>,
    active_vnodes: Vec<u32>,
    resident_group_count: usize,
    /// Input rows applied per vnode. Not state: it survives vnode moves and is never captured.
    applied_rows: Box<[u64]>,
    fixed_topology_usage: AggregateStateUsage,
}

impl Default for AggregateVnodeState {
    fn default() -> Self {
        Self {
            groups: GroupMap::default(),
            last_emitted: FxHashMap::default(),
            emit_dirty_keys: FxHashSet::default(),
            emit_every_group: false,
            next_output_sequence: 0,
            usage: vnode_inline_usage::<AggregateVnodeState>(1),
        }
    }
}

/// Groups the next emission evaluates.
pub(super) enum EmitDirtyKeys {
    /// Every group of a restored vnode, read in place.
    EveryGroup,
    Changed(FxHashSet<arrow::row::OwnedRow>),
}

impl EmitDirtyKeys {
    pub(super) fn keys<'a>(
        &'a self,
        groups: &'a GroupMap,
    ) -> impl Iterator<Item = &'a arrow::row::OwnedRow> {
        let (every, changed) = match self {
            Self::EveryGroup => (Some(groups.keys()), None),
            Self::Changed(keys) => (None, Some(keys.iter())),
        };
        every
            .into_iter()
            .flatten()
            .chain(changed.into_iter().flatten())
    }
}

impl AggregateVnodeState {
    fn hash_set_spare_usage(values: &FxHashSet<arrow::row::OwnedRow>) -> AggregateStateUsage {
        logical_collection_spare_capacity_usage::<arrow::row::OwnedRow>(
            values.capacity(),
            values.len(),
        )
    }

    pub(super) fn collection_spare_usage(&self) -> AggregateStateUsage {
        logical_collection_spare_capacity_usage::<(arrow::row::OwnedRow, GroupEntry)>(
            self.groups.capacity(),
            self.groups.len(),
        )
        .saturating_add(logical_collection_spare_capacity_usage::<(
            arrow::row::OwnedRow,
            Vec<ScalarValue>,
        )>(
            self.last_emitted.capacity(), self.last_emitted.len()
        ))
        .saturating_add(Self::hash_set_spare_usage(&self.emit_dirty_keys))
    }

    pub(super) fn reconcile_collection_spare_usage(&mut self, previous: AggregateStateUsage) {
        self.usage = self
            .usage
            .saturating_sub(previous)
            .saturating_add(self.collection_spare_usage());
    }

    pub(super) fn from_recovered(
        groups: GroupMap,
        last_emitted: FxHashMap<arrow::row::OwnedRow, Vec<ScalarValue>>,
        next_output_sequence: u64,
        emit_every_group: bool,
    ) -> Self {
        let mut state = Self {
            emit_every_group: emit_every_group && !groups.is_empty(),
            groups,
            last_emitted,
            next_output_sequence,
            ..Self::default()
        };
        state.refresh_usage();
        state
    }

    pub(super) fn group_usage(
        key: &arrow::row::OwnedRow,
        entry: &GroupEntry,
    ) -> AggregateStateUsage {
        logical_collection_element_usage::<(arrow::row::OwnedRow, GroupEntry)>(1)
            .saturating_add(owned_row_payload_usage(key, 1))
            .saturating_add(entry.accounted_accumulator_usage())
    }

    fn emitted_usage(key: &arrow::row::OwnedRow, values: &Vec<ScalarValue>) -> AggregateStateUsage {
        logical_collection_element_usage::<(arrow::row::OwnedRow, Vec<ScalarValue>)>(1)
            .saturating_add(owned_row_payload_usage(key, 1))
            .saturating_add(retained_changelog_vector_element_usage(values))
    }

    fn dirty_key_usage(key: &arrow::row::OwnedRow) -> AggregateStateUsage {
        logical_collection_element_usage::<arrow::row::OwnedRow>(1)
            .saturating_add(owned_row_payload_usage(key, 1))
    }

    pub(super) fn add_usage(&mut self, usage: AggregateStateUsage) {
        self.usage = self.usage.saturating_add(usage);
    }

    pub(super) fn insert_new_group(&mut self, key: GroupKey<'_>, entry: GroupEntry) {
        let previous_spare = self.collection_spare_usage();
        let (key, entry) = self.groups.insert_new(key, entry);
        let usage = Self::group_usage(key, entry);
        self.add_usage(usage);
        self.reconcile_collection_spare_usage(previous_spare);
    }

    pub(super) fn reconcile_accumulator_usage(&mut self, previous: usize, current: usize) {
        let usage = |bytes| AggregateStateUsage::from_parts(0, 0, 0, 0, bytes);
        self.usage = self
            .usage
            .saturating_sub(usage(previous))
            .saturating_add(usage(current));
    }

    pub(super) fn take_emit_dirty_keys(&mut self) -> Option<EmitDirtyKeys> {
        if self.emit_every_group {
            return Some(EmitDirtyKeys::EveryGroup);
        }
        (!self.emit_dirty_keys.is_empty())
            .then(|| EmitDirtyKeys::Changed(std::mem::take(&mut self.emit_dirty_keys)))
    }

    pub(super) fn insert_emit_dirty_key(&mut self, key: arrow::row::OwnedRow) {
        if self.emit_every_group {
            return;
        }
        let previous_spare = self.collection_spare_usage();
        let usage = Self::dirty_key_usage(&key);
        if self.emit_dirty_keys.insert(key) {
            self.usage = self.usage.saturating_add(usage);
        }
        self.reconcile_collection_spare_usage(previous_spare);
    }

    pub(super) fn replace_emit_dirty_keys_after_attempt(
        &mut self,
        dirty: EmitDirtyKeys,
        emission_succeeded: bool,
    ) {
        let mut dirty = match dirty {
            EmitDirtyKeys::EveryGroup => {
                self.emit_every_group = !emission_succeeded;
                return;
            }
            EmitDirtyKeys::Changed(dirty) => dirty,
        };
        let previous_spare = Self::hash_set_spare_usage(&dirty);
        if emission_succeeded {
            let released = dirty
                .iter()
                .fold(AggregateStateUsage::default(), |usage, key| {
                    usage.saturating_add(Self::dirty_key_usage(key))
                });
            dirty.clear();
            self.usage = self.usage.saturating_sub(released);
        }
        let current_spare = Self::hash_set_spare_usage(&dirty);
        self.usage = self
            .usage
            .saturating_sub(previous_spare)
            .saturating_add(current_spare);
        self.emit_dirty_keys = dirty;
    }

    pub(super) fn insert_last_emitted(
        &mut self,
        key: arrow::row::OwnedRow,
        values: Vec<ScalarValue>,
    ) {
        let previous_spare = self.collection_spare_usage();
        let new_usage = Self::emitted_usage(&key, &values);
        if let Some((resident_key, previous_values)) = self.last_emitted.get_key_value(&key) {
            let previous_usage = Self::emitted_usage(resident_key, previous_values);
            self.usage = self
                .usage
                .saturating_sub(previous_usage)
                .saturating_add(new_usage);
        } else {
            self.usage = self.usage.saturating_add(new_usage);
        }
        self.last_emitted.insert(key, values);
        self.reconcile_collection_spare_usage(previous_spare);
    }

    pub(super) fn remove_group(&mut self, key: &arrow::row::OwnedRow) -> Option<GroupEntry> {
        let previous_spare = self.collection_spare_usage();
        let (resident_key, entry) = self.groups.remove_entry(key)?;
        self.usage = self
            .usage
            .saturating_sub(Self::group_usage(&resident_key, &entry));
        self.reconcile_collection_spare_usage(previous_spare);
        Some(entry)
    }

    pub(super) fn remove_last_emitted(
        &mut self,
        key: &arrow::row::OwnedRow,
    ) -> Option<Vec<ScalarValue>> {
        let previous_spare = self.collection_spare_usage();
        let (resident_key, values) = self.last_emitted.remove_entry(key)?;
        self.usage = self
            .usage
            .saturating_sub(Self::emitted_usage(&resident_key, &values));
        self.reconcile_collection_spare_usage(previous_spare);
        Some(values)
    }

    fn recompute_usage(&self) -> AggregateStateUsage {
        let mut usage = vnode_inline_usage::<AggregateVnodeState>(1)
            .saturating_add(self.collection_spare_usage());
        for (key, entry) in &self.groups {
            usage = usage.saturating_add(Self::group_usage(key, entry));
        }
        for (key, values) in &self.last_emitted {
            usage = usage.saturating_add(Self::emitted_usage(key, values));
        }
        for key in &self.emit_dirty_keys {
            usage = usage.saturating_add(Self::dirty_key_usage(key));
        }
        usage
    }

    pub(super) fn refresh_usage(&mut self) {
        for entry in self.groups.values_mut() {
            entry.refresh_accumulator_usage();
        }
        self.usage = self.recompute_usage();
    }

    #[inline]
    pub(super) const fn usage(&self) -> AggregateStateUsage {
        self.usage
    }

    #[cfg(test)]
    pub(super) fn cached_usage_matches_structural_recompute(&self) -> bool {
        self.usage == self.recompute_usage()
    }
}

/// Mutable iterator over the sorted active roster without scanning the fixed slot address space.
pub(super) struct ActiveVnodeIterMut<'a> {
    remaining_slots: &'a mut [Option<Box<AggregateVnodeState>>],
    active_vnodes: std::slice::Iter<'a, u32>,
    next_slot_index: usize,
}

impl<'a> Iterator for ActiveVnodeIterMut<'a> {
    type Item = (u32, &'a mut AggregateVnodeState);

    fn next(&mut self) -> Option<Self::Item> {
        let vnode = *self.active_vnodes.next()?;
        let slot_index = vnode as usize;
        let relative_index = slot_index
            .checked_sub(self.next_slot_index)
            .expect("aggregate active vnode roster must be sorted and unique");
        let remaining_slots = std::mem::take(&mut self.remaining_slots);
        let (_, from_active) = remaining_slots.split_at_mut(relative_index);
        let (active, remaining_slots) = from_active
            .split_first_mut()
            .expect("aggregate active vnode must be inside the fixed slot table");
        self.remaining_slots = remaining_slots;
        self.next_slot_index = slot_index + 1;
        Some((
            vnode,
            active
                .as_deref_mut()
                .expect("aggregate active vnode roster must reference a resident slot"),
        ))
    }
}

impl AggregateVnodeSlots {
    pub(super) fn try_new(key_group_count: KeyGroupCount) -> Result<Self, DbError> {
        let slot_count = usize::from(key_group_count.get());
        let mut slots = Vec::new();
        slots.try_reserve_exact(slot_count).map_err(|error| {
            DbError::Pipeline(format!(
                "aggregate vnode table could not reserve {slot_count} slots: {error}"
            ))
        })?;
        slots.resize_with(slot_count, || None);
        let mut active_vnodes = Vec::new();
        // This bounded topology reserve keeps later active-roster insertion from reallocating;
        // emit/checkpoint hot paths iterate only the sorted active roster.
        active_vnodes
            .try_reserve_exact(slot_count)
            .map_err(|error| {
                DbError::Pipeline(format!(
                    "aggregate active vnode roster could not reserve {slot_count} entries: {error}"
                ))
            })?;
        let fixed_topology_usage = topology_element_usage::<AggregateVnodeSlots>(1)
            .saturating_add(topology_element_usage::<Option<Box<AggregateVnodeState>>>(
                slots.len(),
            ))
            .saturating_add(topology_element_usage::<u64>(slot_count));
        Ok(Self {
            slots: slots.into_boxed_slice(),
            active_vnodes,
            resident_group_count: 0,
            applied_rows: vec![0; slot_count].into_boxed_slice(),
            fixed_topology_usage,
        })
    }

    #[inline]
    pub(super) fn count_applied_rows(&mut self, vnode: u32, rows: usize) {
        let applied = &mut self.applied_rows[vnode as usize];
        *applied = applied.saturating_add(u64::try_from(rows).unwrap_or(u64::MAX));
    }

    #[inline]
    pub(super) fn get(&self, vnode: u32) -> Option<&AggregateVnodeState> {
        self.slots.get(vnode as usize).and_then(Option::as_deref)
    }

    #[inline]
    pub(super) fn get_mut(&mut self, vnode: u32) -> Option<&mut AggregateVnodeState> {
        self.slots
            .get_mut(vnode as usize)
            .and_then(Option::as_deref_mut)
    }

    #[inline]
    pub(super) fn get_or_insert(&mut self, vnode: u32) -> &mut AggregateVnodeState {
        let slot_index = vnode as usize;
        if self.slots[slot_index].is_none() {
            let insertion = self
                .active_vnodes
                .binary_search(&vnode)
                .expect_err("an absent aggregate slot must not be in the active roster");
            let state = Box::new(AggregateVnodeState::default());
            self.active_vnodes.insert(insertion, vnode);
            self.slots[slot_index] = Some(state);
        }
        self.slots[slot_index].as_deref_mut().unwrap()
    }

    #[inline]
    pub(super) const fn resident_group_count(&self) -> usize {
        self.resident_group_count
    }

    #[inline]
    pub(super) fn increment_resident_groups(&mut self) {
        self.resident_group_count = self
            .resident_group_count
            .checked_add(1)
            .expect("aggregate resident group count was preflighted");
    }

    #[inline]
    pub(super) fn decrement_resident_groups(&mut self) {
        self.resident_group_count = self
            .resident_group_count
            .checked_sub(1)
            .expect("aggregate resident group count must include a removed group");
    }

    #[inline]
    pub(super) fn set_resident_group_count(&mut self, count: usize) {
        self.resident_group_count = count;
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (u32, &AggregateVnodeState)> + Clone {
        self.active_vnodes.iter().map(|&vnode| {
            (
                vnode,
                self.slots[vnode as usize]
                    .as_deref()
                    .expect("aggregate active vnode roster must reference a resident slot"),
            )
        })
    }

    pub(super) fn iter_mut(&mut self) -> ActiveVnodeIterMut<'_> {
        ActiveVnodeIterMut {
            remaining_slots: &mut self.slots,
            active_vnodes: self.active_vnodes.iter(),
            next_slot_index: 0,
        }
    }

    pub(super) fn accounted_usage(&self) -> AggregateStateUsage {
        let topology = self
            .fixed_topology_usage
            .saturating_add(topology_element_usage::<u32>(self.active_vnodes.capacity()));
        self.iter().fold(topology, |usage, (_, state)| {
            usage.saturating_add(state.usage())
        })
    }

    #[cfg(test)]
    pub(super) fn cached_usage_matches_structural_recompute(&self) -> bool {
        self.iter()
            .all(|(_, state)| state.cached_usage_matches_structural_recompute())
    }

    pub(super) fn active_vnodes(&self) -> &[u32] {
        &self.active_vnodes
    }

    pub(super) fn swap_active_vnodes(&mut self, replacement: &mut Vec<u32>) {
        std::mem::swap(&mut self.active_vnodes, replacement);
    }

    #[inline]
    pub(super) fn replace_for_publication(
        &mut self,
        vnode: u32,
        replacement: Option<Box<AggregateVnodeState>>,
    ) -> Option<Box<AggregateVnodeState>> {
        std::mem::replace(&mut self.slots[vnode as usize], replacement)
    }

    #[cfg(test)]
    pub(super) fn active_vnodes_for_test(&self) -> &[u32] {
        &self.active_vnodes
    }
}

impl IncrementalAggState {
    /// Each resident vnode's live groups, from its cached usage.
    pub(crate) fn vnode_loads(&self) -> Vec<VnodeStateLoad> {
        self.vnode_states
            .iter()
            .map(|(vnode, state)| VnodeStateLoad {
                vnode,
                state_bytes: state.usage().accounted_bytes(),
                groups: state.groups.len(),
                applied_rows: self.vnode_states.applied_rows[vnode as usize],
            })
            .collect()
    }
}
