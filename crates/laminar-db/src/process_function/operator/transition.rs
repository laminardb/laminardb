use std::collections::{BTreeMap, BTreeSet};

use laminar_core::checkpoint::{CheckpointAssignmentFence, CheckpointParticipant};
use laminar_core::state::PartitionKeyCodecV1;

use super::execution::{shuffle::ShuffleState, ProcessExecution};
use super::expiry::ExpiryCheck;
use super::keyed_state::{KeyState, VnodeKeys, EXPIRY_CHARGE, KEY_CHARGE, TIMER_CHARGE};
use super::restoration::MAX_LOCAL_METADATA_FRAME_BYTES;
use super::timers::DueTimer;
use super::waiting_rows::{ArrivalWatermarks, ReadyKey};
use super::{OperatorFrame, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{InputFrontier, ManagedVnodeTransition, ManagedVnodeTransitionMode};

pub(super) enum ProcessVnodeTransition {
    Idle,
    Prepared(PreparedProcessTransition),
    Aborted(PreparedProcessTransition),
    Retired(PreparedProcessTransition),
}

pub(super) struct PreparedProcessTransition {
    slots: Vec<VnodeSlot>,
    timers: BTreeSet<DueTimer>,
    expiry_checks: BTreeSet<ExpiryCheck>,
    ready_keys: BTreeSet<ReadyKey>,
    arrivals: ArrivalWatermarks,
    watermark_us: i64,
    execution: Option<ProcessExecution>,
    shuffle: ShuffleState,
    assignment_fence: Option<CheckpointAssignmentFence>,
    state_bytes: usize,
    waiting_bytes: usize,
    key_count: usize,
    timer_count: usize,
    prepared_bytes: usize,
    retired_bytes: usize,
}

struct VnodeSlot {
    vnode: usize,
    keys: VnodeKeys,
}

/// How far the nodes of a transition were at the cut.
struct CutFrontiers {
    /// The frontier to continue from: the lowest of this node, when it already runs, and the donors.
    lowest: InputFrontier,
    donor_watermarks_us: BTreeMap<u64, i64>,
}

impl ProcessVnodeTransition {
    pub(super) fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }

    pub(super) fn accounting(&self) -> (usize, usize) {
        match self {
            Self::Idle => (0, 0),
            Self::Prepared(state) | Self::Aborted(state) => (state.prepared_bytes, 0),
            Self::Retired(state) => (0, state.retired_bytes),
        }
    }

    pub(super) fn abort(&mut self) {
        if matches!(self, Self::Prepared(_)) {
            let Self::Prepared(prepared) = std::mem::replace(self, Self::Idle) else {
                unreachable!("checked prepared process transition");
            };
            *self = Self::Aborted(prepared);
        }
    }

    pub(super) fn finish(&mut self) {
        assert!(
            !matches!(self, Self::Prepared(_)),
            "process vnode transition must abort or publish before cleanup"
        );
        *self = Self::Idle;
    }
}

impl ProcessFunctionOperator {
    fn index_charge(&self) -> usize {
        index_charge(&self.timers, &self.expiry_checks, &self.ready_keys)
    }

    fn validate_transition(&self, transition: &ManagedVnodeTransition<'_>) -> Result<(), DbError> {
        if !self.vnode_transition.is_idle() || self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process vnode transition requires finished cleanup and drained invocations".into(),
            ));
        }
        if !transition.predecessor.is_canonical()
            || !transition.target.is_canonical()
            || transition.predecessor.vnode_count != self.vnode_count.get()
            || transition.target.vnode_count != self.vnode_count.get()
        {
            return Err(DbError::Checkpoint(
                "process vnode transition has an invalid assignment domain".into(),
            ));
        }
        match transition.mode {
            ManagedVnodeTransitionMode::Live => {
                // The graph validates exact owner rosters and donor provenance. This participant
                // binds preparation to the installed cut before publication under graph authority.
                let is_bound = if self.execution.joins_after(transition.predecessor) {
                    self.keyed_bytes() == 0 && transition.revoked.is_empty()
                } else {
                    self.assignment_fence.as_ref() == Some(transition.predecessor)
                };
                if !is_bound
                    || transition.predecessor.assignment_version.checked_add(1)
                        != Some(transition.target.assignment_version)
                {
                    return Err(DbError::Checkpoint(
                        "process vnode transition does not match its installed assignment".into(),
                    ));
                }
            }
            ManagedVnodeTransitionMode::CheckpointBootstrap { predecessor_owners } => {
                let owners = predecessor_owners
                    .iter()
                    .map(|owner| owner.0)
                    .collect::<Vec<_>>();
                if !transition.predecessor.matches_owner_map(&owners)
                    || transition.predecessor.assignment_version
                        >= transition.target.assignment_version
                    || !transition.revoked.is_empty()
                    || transition.restores.is_empty()
                    || self.assignment_fence.is_some()
                    || !self.is_fresh()
                {
                    return Err(DbError::Checkpoint(
                        "process checkpoint bootstrap requires a fresh operator and exact predecessor"
                            .into(),
                    ));
                }
            }
        }
        if transition
            .revoked
            .iter()
            .any(|&vnode| vnode >= self.vnode_count.get())
            || transition
                .restores
                .windows(2)
                .any(|pair| pair[0].vnode >= pair[1].vnode)
        {
            return Err(DbError::Checkpoint(
                "invalid process transition vnode roster".into(),
            ));
        }
        for restore in transition.restores {
            if restore.vnode >= self.vnode_count.get()
                || transition.revoked.contains(&restore.vnode)
                || !self.vnodes[restore.vnode as usize].is_empty()
                || !transition.predecessor.contains(restore.participant_id)
            {
                return Err(DbError::Checkpoint(
                    "process acquired vnode has an invalid donor or overlaps live state".into(),
                ));
            }
            if let ManagedVnodeTransitionMode::CheckpointBootstrap { predecessor_owners } =
                transition.mode
            {
                if predecessor_owners[restore.vnode as usize].0 != restore.participant_id {
                    return Err(DbError::Checkpoint(
                        "process vnode donor does not own its predecessor slot".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn cut_frontiers(
        &self,
        transition: &ManagedVnodeTransition<'_>,
    ) -> Result<CutFrontiers, DbError> {
        let mut missing = transition
            .restores
            .iter()
            .map(|restore| restore.participant_id)
            .collect::<BTreeSet<_>>();
        let mut donor_watermarks_us = BTreeMap::new();
        let mut frontier = match transition.mode {
            ManagedVnodeTransitionMode::Live
                if !self.execution.joins_after(transition.predecessor) =>
            {
                Some(self.transition_frontier(
                    &self.checkpoint_frame(),
                    transition.predecessor,
                    self.execution.local_id().map(|node| node.0),
                )?)
            }
            ManagedVnodeTransitionMode::Live
            | ManagedVnodeTransitionMode::CheckpointBootstrap { .. } => None,
        };
        for restore in transition.whole_restores {
            if !missing.remove(&restore.participant_id) {
                return Err(DbError::Checkpoint(
                    "invalid process donor metadata roster".into(),
                ));
            }
            let frame = self.decode_metadata(restore.state)?;
            let donor_frontier = self.transition_frontier(
                &frame,
                transition.predecessor,
                Some(restore.participant_id),
            )?;
            donor_watermarks_us.insert(restore.participant_id, frame.watermark_us);
            // Cuts can differ after an idle channel: each owner raises it to its own progress. The
            // lowest one drops no row that a donor would still have taken.
            frontier = Some(frontier.map_or(donor_frontier, |lowest| InputFrontier {
                watermark: lowest.watermark.min(donor_frontier.watermark),
                idle: false,
            }));
        }
        if !missing.is_empty() {
            return Err(DbError::Checkpoint(
                "process vnode transition requires every donor's bound metadata".into(),
            ));
        }
        // A node that waits for vnodes also follows assignments that give it none.
        Ok(CutFrontiers {
            lowest: frontier.unwrap_or_default(),
            donor_watermarks_us,
        })
    }

    fn transition_frontier(
        &self,
        frame: &OperatorFrame,
        predecessor: &CheckpointAssignmentFence,
        participant: Option<u64>,
    ) -> Result<InputFrontier, DbError> {
        match (&frame.shuffle, self.execution.local_id()) {
            (Some(shuffle), Some(_)) => shuffle.frontier_at_cut(
                predecessor,
                participant.ok_or_else(|| {
                    DbError::Checkpoint("process cut has no local participant".into())
                })?,
            ),
            (Some(_), None) => Err(DbError::Checkpoint(
                "distributed process transition requires cluster execution selection".into(),
            )),
            (None, Some(_)) if predecessor.participants.len() > 1 => Err(DbError::Checkpoint(
                "distributed process donor is missing its shuffle frontier cut".into(),
            )),
            (None, _) if frame.watermark_us != i64::MIN && frame.watermark_us % 1_000 != 0 => {
                // Saturated microseconds do not identify the original millisecond cut.
                Err(DbError::Checkpoint(
                    "process transfer cannot reconstruct an exact frontier from its watermark"
                        .into(),
                ))
            }
            (None, _) => Ok(InputFrontier {
                watermark: (frame.watermark_us != i64::MIN)
                    .then_some(frame.watermark_us.div_euclid(1_000)),
                idle: false,
            }),
        }
    }

    fn transition_preflight_bytes(
        &self,
        transition: &ManagedVnodeTransition<'_>,
    ) -> Result<usize, DbError> {
        let retained_live_bytes = self
            .vnodes
            .iter()
            .fold(self.keyed_bytes(), |bytes, keys| {
                bytes.saturating_add(
                    keys.state
                        .capacity()
                        .saturating_mul(std::mem::size_of::<(Vec<u8>, KeyState)>()),
                )
            })
            .saturating_add(self.index_charge())
            .saturating_add(self.cluster_retained_bytes());
        // Bound the replacement channel tree and its temporary decoded frontier roster.
        let topology_bytes = if self.execution.local_id().is_some() {
            transition
                .target
                .participants
                .len()
                .saturating_mul(256)
                .saturating_add(4_096)
                .saturating_add(self.execution.retained_bytes().saturating_mul(2))
        } else {
            0
        };
        self.check_transition_budget(retained_live_bytes.saturating_add(topology_bytes))?;
        Ok(retained_live_bytes)
    }

    pub(super) fn prepare_transition(
        &self,
        transition: &ManagedVnodeTransition<'_>,
    ) -> Result<PreparedProcessTransition, DbError> {
        self.validate_transition(transition)?;
        let retained_live_bytes = self.transition_preflight_bytes(transition)?;
        let CutFrontiers {
            lowest: frontier,
            donor_watermarks_us,
        } = self.cut_frontiers(transition)?;
        let (execution, shuffle) = self.prepare_transition_execution(transition, frontier)?;
        let slot_count = transition.revoked.len() + transition.restores.len();
        let scaffold_bytes = std::mem::size_of::<PreparedProcessTransition>()
            .saturating_add(slot_count.saturating_mul(std::mem::size_of::<VnodeSlot>()))
            .saturating_add(
                transition
                    .target
                    .participants
                    .len()
                    .max(transition.predecessor.participants.len())
                    .saturating_mul(std::mem::size_of::<CheckpointParticipant>()),
            )
            .saturating_add(MAX_LOCAL_METADATA_FRAME_BYTES);
        let fixed_bytes = scaffold_bytes
            .saturating_add(
                execution
                    .as_ref()
                    .map_or(0, ProcessExecution::retained_bytes),
            )
            .saturating_add(shuffle.retained_bytes());
        self.check_transition_budget(retained_live_bytes.saturating_add(fixed_bytes))?;
        let retired_bytes = scaffold_bytes
            .saturating_add(self.index_charge())
            .saturating_add(self.shuffle.retained_bytes())
            .saturating_add(
                execution
                    .as_ref()
                    .map_or(0, |_| self.execution.retained_bytes()),
            );
        let mut prepared = PreparedProcessTransition {
            slots: Vec::with_capacity(slot_count),
            timers: BTreeSet::new(),
            expiry_checks: BTreeSet::new(),
            ready_keys: BTreeSet::new(),
            arrivals: self.arrivals.clone(),
            watermark_us: frontier
                .watermark
                .map_or(i64::MIN, |ms| ms.saturating_mul(1_000)),
            execution,
            shuffle,
            assignment_fence: Some(transition.target.clone()),
            state_bytes: self.state_bytes,
            waiting_bytes: self.waiting_bytes,
            key_count: self.key_count,
            timer_count: self.timer_count,
            prepared_bytes: fixed_bytes,
            retired_bytes,
        };
        self.stage_revoked_vnodes(transition, &mut prepared);
        let is_retained = |key: &[u8]| {
            let vnode = PartitionKeyCodecV1::vnode_for_encoded(key, self.vnode_count);
            !transition.revoked.contains(&vnode)
        };
        let timers = || self.timers.iter().filter(|timer| is_retained(&timer.key));
        let expiry_checks = || {
            let checks = self.expiry_checks.iter();
            checks.filter(|check| is_retained(&check.key))
        };
        let ready_keys = || {
            self.ready_keys
                .iter()
                .filter(|ready| is_retained(&ready.key))
        };
        prepared.prepared_bytes = prepared.prepared_bytes.saturating_add(index_charge(
            timers(),
            expiry_checks(),
            ready_keys(),
        ));
        self.check_transition_budget(retained_live_bytes.saturating_add(prepared.prepared_bytes))?;
        prepared.timers.extend(timers().cloned());
        prepared.expiry_checks.extend(expiry_checks().cloned());
        prepared.ready_keys.extend(ready_keys().cloned());
        self.stage_acquired_vnodes(
            transition,
            &donor_watermarks_us,
            retained_live_bytes,
            &mut prepared,
        )?;
        self.check_transition_budget(
            prepared
                .state_bytes
                .saturating_add(prepared.waiting_bytes)
                .saturating_add(prepared.retired_bytes),
        )?;
        Ok(prepared)
    }

    fn stage_revoked_vnodes(
        &self,
        transition: &ManagedVnodeTransition<'_>,
        prepared: &mut PreparedProcessTransition,
    ) {
        for &vnode in transition.revoked {
            let VnodeKeys { state, waiting, .. } = &self.vnodes[vnode as usize];
            prepared.retired_bytes = prepared.retired_bytes.saturating_add(
                state
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(Vec<u8>, KeyState)>()),
            );
            for (key, state) in state {
                let bytes = self.charged_bytes(key, &state.value, &state.timers);
                prepared.state_bytes -= bytes;
                prepared.timer_count -= state.timers.len();
                prepared.retired_bytes = prepared.retired_bytes.saturating_add(bytes);
            }
            prepared.key_count -= state.len();
            let waiting_bytes = self.waiting_charge(waiting);
            prepared.waiting_bytes -= waiting_bytes;
            prepared.arrivals.remove_all(ArrivalWatermarks::of(waiting));
            prepared.retired_bytes = prepared.retired_bytes.saturating_add(waiting_bytes);
            prepared.slots.push(VnodeSlot {
                vnode: vnode as usize,
                keys: VnodeKeys::default(),
            });
        }
    }

    fn stage_acquired_vnodes(
        &self,
        transition: &ManagedVnodeTransition<'_>,
        donor_watermarks_us: &BTreeMap<u64, i64>,
        retained_live_bytes: usize,
        prepared: &mut PreparedProcessTransition,
    ) -> Result<(), DbError> {
        for restore in transition.restores {
            let available_bytes = self
                .graph_budget
                .saturating_sub(prepared.state_bytes.saturating_add(prepared.waiting_bytes));
            let restored = self.decode_vnode(
                restore.vnode,
                restore.state,
                available_bytes,
                donor_watermarks_us[&restore.participant_id],
            )?;
            prepared.state_bytes += restored.state_bytes;
            prepared.waiting_bytes += restored.waiting_bytes;
            prepared.key_count += restored.keys.state.len();
            prepared.timer_count += restored.timer_count;
            self.check_restored_limits(
                prepared.state_bytes,
                prepared.key_count,
                prepared.timer_count,
            )?;
            prepared.prepared_bytes = prepared
                .prepared_bytes
                .saturating_add(restored.state_bytes)
                .saturating_add(restored.waiting_bytes)
                .saturating_add(
                    restored
                        .keys
                        .state
                        .capacity()
                        .saturating_mul(std::mem::size_of::<(Vec<u8>, KeyState)>()),
                )
                .saturating_add(index_charge(
                    &restored.timers,
                    &restored.expiry_checks,
                    &restored.ready_keys,
                ));
            self.check_transition_budget(
                retained_live_bytes.saturating_add(prepared.prepared_bytes),
            )?;
            prepared.timers.extend(restored.timers);
            prepared.expiry_checks.extend(restored.expiry_checks);
            prepared.ready_keys.extend(restored.ready_keys);
            prepared.arrivals.add_all(restored.arrivals);
            prepared.slots.push(VnodeSlot {
                vnode: restore.vnode as usize,
                keys: restored.keys,
            });
        }
        Ok(())
    }

    fn check_transition_budget(&self, accounted_bytes: usize) -> Result<(), DbError> {
        if accounted_bytes > self.graph_budget {
            return Err(DbError::ManagedStateBudgetExceeded {
                context: "process vnode transition retained state".into(),
                accounted_bytes,
                limit_bytes: self.graph_budget,
            });
        }
        Ok(())
    }

    pub(super) fn publish_transition(&mut self) {
        let ProcessVnodeTransition::Prepared(mut prepared) =
            std::mem::replace(&mut self.vnode_transition, ProcessVnodeTransition::Idle)
        else {
            panic!("process vnode transition must be prepared before publication");
        };
        // INVARIANT: the graph holds the rotation fence. Every slot and index is already
        // allocated; displaced allocations stay owned until finish runs outside authority locks.
        self.keep_key_watermarks();
        for slot in &mut prepared.slots {
            std::mem::swap(&mut self.vnodes[slot.vnode], &mut slot.keys);
            self.note_vnode_watermark(slot.vnode);
        }
        std::mem::swap(&mut self.timers, &mut prepared.timers);
        std::mem::swap(&mut self.expiry_checks, &mut prepared.expiry_checks);
        std::mem::swap(&mut self.ready_keys, &mut prepared.ready_keys);
        std::mem::swap(&mut self.arrivals, &mut prepared.arrivals);
        std::mem::swap(&mut self.assignment_fence, &mut prepared.assignment_fence);
        std::mem::swap(&mut self.shuffle, &mut prepared.shuffle);
        if let Some(execution) = &mut prepared.execution {
            std::mem::swap(&mut self.execution, execution);
        }
        std::mem::swap(&mut self.watermark_us, &mut prepared.watermark_us);
        std::mem::swap(&mut self.state_bytes, &mut prepared.state_bytes);
        std::mem::swap(&mut self.waiting_bytes, &mut prepared.waiting_bytes);
        std::mem::swap(&mut self.key_count, &mut prepared.key_count);
        std::mem::swap(&mut self.timer_count, &mut prepared.timer_count);
        self.metadata_restored = true;
        self.vnode_transition = ProcessVnodeTransition::Retired(prepared);
    }
}

fn index_charge<'a>(
    timers: impl IntoIterator<Item = &'a DueTimer>,
    expiry_checks: impl IntoIterator<Item = &'a ExpiryCheck>,
    ready_keys: impl IntoIterator<Item = &'a ReadyKey>,
) -> usize {
    let timers = timers
        .into_iter()
        .map(|timer| TIMER_CHARGE + timer.key.len() + timer.name.len());
    let checks = expiry_checks
        .into_iter()
        .map(|check| EXPIRY_CHARGE + check.key.len());
    let keys = ready_keys
        .into_iter()
        .map(|ready| KEY_CHARGE + ready.key.len());
    let charges = timers.chain(checks).chain(keys);
    charges.fold(0, usize::saturating_add)
}
