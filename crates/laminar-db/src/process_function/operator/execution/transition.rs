//! Prepare replacement execution before the graph publishes a vnode transition.

use super::shuffle::{Checkpoint, ProcessShuffle, ShuffleState};
use super::{ClusterStage, ProcessExecution, ProcessExecutionAuthority, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{InputFrontier, ManagedVnodeTransition, ManagedVnodeTransitionMode};
use laminar_core::checkpoint::CheckpointAssignmentFence;
use laminar_core::shuffle::ShuffleTopologyFence;

impl ProcessExecution {
    fn stage(&self) -> Option<&ClusterStage> {
        match self {
            Self::Local => None,
            Self::AwaitingAssignment(stage) => Some(stage),
            Self::SingleOwner(authority) | Self::Distributed(authority) => Some(&authority.stage),
        }
    }

    pub(in super::super) fn local_id(&self) -> Option<super::NodeId> {
        self.stage().map(|stage| stage.config.self_id)
    }

    pub(in super::super) fn retained_bytes(&self) -> usize {
        self.stage().map_or(0, |stage| stage.name.capacity())
    }

    /// Whether this process held no vnodes under `predecessor`, so it hands over no state or
    /// frontier of its own. A node that restarted is another process.
    pub(in super::super) fn joins_after(&self, predecessor: &CheckpointAssignmentFence) -> bool {
        self.stage().is_some_and(|stage| {
            predecessor.participant_incarnation(stage.config.self_id.0)
                != Some(stage.config.sender.incarnation())
        })
    }

    pub(in super::super) fn bind_topology(&mut self, topology: ShuffleTopologyFence) {
        let stage = match self {
            Self::Local => return,
            Self::AwaitingAssignment(stage) => stage,
            Self::SingleOwner(authority) | Self::Distributed(authority) => &mut authority.stage,
        };
        stage.config.topology = Some(topology);
    }
}

impl ProcessFunctionOperator {
    pub(in super::super) fn prepare_transition_execution(
        &self,
        transition: &ManagedVnodeTransition<'_>,
        cut: InputFrontier,
    ) -> Result<(Option<ProcessExecution>, ShuffleState), DbError> {
        let target = transition.target;
        let Some(stage) = self.execution.stage() else {
            return Ok((None, ShuffleState::Unbound));
        };
        let node = stage.config.self_id.0;
        if matches!(self.execution, ProcessExecution::AwaitingAssignment(_))
            && !matches!(transition.mode, ManagedVnodeTransitionMode::Live)
        {
            if !target.contains(node) {
                return Err(DbError::Checkpoint(
                    "process bootstrap has no target ownership".into(),
                ));
            }
            // Startup binds the authority once the whole graph is restored.
            let shuffle = Checkpoint::reassigned(target, node, cut)
                .map_or(ShuffleState::Unbound, |checkpoint| {
                    ShuffleState::Restored(Box::new(checkpoint))
                });
            return Ok((None, shuffle));
        }
        if !target.contains(node) {
            // Keep the retired authority fenced by the new state assignment. No intake can
            // resume after final-owner exit, even if the operator is called outside the graph.
            return Ok((None, ShuffleState::Unbound));
        }
        let replacement = ProcessExecutionAuthority::bind(stage, target)?;
        replacement.require_current()?;
        if !replacement.is_distributed() {
            return Ok((
                Some(ProcessExecution::SingleOwner(replacement)),
                ShuffleState::Unbound,
            ));
        }
        let checkpoint = Checkpoint::reassigned(target, node, cut).ok_or_else(|| {
            DbError::Checkpoint("process transition has no target peer roster".into())
        })?;
        let restored = ShuffleState::Restored(Box::new(checkpoint));
        let shuffle = ProcessShuffle::new(&replacement, &restored)?;
        Ok((
            Some(ProcessExecution::Distributed(replacement)),
            ShuffleState::Active(Box::new(shuffle)),
        ))
    }
}
