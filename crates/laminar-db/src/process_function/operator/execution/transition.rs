//! Prepare replacement execution before the graph publishes a vnode transition.

use super::shuffle::{Checkpoint, ProcessShuffle, ShuffleState};
use super::{Arc, ProcessExecution, ProcessExecutionAuthority, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{InputFrontier, ManagedVnodeTransition, ManagedVnodeTransitionMode};

impl ProcessExecution {
    pub(in super::super) fn local_id(&self) -> Option<super::NodeId> {
        match self {
            Self::Local => None,
            Self::AwaitingAssignment { config, .. } => Some(config.self_id),
            Self::SingleOwner(authority) | Self::Distributed(authority) => {
                Some(authority.config.self_id)
            }
        }
    }

    pub(in super::super) fn retained_bytes(&self) -> usize {
        match self {
            Self::Local => 0,
            Self::AwaitingAssignment { stage, .. } => stage.capacity(),
            Self::SingleOwner(authority) | Self::Distributed(authority) => {
                authority.stage.capacity()
            }
        }
    }
}

impl ProcessFunctionOperator {
    pub(in super::super) fn prepare_transition_execution(
        &self,
        transition: &ManagedVnodeTransition<'_>,
        cut: InputFrontier,
    ) -> Result<(Option<ProcessExecution>, ShuffleState), DbError> {
        let target = transition.target;
        let (config, deadline, stage, runtime) = match &self.execution {
            ProcessExecution::Local => return Ok((None, ShuffleState::Unbound)),
            ProcessExecution::AwaitingAssignment {
                config,
                stage,
                runtime,
            } => {
                if !matches!(transition.mode, ManagedVnodeTransitionMode::Live) {
                    if !target.contains(config.self_id.0) {
                        return Err(DbError::Checkpoint(
                            "process bootstrap has no target ownership".into(),
                        ));
                    }
                    // Startup binds the authority once the whole graph is restored.
                    let shuffle = Checkpoint::reassigned(target, config.self_id.0, cut)
                        .map_or(ShuffleState::Unbound, |checkpoint| {
                            ShuffleState::Restored(Box::new(checkpoint))
                        });
                    return Ok((None, shuffle));
                }
                let deadline = config.sender.process_lease_deadline().ok_or_else(|| {
                    DbError::Checkpoint("process execution has no shared lease deadline".into())
                })?;
                (config, deadline, stage, runtime)
            }
            ProcessExecution::SingleOwner(authority) | ProcessExecution::Distributed(authority) => {
                (
                    &authority.config,
                    Arc::clone(&authority.deadline),
                    &authority.stage,
                    &authority.runtime,
                )
            }
        };
        if !target.contains(config.self_id.0) {
            // Keep the retired authority fenced by the new state assignment. No intake can
            // resume after final-owner exit, even if the operator is called outside the graph.
            return Ok((None, ShuffleState::Unbound));
        }
        let replacement = ProcessExecutionAuthority::bind(
            config,
            target,
            deadline,
            stage.clone(),
            runtime.clone(),
        )?;
        replacement.require_current()?;
        if !replacement.is_distributed() {
            return Ok((
                Some(ProcessExecution::SingleOwner(replacement)),
                ShuffleState::Unbound,
            ));
        }
        let checkpoint =
            Checkpoint::reassigned(target, config.self_id.0, cut).ok_or_else(|| {
                DbError::Checkpoint("process transition has no target peer roster".into())
            })?;
        let restored = ShuffleState::Restored(Box::new(checkpoint));
        let shuffle = ProcessShuffle::new(
            replacement.stage.clone(),
            replacement.runtime.clone(),
            &replacement,
            &restored,
        )?;
        Ok((
            Some(ProcessExecution::Distributed(replacement)),
            ShuffleState::Active(Box::new(shuffle)),
        ))
    }
}
