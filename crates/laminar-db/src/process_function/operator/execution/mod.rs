//! Live process execution under a pinned cluster assignment.

use std::sync::Arc;

use arrow::array::RecordBatch;
use laminar_core::checkpoint::CheckpointAssignmentFence;
use laminar_core::cluster::control::LeaseDeadline;
use laminar_core::shuffle::route_checkpointed_batch;
use laminar_core::state::{NodeId, VnodeAssignmentSnapshot};

#[cfg(feature = "process-remote")]
use super::remote::CallGenerations;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator::sql_query::ClusterShuffleConfig;

/// What a process function needs to run as a stage of a cluster, whichever vnodes it owns.
#[derive(Clone)]
pub(super) struct ClusterStage {
    config: ClusterShuffleConfig,
    name: String,
    runtime: tokio::runtime::Handle,
}

pub(super) enum ProcessExecution {
    Local,
    AwaitingAssignment(ClusterStage),
    SingleOwner(ProcessExecutionAuthority),
    Distributed(ProcessExecutionAuthority),
}

pub(super) struct ProcessExecutionAuthority {
    stage: ClusterStage,
    assignment: VnodeAssignmentSnapshot,
    deadline: Arc<LeaseDeadline>,
    recovery_generation: u64,
}

impl ProcessExecutionAuthority {
    pub(super) fn is_distributed(&self) -> bool {
        self.assignment
            .owners()
            .iter()
            .any(|owner| *owner != self.stage.config.self_id)
    }

    pub(super) fn bind(
        stage: &ClusterStage,
        fence: &CheckpointAssignmentFence,
    ) -> Result<Self, DbError> {
        let config = &stage.config;
        let assignment = config.topology_snapshot()?;
        let owners = assignment
            .owners()
            .iter()
            .map(|owner| owner.0)
            .collect::<Vec<_>>();
        if !fence.is_canonical()
            || assignment.version() != fence.assignment_version
            || !fence.matches_owner_map(&owners)
            || config.sender.local_id() != config.self_id.0
            || config.receiver.local_id() != config.self_id.0
            || fence.participant_incarnation(config.self_id.0) != Some(config.sender.incarnation())
            || config.receiver.incarnation() != config.sender.incarnation()
            || config.sender.recovery_gen() != config.receiver.recovery_gen()
        {
            return Err(DbError::Checkpoint(
                "process execution authority differs from its installed assignment or incarnation"
                    .into(),
            ));
        }
        match (
            config.sender.assignment_version(),
            config.receiver.assignment_version(),
            config.sender.active_assignment_digest(),
            config.receiver.active_assignment_digest(),
        ) {
            (0, 0, None, None) => {}
            (sender_version, receiver_version, Some(sender), Some(receiver))
                if sender_version == fence.assignment_version
                    && receiver_version == fence.assignment_version
                    && sender == fence.digest()
                    && receiver == sender => {}
            _ => {
                return Err(DbError::Checkpoint(
                    "process execution transport differs from its startup assignment".into(),
                ))
            }
        }
        let deadline = config.sender.process_lease_deadline().ok_or_else(|| {
            DbError::Checkpoint("process execution has no shared lease deadline".into())
        })?;
        config
            .sender
            .bind_process_lease_deadline_pair(&config.receiver, Arc::clone(&deadline))
            .map_err(|error| DbError::Checkpoint(format!("process execution lease: {error}")))?;
        Ok(Self {
            stage: stage.clone(),
            assignment,
            deadline,
            recovery_generation: config.sender.recovery_gen(),
        })
    }

    fn require_current(&self) -> Result<(), DbError> {
        // INVARIANT: certificates cannot change within an assignment version. Control publishes
        // newer registry/transport versions behind the graph rotation fence. These are atomic
        // checks; the record path never takes the registry or transport certificate locks.
        let version = self.assignment.version();
        let config = &self.stage.config;
        if !self.deadline.is_live()
            || config.registry.assignment_version() != version
            || config.sender.assignment_version() != version
            || config.receiver.assignment_version() != version
            || config.sender.recovery_gen() != self.recovery_generation
            || config.receiver.recovery_gen() != self.recovery_generation
            || config.ensure_topology_current().is_err()
        {
            return Err(DbError::StatefulOperatorPartialApply("process execution lost its lease, assignment, topology, or recovery generation; recover the graph".into()));
        }
        Ok(())
    }
}

impl ProcessFunctionOperator {
    pub(crate) fn require_cluster_execution(
        &mut self,
        stage: &str,
        runtime: tokio::runtime::Handle,
        config: &ClusterShuffleConfig,
    ) -> Result<(), DbError> {
        if !matches!(self.execution, ProcessExecution::Local)
            || self.next_activation_id != 0
            || self.metadata_restored
            || self.watermark_us != i64::MIN
            || self.key_count != 0
            || self.assignment_fence.is_some()
        {
            return Err(DbError::Checkpoint(
                "cluster process execution must be selected before input, restore, or binding"
                    .into(),
            ));
        }
        let count = self.state.len();
        if count.saturating_mul(std::mem::size_of::<u64>()) > self.graph_budget {
            return Err(DbError::BackpressureFail(
                "process vnode sequencing exceeds its retained-state budget".into(),
            ));
        }
        self.activation_sequences
            .try_reserve_exact(count)
            .map_err(|_| {
                DbError::BackpressureFail("process vnode sequencing allocation failed".into())
            })?;
        self.activation_sequences.resize(count, 0);
        self.execution = ProcessExecution::AwaitingAssignment(ClusterStage {
            config: config.clone(),
            name: stage.to_owned(),
            runtime,
        });
        Ok(())
    }

    pub(super) fn require_execution_current(&self) -> Result<(), DbError> {
        match &self.execution {
            ProcessExecution::Local => Ok(()),
            ProcessExecution::AwaitingAssignment(_) => Err(DbError::ShuffleNotReady(
                "process execution has no startup authority binding".into(),
            )),
            ProcessExecution::SingleOwner(authority) | ProcessExecution::Distributed(authority) => {
                if self
                    .assignment_fence
                    .as_ref()
                    .map(|fence| fence.assignment_version)
                    != Some(authority.assignment.version())
                {
                    return Err(DbError::StatefulOperatorPartialApply(
                        "process state and execution assignment differ; recover the graph".into(),
                    ));
                }
                authority.require_current()
            }
        }
    }

    #[cfg(feature = "process-remote")]
    pub(super) fn execution_generations(&self) -> Result<CallGenerations, DbError> {
        self.require_execution_current()?;
        match &self.execution {
            ProcessExecution::SingleOwner(authority) | ProcessExecution::Distributed(authority) => {
                Ok(CallGenerations {
                    owner: authority.assignment.version(),
                    recovery: authority.recovery_generation,
                })
            }
            ProcessExecution::Local => Ok(CallGenerations::LOCAL),
            ProcessExecution::AwaitingAssignment(_) => {
                unreachable!("unbound execution was rejected")
            }
        }
    }

    pub(super) fn route_owned_input(
        &self,
        input: &[RecordBatch],
    ) -> Result<Option<Vec<RecordBatch>>, DbError> {
        self.require_execution_current()?;
        let ProcessExecution::SingleOwner(authority) = &self.execution else {
            return Ok(None);
        };
        let input_bytes = self.step_bytes(input);
        let mut routed = Vec::new();
        let mut routed_bytes = 0usize;
        for batch in input {
            let keyed = self.key_input(batch)?;
            let vnodes = keyed.vnodes(self.vnode_count).collect::<Vec<_>>();
            let routing_scratch = keyed
                .keys
                .size()
                .checked_add(
                    vnodes
                        .capacity()
                        .checked_mul(std::mem::size_of::<u32>())
                        .ok_or_else(|| {
                            DbError::BackpressureFail(
                                "process routing scratch accounting overflow".into(),
                            )
                        })?,
                )
                .ok_or_else(|| {
                    DbError::BackpressureFail("process routing scratch accounting overflow".into())
                })?;
            let temporary_limit = self
                .graph_budget
                .checked_sub(self.live_bytes)
                .and_then(|bytes| bytes.checked_sub(input_bytes))
                .and_then(|bytes| bytes.checked_sub(routing_scratch))
                .ok_or_else(|| {
                    DbError::BackpressureFail(
                        "process routing scratch exceeds its temporary state budget".into(),
                    )
                })?;
            let plan = route_checkpointed_batch(
                batch,
                &vnodes,
                &authority.assignment,
                authority.stage.config.self_id,
            )
            .map_err(|error| {
                crate::operator::shuffle_routing_error("process input routing", &error)
            })?;
            if !plan.remote.is_empty() {
                return Err(DbError::ShuffleTerminal(
                    "single-owner process input routed outside local ownership".into(),
                ));
            }
            for route in plan.local {
                routed_bytes = routed_bytes
                    .checked_add(route.batch.get_array_memory_size())
                    .ok_or_else(|| {
                        DbError::BackpressureFail("process routed input byte count overflow".into())
                    })?;
                if routed_bytes > temporary_limit {
                    return Err(DbError::BackpressureFail(
                        "process input routing exceeds its temporary state budget".into(),
                    ));
                }
                routed.push(route.batch);
            }
        }
        self.require_execution_current()?;
        Ok(Some(routed))
    }
}

#[cfg(test)]
mod tests;

pub(super) mod shuffle;
mod transition;
