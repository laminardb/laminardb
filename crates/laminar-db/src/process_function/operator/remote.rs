use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow::array::RecordBatch;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::results::halt_unless_recoverable;
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::remote::{RemoteInvocationScope, RemoteProcessClient};
use crate::process_function::{ProcessActivation, ProcessActivationResult, ProcessHandler};

/// The assignment and recovery a call was issued under. Its result applies to no other.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct CallGenerations {
    pub(super) owner: u64,
    pub(super) recovery: u64,
}

impl CallGenerations {
    pub(super) const LOCAL: Self = Self {
        owner: 0,
        recovery: 0,
    };
}

struct QueuedInput {
    id: u64,
    key: Vec<u8>,
    event_time_us: i64,
    row: RecordBatch,
}

struct CompletedCall {
    activations: Vec<ProcessActivation>,
    generations: CallGenerations,
    result: Result<Vec<ProcessActivationResult>, DbError>,
}

struct CompletionGuard {
    activations: Option<Vec<ProcessActivation>>,
    generations: CallGenerations,
    sender: mpsc::Sender<CompletedCall>,
    wake: Arc<Notify>,
    send_failed: Arc<AtomicBool>,
}

impl CompletionGuard {
    fn publish(&mut self, result: Result<Vec<ProcessActivationResult>, DbError>) {
        let Some(activations) = self.activations.take() else {
            return;
        };
        if self
            .sender
            .try_send(CompletedCall {
                activations,
                generations: self.generations,
                result,
            })
            .is_err()
        {
            self.send_failed.store(true, Ordering::Release);
        }
        self.wake.notify_one();
    }
}

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        if self.activations.is_some() {
            self.publish(Err(DbError::StatefulOperatorPartialApply(
                "process worker client task ended before returning a result".into(),
            )));
        }
    }
}

/// The output of a step's finished calls. A call covers the keys of one vnode, so its output alone
/// is too small for a sink that waits for its broker per batch.
struct HeldOutput {
    output: StepOutput,
    /// No later than any row held here, so the published watermark must stay below it.
    earliest_us: i64,
}

/// One bounded graph-step roster. Only the compute thread mutates authoritative state; tasks
/// carry immutable snapshots and return proposals through a bounded channel.
pub(super) struct RemoteExecution {
    runtime: tokio::runtime::Handle,
    wake: Arc<Notify>,
    operator_id: String,
    max_in_flight: usize,
    queued: VecDeque<QueuedInput>,
    busy_keys: BTreeSet<Vec<u8>>,
    completed_tx: mpsc::Sender<CompletedCall>,
    completed_rx: mpsc::Receiver<CompletedCall>,
    send_failed: Arc<AtomicBool>,
    tasks: JoinSet<()>,
    running: usize,
    input_pending: bool,
    target_watermark_us: i64,
    timer_callbacks: usize,
    held: Option<HeldOutput>,
}

impl RemoteExecution {
    pub(super) fn new(
        runtime: tokio::runtime::Handle,
        wake: Arc<Notify>,
        operator_id: String,
        max_in_flight: usize,
    ) -> Self {
        let (completed_tx, completed_rx) = mpsc::channel(max_in_flight);
        Self {
            runtime,
            wake,
            operator_id,
            max_in_flight,
            queued: VecDeque::new(),
            busy_keys: BTreeSet::new(),
            completed_tx,
            completed_rx,
            send_failed: Arc::new(AtomicBool::new(false)),
            tasks: JoinSet::new(),
            running: 0,
            input_pending: false,
            target_watermark_us: i64::MIN,
            timer_callbacks: 0,
            held: None,
        }
    }

    pub(super) fn held_output_from_us(&self) -> Option<i64> {
        self.held.as_ref().map(|held| held.earliest_us)
    }

    /// The held output, once the step ends or it fills a batch of `rows`.
    fn release_output(&mut self, rows: usize) -> Result<Vec<RecordBatch>, DbError> {
        let step_ended = !self.is_pending();
        self.held
            .take_if(|held| step_ended || held.output.fills_batch(rows))
            .map_or_else(|| Ok(Vec::new()), |held| held.output.into_batches())
    }

    pub(super) fn is_pending(&self) -> bool {
        self.input_pending || self.running != 0 || !self.queued.is_empty()
    }

    pub(super) fn is_runnable(&self) -> bool {
        self.send_failed.load(Ordering::Acquire)
            || !self.completed_rx.is_empty()
            || (self.running == 0 && !self.queued.is_empty())
    }

    fn begin_input(
        &mut self,
        operator: &mut ProcessFunctionOperator,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<(), DbError> {
        let mut next_id = operator.next_activation_id;
        let mut queued = VecDeque::new();
        for batch in input {
            let keyed = operator.key_input(batch)?;
            operator.count_late_rows(&keyed);
            for row in keyed.on_time_rows(operator.watermark_us) {
                queued.push_back(QueuedInput {
                    id: next_id,
                    key: row.key.data().to_vec(),
                    event_time_us: row.event_time_us,
                    row: batch.slice(row.index, 1),
                });
                next_id = next_id.checked_add(1).ok_or_else(|| {
                    DbError::PipelineTerminal("process activation ID exhausted".into())
                })?;
            }
        }
        #[cfg(feature = "cluster")]
        Self::reserve_queued_activation_ids(operator, &mut queued)?;
        operator.next_activation_id = next_id;
        self.queued = queued;
        self.input_pending = true;
        self.target_watermark_us = frontier
            .watermark
            .map_or(i64::MIN, |ms| ms.saturating_mul(1_000));
        Ok(())
    }

    #[cfg(feature = "cluster")]
    fn reserve_queued_activation_ids(
        operator: &mut ProcessFunctionOperator,
        queued: &mut VecDeque<QueuedInput>,
    ) -> Result<(), DbError> {
        // IDs follow accepted channel order before the key-distinct scheduler changes batches.
        for (index, row) in queued.iter_mut().enumerate() {
            match operator.reserve_activation_id(&row.key, row.id) {
                Ok(id) => row.id = id,
                Err(error) => {
                    for row in queued.iter().take(index).rev() {
                        operator.reclaim_activation_id(row.id);
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn dispatch_input(
        &mut self,
        operator: &ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
    ) -> Result<(), DbError> {
        while self.running < self.max_in_flight && !self.queued.is_empty() {
            let Some(vnode) = self
                .queued
                .iter()
                .find(|row| !self.busy_keys.contains(&row.key))
                .map(|row| operator.vnode_for(&row.key))
            else {
                break;
            };
            let scan = self.queued.len();
            let mut activations = Vec::new();
            for _ in 0..scan {
                let Some(row) = self.queued.pop_front() else {
                    break;
                };
                if activations.len() == operator.descriptor.limits.max_batch_rows
                    || operator.vnode_for(&row.key) != vnode
                    || !self.busy_keys.insert(row.key.clone())
                {
                    self.queued.push_back(row);
                    continue;
                }
                activations.push(operator.activation_for_row(
                    &row.row,
                    0,
                    row.key,
                    row.event_time_us,
                    row.id,
                ));
            }
            if activations.is_empty() {
                break;
            }
            self.spawn_call(operator, client, vnode, activations)?;
        }
        Ok(())
    }

    fn dispatch_timers(
        &mut self,
        operator: &mut ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
    ) -> Result<(), DbError> {
        while self.running < self.max_in_flight
            && self.timer_callbacks < operator.descriptor.limits.max_timer_callbacks_per_step
        {
            let Some(timer) = operator.next_timer(|key| self.busy_keys.contains(key)) else {
                break;
            };
            let key = timer.key.clone();
            let activation = operator.timer_activation(timer)?;
            let next_id = operator.next_activation_id.checked_add(1).ok_or_else(|| {
                DbError::PipelineTerminal("process activation ID exhausted".into())
            })?;
            #[cfg(feature = "cluster")]
            let activation = {
                let mut activation = activation;
                activation.id = operator.reserve_activation_id(&activation.key, activation.id)?;
                activation
            };
            operator.next_activation_id = next_id;
            self.busy_keys.insert(key);
            self.timer_callbacks += 1;
            let vnode = operator.vnode_for(&activation.key);
            self.spawn_call(operator, client, vnode, vec![activation])?;
        }
        Ok(())
    }

    fn spawn_call(
        &mut self,
        operator: &ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
        vnode: usize,
        activations: Vec<ProcessActivation>,
    ) -> Result<(), DbError> {
        let vnode = u32::try_from(vnode).map_err(|_| {
            DbError::PipelineTerminal("process vnode index exceeds protocol domain".into())
        })?;
        let batch_id = Uuid::new_v4();
        let mut attempt_id = Uuid::new_v4();
        if attempt_id == batch_id {
            attempt_id = Uuid::from_u128(batch_id.as_u128() ^ 1);
        }
        let generations = operator.call_generations()?;
        let scope = RemoteInvocationScope {
            operator_id: self.operator_id.clone(),
            vnode,
            vnode_count: operator.vnode_count.get(),
            owner_generation: generations.owner,
            recovery_generation: generations.recovery,
            batch_id,
            attempt_id,
        };
        let client = Arc::clone(client);
        let guard = CompletionGuard {
            activations: Some(activations),
            generations,
            sender: self.completed_tx.clone(),
            wake: Arc::clone(&self.wake),
            send_failed: Arc::clone(&self.send_failed),
        };
        self.running += 1;
        self.tasks.spawn_on(
            async move {
                let mut guard = guard;
                let result = client
                    .invoke(&scope, guard.activations.as_deref().unwrap_or_default())
                    .await;
                guard.publish(result);
            },
            &self.runtime,
        );
        Ok(())
    }

    fn drain_completed(&mut self, operator: &mut ProcessFunctionOperator) -> Result<(), DbError> {
        if self.send_failed.load(Ordering::Acquire) {
            return Err(DbError::StatefulOperatorPartialApply(
                "process worker completion channel lost a result".into(),
            ));
        }
        while let Ok(completed) = self.completed_rx.try_recv() {
            if operator.call_generations()? != completed.generations {
                return Err(DbError::StatefulOperatorPartialApply(
                    "process worker response belongs to a stale assignment or recovery generation"
                        .into(),
                ));
            }
            self.running = self.running.checked_sub(1).ok_or_else(|| {
                DbError::StatefulOperatorPartialApply(
                    "process invocation accounting underflow".into(),
                )
            })?;
            let response = completed.result.map_err(|error| {
                DbError::StatefulOperatorPartialApply(format!(
                    "process worker invocation failed; recover the current graph: {error}"
                ))
            })?;
            let held = self.held.get_or_insert_with(|| HeldOutput {
                output: StepOutput::new(&operator.descriptor),
                earliest_us: i64::MAX,
            });
            operator
                .accept_results(&completed.activations, response, &mut held.output)
                .map_err(|error| {
                    halt_unless_recoverable(error, "process worker returned an invalid result")
                })?;
            for activation in completed.activations {
                held.earliest_us = held.earliest_us.min(activation.event_time_us);
                self.busy_keys.remove(activation.key.as_ref());
            }
        }
        while let Some(task) = self.tasks.try_join_next() {
            if task.is_err() {
                return Err(DbError::StatefulOperatorPartialApply(
                    "process worker client task ended without a response".into(),
                ));
            }
        }
        Ok(())
    }

    fn finish_input(&mut self, operator: &mut ProcessFunctionOperator) {
        if self.input_pending && self.queued.is_empty() && self.running == 0 {
            operator.watermark_us = operator.watermark_us.max(self.target_watermark_us);
            self.input_pending = false;
        }
    }

    fn finish_step_if_idle(&mut self) {
        if !self.is_pending() {
            self.timer_callbacks = 0;
        }
    }
}

impl ProcessFunctionOperator {
    #[cfg_attr(not(feature = "cluster"), allow(clippy::unnecessary_wraps))]
    fn call_generations(&self) -> Result<CallGenerations, DbError> {
        #[cfg(feature = "cluster")]
        return self.execution_generations();
        #[cfg(not(feature = "cluster"))]
        Ok(CallGenerations::LOCAL)
    }

    pub(super) fn process_remote(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        let ProcessHandler::Remote(client) = &self.handler else {
            return Err(DbError::Pipeline(
                "native process entered remote execution".into(),
            ));
        };
        let client = Arc::clone(client);
        let Some(mut remote) = self.remote.take() else {
            return Err(DbError::StatefulOperatorPartialApply(
                "process worker scheduler is missing".into(),
            ));
        };
        let result = (|| {
            if !remote.is_pending() && self.rows_behind_timers.is_none() {
                remote.begin_input(self, input, frontier)?;
            }
            remote.drain_completed(self)?;
            if remote.running == 0 {
                if let Some(released) = self.release_rows_behind_timers() {
                    remote.begin_input(self, &released.rows, released.frontier)?;
                }
            }
            remote.dispatch_input(self, &client)?;
            remote.finish_input(self);
            if !remote.input_pending {
                remote.dispatch_timers(self, &client)?;
            }
            remote.finish_step_if_idle();
            remote.release_output(self.descriptor.limits.max_batch_rows)
        })();
        self.remote = Some(remote);
        result
    }
}
