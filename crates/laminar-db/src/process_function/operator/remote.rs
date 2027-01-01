//! Calls to a worker, which run beside the compute thread.

use std::sync::Arc;

use arrow::array::UInt32Array;
use arrow::compute::take_record_batch;
use laminar_core::state::PartitionKeyCodecV1;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinSet;

use super::open_call::{OpenCall, RowsProgress, StepRows};
use super::results::halt_unless_recoverable;
use super::step_output::StepOutput;
use super::timers::TimerClock;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::remote::{CallMetrics, RemoteProcessClient};
use crate::process_function::{ProcessChanges, ProcessHandler};

struct RunningCall {
    open: OpenCall,
    /// The lane whose rows or keys it covers, or `None` for a timer call between two steps.
    lane: Option<usize>,
}

struct CompletedCall {
    call: RunningCall,
    result: Result<ProcessChanges, DbError>,
}

struct CompletionGuard {
    call: Option<RunningCall>,
    sender: mpsc::Sender<CompletedCall>,
    wake: Arc<Notify>,
}

impl CompletionGuard {
    fn publish(&mut self, result: Result<ProcessChanges, DbError>) {
        let Some(call) = self.call.take() else {
            return;
        };
        // There is room for every running call, so this fails only once the operator is gone.
        let _ = self.sender.try_send(CompletedCall { call, result });
        self.wake.notify_one();
    }
}

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        if self.call.is_some() {
            self.publish(Err(DbError::StatefulOperatorPartialApply(
                "process worker client task ended before returning a result".into(),
            )));
        }
    }
}

/// All rows of some of a step's keys. Its calls run in turn, so each finds the state that the last
/// one left.
struct Lane {
    rows: StepRows,
    progress: RowsProgress,
    is_running: bool,
}

/// The rows of a step, in lanes that run side by side.
struct RowsPhase {
    lanes: Vec<Lane>,
    frontier: InputFrontier,
}

/// Calls of one operator. Only the compute thread changes state; the tasks carry immutable
/// snapshots and return proposals through a bounded channel.
pub(super) struct RemoteExecution {
    runtime: tokio::runtime::Handle,
    wake: Arc<Notify>,
    max_in_flight: usize,
    /// Set until every row of the step is applied. Only timers that go before a row fire meanwhile.
    rows: Option<RowsPhase>,
    /// Whether processing-time timers have the next turn. They get one for each step, so that many
    /// overdue ones do not hold back input, and one after each call for event-time timers.
    processing_timers_next: bool,
    completed_tx: mpsc::Sender<CompletedCall>,
    completed_rx: mpsc::Receiver<CompletedCall>,
    tasks: JoinSet<()>,
    running: usize,
    pub(super) call_metrics: Option<Arc<CallMetrics>>,
}

impl RemoteExecution {
    pub(super) fn new(
        runtime: tokio::runtime::Handle,
        wake: Arc<Notify>,
        max_in_flight: usize,
    ) -> Self {
        let (completed_tx, completed_rx) = mpsc::channel(max_in_flight);
        Self {
            runtime,
            wake,
            max_in_flight,
            rows: None,
            processing_timers_next: false,
            completed_tx,
            completed_rx,
            tasks: JoinSet::new(),
            running: 0,
            call_metrics: None,
        }
    }

    pub(super) fn is_pending(&self) -> bool {
        self.rows.is_some() || self.running != 0
    }

    pub(super) fn is_runnable(&self) -> bool {
        !self.completed_rx.is_empty()
    }

    /// The watermark that the rows of the current step arrived behind, if they waited.
    pub(super) fn rows_waited_behind_us(&self) -> Option<i64> {
        let lane = self.rows.as_ref()?.lanes.first()?;
        lane.rows.waited_behind_us
    }

    fn begin_rows(
        &mut self,
        operator: &ProcessFunctionOperator,
        rows: Option<StepRows>,
        frontier: InputFrontier,
    ) -> Result<(), DbError> {
        let lanes = rows
            .map(|rows| operator.split_into_lanes(rows, self.max_in_flight))
            .transpose()?
            .unwrap_or_default();
        self.rows = Some(RowsPhase { lanes, frontier });
        Ok(())
    }

    /// Start the next call of each lane, and end the phase after the last one.
    fn run_rows(
        &mut self,
        operator: &mut ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
    ) -> Result<(), DbError> {
        let Some(mut phase) = self.rows.take() else {
            return Ok(());
        };
        for (index, lane) in phase.lanes.iter_mut().enumerate() {
            if lane.is_running || lane.progress.is_complete(&lane.rows) {
                continue;
            }
            let open = operator.open_next_call(&lane.rows, &mut lane.progress)?;
            lane.is_running = true;
            self.spawn_call(client, open, Some(index));
        }
        if phase.lanes.iter().any(|lane| lane.is_running) {
            self.rows = Some(phase);
        } else {
            operator.advance_watermark(phase.frontier);
        }
        Ok(())
    }

    /// Start a call for the timers that fire next, unless another call still runs.
    fn run_timers(
        &mut self,
        operator: &mut ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
    ) -> Result<(), DbError> {
        if self.is_pending() {
            return Ok(());
        }
        let limits = operator.descriptor.limits;
        let limit = limits
            .max_batch_rows
            .min(limits.max_timer_callbacks_per_step);
        let clocks = if std::mem::take(&mut self.processing_timers_next) {
            &[TimerClock::ProcessingTime, TimerClock::EventTime][..]
        } else {
            &[TimerClock::EventTime]
        };
        for &clock in clocks {
            let timers = operator.next_timers(clock, limit);
            if !timers.is_empty() {
                self.processing_timers_next = clock == TimerClock::EventTime;
                let open = operator.open_timers(clock, timers, operator.step_time_us)?;
                self.spawn_call(client, open, None);
                break;
            }
        }
        Ok(())
    }

    fn spawn_call(
        &mut self,
        client: &Arc<RemoteProcessClient>,
        open: OpenCall,
        lane: Option<usize>,
    ) {
        let mut guard = CompletionGuard {
            call: Some(RunningCall { open, lane }),
            sender: self.completed_tx.clone(),
            wake: Arc::clone(&self.wake),
        };
        let client = Arc::clone(client);
        let metrics = self.call_metrics.clone();
        self.running += 1;
        self.tasks.spawn_on(
            async move {
                if let Some(call) = &guard.call {
                    let call = &call.open.call;
                    let result = client.invoke_measured(call, metrics.as_deref()).await;
                    guard.publish(result);
                }
            },
            &self.runtime,
        );
    }

    fn apply_completed(
        &mut self,
        operator: &mut ProcessFunctionOperator,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        while let Ok(CompletedCall { call, result }) = self.completed_rx.try_recv() {
            self.running -= 1;
            let changes = result.map_err(|error| match error {
                DbError::Pipeline(failure) => DbError::StatefulOperatorPartialApply(format!(
                    "process worker invocation failed; recover the current graph: {failure}"
                )),
                error => halt_unless_recoverable(error, "process worker invocation failed"),
            })?;
            operator
                .accept_changes(call.open, changes, output)
                .map_err(|error| {
                    halt_unless_recoverable(error, "process worker returned an invalid result")
                })?;
            if let (Some(phase), Some(lane)) = (&mut self.rows, call.lane) {
                phase.lanes[lane].is_running = false;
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
}

impl ProcessFunctionOperator {
    /// Split a step that one call cannot hold, so that calls run side by side. The rows of a key stay
    /// together and in order.
    fn split_into_lanes(&self, rows: StepRows, max_lanes: usize) -> Result<Vec<Lane>, DbError> {
        let call_count = rows
            .rows
            .num_rows()
            .div_ceil(self.descriptor.limits.max_batch_rows);
        let lane_count = call_count.min(max_lanes);
        let lane = |rows| Lane {
            rows,
            progress: RowsProgress::default(),
            is_running: false,
        };
        if lane_count < 2 {
            return Ok(vec![lane(rows)]);
        }
        let waited_behind_us = rows.waited_behind_us;
        let mut row_indices = vec![Vec::new(); lane_count];
        for (row, key) in (0_u32..).zip(&rows.keys) {
            // The high bits, because a node owns vnodes by the low ones.
            let hash = u128::from(PartitionKeyCodecV1::hash_encoded(key.data()));
            let index = (hash * lane_count as u128) >> 64;
            row_indices[usize::try_from(index).unwrap_or_default()].push(row);
        }
        row_indices
            .into_iter()
            .filter(|indices| !indices.is_empty())
            .map(|indices| {
                let rows = take_record_batch(&rows.rows, &UInt32Array::from(indices))
                    .map_err(|error| DbError::Pipeline(format!("split process input: {error}")))?;
                self.step_rows(rows, waited_behind_us).map(lane)
            })
            .collect()
    }

    /// Begin a step with `rows` and `frontier`, or continue with the calls of the last one.
    pub(super) fn process_remote(
        &mut self,
        rows: Option<StepRows>,
        frontier: InputFrontier,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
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
            let was_idle = !remote.is_pending();
            if was_idle {
                remote.processing_timers_next = true;
                remote.begin_rows(self, rows, frontier)?;
            }
            remote.apply_completed(self, output)?;
            // With another call always in flight, a drain would last as long as the catch-up.
            let starts_due_work = was_idle || !self.draining || self.must_apply_rows_before_cut();
            if starts_due_work && !remote.is_pending() {
                // Between two calls for timers, or a long catch-up keeps ready rows waiting.
                let rows = self.release_waiting_rows()?;
                remote.begin_rows(self, rows, frontier)?;
            }
            remote.run_rows(self, &client)?;
            if starts_due_work {
                remote.run_timers(self, &client)
            } else {
                Ok(())
            }
        })();
        self.remote = Some(remote);
        result
    }
}
