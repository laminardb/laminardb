//! Calls to a worker, which run beside the compute thread.

use std::sync::Arc;

use arrow::array::{RecordBatch, UInt32Array};
use arrow::compute::take_record_batch;
use laminar_core::state::PartitionKeyCodecV1;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinSet;

use super::open_call::{OpenCall, StepRows};
use super::results::halt_unless_recoverable;
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::remote::{CallMetrics, RemoteProcessClient};
use crate::process_function::{ProcessChanges, ProcessHandler};

struct RunningCall {
    open: OpenCall,
    /// The lane whose rows it covers, or `None` for a timer call.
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
    next_row: usize,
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
    /// Set until every row of the step is applied. No timer fires meanwhile.
    rows: Option<RowsPhase>,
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

    /// The watermark that the rows of the current step arrived behind.
    pub(super) fn rows_watermark_us(&self) -> Option<i64> {
        let phase = self.rows.as_ref()?;
        phase.lanes.first().map(|lane| lane.rows.watermark_us)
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
        let max_rows = operator.descriptor.limits.max_batch_rows;
        for (index, lane) in phase.lanes.iter_mut().enumerate() {
            let row_count = lane.rows.rows.num_rows();
            if lane.is_running || lane.next_row == row_count {
                continue;
            }
            let end = row_count.min(lane.next_row.saturating_add(max_rows));
            let open = operator.open_rows(&lane.rows, lane.next_row..end)?;
            self.spawn_call(client, open, Some(index));
            lane.next_row = end;
            lane.is_running = true;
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
        operator: &ProcessFunctionOperator,
        client: &Arc<RemoteProcessClient>,
    ) -> Result<(), DbError> {
        if self.is_pending() {
            return Ok(());
        }
        let limits = operator.descriptor.limits;
        let timers = operator.next_timers(
            limits
                .max_batch_rows
                .min(limits.max_timer_callbacks_per_step),
        );
        if timers.is_empty() {
            return Ok(());
        }
        let open = operator.open_timers(timers)?;
        self.spawn_call(client, open, None);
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
            next_row: 0,
            is_running: false,
        };
        if lane_count < 2 {
            return Ok(vec![lane(rows)]);
        }
        let watermark_us = rows.watermark_us;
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
                self.step_rows(rows, watermark_us).map(lane)
            })
            .collect()
    }

    /// Begin a step with `rows` and `frontier`, or continue with the calls of the last one.
    pub(super) fn process_remote(
        &mut self,
        rows: Option<StepRows>,
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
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
        let mut output = StepOutput::new(&self.descriptor);
        let result = (|| {
            let was_idle = !remote.is_pending();
            if was_idle {
                remote.begin_rows(self, rows, frontier)?;
            }
            remote.apply_completed(self, &mut output)?;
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
        result?;
        output.into_batches()
    }
}
