use super::open_call::StepRows;
use super::restoration::MAX_OPERATOR_FRAME_BYTES;
use super::results::halt_unless_recoverable;
use super::step_output::StepOutput;
use super::{KeyedStateSize, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator::capability::{OperatorCapability, OperatorImplementation};
use crate::operator_graph::{
    CapturedVnodeState, GraphExecutionMode, GraphOperator, InputFrontier,
    ManagedStateAccountingSnapshot, OperatorCheckpoint, StateFrameCapture,
};
#[cfg(feature = "process-remote")]
use crate::process_function::ProcessHandler;
use arrow::array::RecordBatch;
use async_trait::async_trait;

#[async_trait]
impl GraphOperator for ProcessFunctionOperator {
    fn cluster_capability(&self) -> OperatorCapability {
        OperatorCapability::fixed(OperatorImplementation::ProcessFunction)
    }

    fn managed_state_accounting(&self) -> Option<ManagedStateAccountingSnapshot> {
        #[cfg(feature = "cluster")]
        let (prepared, retired) = self.vnode_transition.accounting();
        #[cfg(not(feature = "cluster"))]
        let (prepared, retired) = (0, 0);
        #[cfg(feature = "cluster")]
        let live = self
            .keyed_bytes()
            .saturating_add(self.cluster_retained_bytes());
        #[cfg(not(feature = "cluster"))]
        let live = self.keyed_bytes();
        Some(ManagedStateAccountingSnapshot {
            live,
            prepared,
            retired,
        })
    }

    fn process_state_size(&self) -> Option<KeyedStateSize> {
        Some(KeyedStateSize {
            keys: self.key_count,
            timers: self.timer_count,
        })
    }

    #[cfg(feature = "cluster")]
    fn bind_startup_assignment(
        &mut self,
        assignment: &laminar_core::checkpoint::CheckpointAssignmentFence,
        owned_vnodes: &[u32],
    ) -> Result<(), DbError> {
        if !self.vnode_transition.is_idle() || self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process assignment binding requires drained invocations and no staged transition"
                    .into(),
            ));
        }
        if !assignment.is_canonical()
            || assignment.vnode_count != self.vnode_count.get()
            || owned_vnodes.windows(2).any(|pair| pair[0] >= pair[1])
            || owned_vnodes
                .iter()
                .any(|vnode| *vnode >= self.vnode_count.get())
        {
            return Err(DbError::Checkpoint(
                "process startup assignment or owned vnode roster is invalid".into(),
            ));
        }
        if self
            .assignment_fence
            .as_ref()
            .is_some_and(|current| current != assignment)
        {
            return Err(DbError::Checkpoint(
                "process startup cannot replace an installed assignment".into(),
            ));
        }
        if !self.metadata_restored && !self.is_fresh() {
            return Err(DbError::Checkpoint(
                "process startup assignment requires fresh or restored state".into(),
            ));
        }
        for (slot, keys) in self.vnodes.iter().enumerate() {
            if keys.is_empty() {
                continue;
            }
            let vnode = u32::try_from(slot)
                .map_err(|_| DbError::Checkpoint("process vnode is out of range".into()))?;
            if owned_vnodes.binary_search(&vnode).is_err() {
                return Err(DbError::Checkpoint(
                    "process startup image contains state outside local ownership".into(),
                ));
            }
        }
        if self.assignment_fence.is_none() {
            self.assignment_fence = Some(assignment.clone());
        }
        Ok(())
    }

    fn set_managed_state_budget(&mut self, bytes: usize) {
        self.graph_budget = bytes;
    }

    #[cfg(feature = "cluster")]
    fn bind_process_execution_authority(&mut self) -> Result<(), DbError> {
        let stage = match &self.execution {
            super::execution::ProcessExecution::AwaitingAssignment(stage)
                if self.vnode_transition.is_idle() && !self.has_unfinished_step() =>
            {
                stage
            }
            _ => {
                return Err(DbError::Checkpoint(
                    "process execution binding requires a private startup graph".into(),
                ))
            }
        };
        let assignment = self.assignment_fence.as_ref().ok_or_else(|| {
            DbError::Checkpoint("process execution requires bound startup state".into())
        })?;
        let authority = super::execution::ProcessExecutionAuthority::bind(stage, assignment)?;
        if authority.is_distributed() {
            if self.metadata_restored
                && matches!(
                    self.shuffle,
                    super::execution::shuffle::ShuffleState::Unbound
                )
            {
                return Err(DbError::Checkpoint(
                    "distributed process restore requires persisted shuffle frontiers".into(),
                ));
            }
            let shuffle =
                super::execution::shuffle::ProcessShuffle::new(&authority, &self.shuffle)?;
            if self
                .keyed_bytes()
                .saturating_add(self.cluster_retained_bytes())
                .saturating_add(shuffle.retained_bytes())
                > self.graph_budget
            {
                return Err(DbError::Checkpoint(
                    "process shuffle startup exceeds its retained-state budget".into(),
                ));
            }
            self.shuffle = super::execution::shuffle::ShuffleState::Active(Box::new(shuffle));
            self.execution = super::execution::ProcessExecution::Distributed(authority);
        } else {
            if !matches!(
                self.shuffle,
                super::execution::shuffle::ShuffleState::Unbound
            ) {
                return Err(DbError::Checkpoint(
                    "process shuffle restore cannot discard its distributed frontier roster".into(),
                ));
            }
            self.execution = super::execution::ProcessExecution::SingleOwner(authority);
        }
        Ok(())
    }

    #[cfg(feature = "cluster")]
    fn bind_cluster_topology(&mut self, topology: laminar_core::shuffle::ShuffleTopologyFence) {
        self.execution.bind_topology(topology);
    }

    async fn initialize_managed_state(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    async fn process(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        let frontiers = watermarks
            .iter()
            .copied()
            .map(|watermark| InputFrontier {
                watermark: (watermark != i64::MIN).then_some(watermark),
                idle: false,
            })
            .collect::<Vec<_>>();
        self.process_with_frontiers(inputs, &frontiers).await
    }

    async fn process_with_frontiers(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        frontiers: &[InputFrontier],
    ) -> Result<Vec<RecordBatch>, DbError> {
        if inputs.len() > 1 || frontiers.len() != 1 {
            return Err(DbError::InvalidOperation(
                "process function requires exactly one input frontier".into(),
            ));
        }
        let input = inputs.first().map_or(&[][..], Vec::as_slice);
        let output = if self.wants_input() {
            self.process_delivery(input, frontiers[0])
        } else if input.is_empty() {
            self.process_earlier_work()
        } else {
            Err(DbError::StatefulOperatorPartialApply(
                "process function received input while earlier work was pending".into(),
            ))
        }?;
        // A drain keeps such work for after the cut, and would spin on the wake.
        if !self.draining && self.deferred_work_is_runnable() {
            if let Some(wake) = &self.work_wake {
                wake.notify_one();
            }
        }
        Ok(output)
    }

    fn take_side_output(&mut self) -> Vec<Vec<RecordBatch>> {
        std::mem::take(&mut self.finished_side_output)
    }

    fn output_frontier(&self, input: InputFrontier) -> InputFrontier {
        #[cfg(feature = "cluster")]
        let input = self
            .shuffle
            .active()
            .map_or(input, super::execution::shuffle::ProcessShuffle::frontier);
        // The graph can offer a frontier whose input still waits for a step. A queued row behind
        // the applied watermark will be dropped, so the output may go as far as that watermark.
        let reached_ms = self.applied_watermark_ms().unwrap_or(i64::MIN);
        #[cfg(feature = "process-remote")]
        let reached_ms = match &self.remote {
            // Rows that waited arrived behind an earlier watermark, and their output is still to come.
            Some(remote) => remote
                .rows_waited_behind_us()
                .map_or(reached_ms, |us| reached_ms.min(us.div_euclid(1_000))),
            None => reached_ms,
        };
        let mut output = input.with_watermark_ceiling(Some(reached_ms));
        output.idle &= self.wants_input();
        // Behind an idle output, a node that keys move to could still write below this watermark.
        #[cfg(feature = "cluster")]
        {
            output.idle &= matches!(self.execution, super::execution::ProcessExecution::Local);
        }
        output.held_at(self.due_work_hold_ms())
    }

    fn deferred_work_is_runnable(&self) -> bool {
        if !self.step_pending() {
            return !self.backlog.is_empty()
                || self.has_due_work()
                || self.has_due_processing_timer()
                || self.has_expiry_check_due();
        }
        #[cfg(feature = "cluster")]
        if self
            .shuffle
            .active()
            .is_some_and(super::execution::shuffle::ProcessShuffle::runnable)
        {
            return true;
        }
        #[cfg(feature = "process-remote")]
        if let Some(remote) = &self.remote {
            return remote.is_runnable();
        }
        false
    }

    fn wants_input(&self) -> bool {
        !self.has_unfinished_step() && !self.due_work_goes_first()
    }

    /// Due timers and the rows that wait for them are part of the state, so a cut may leave them
    /// unless the rows are too many.
    fn checkpoint_drain_pending(&self) -> bool {
        self.has_unfinished_step() || self.must_apply_rows_before_cut()
    }

    fn set_execution_mode(&mut self, mode: GraphExecutionMode) {
        self.draining = mode.is_checkpoint_pass();
    }

    fn set_free_managed_state(&mut self, bytes: usize) {
        self.waiting_room = self.charged_waiting_bytes().saturating_add(bytes);
    }

    fn advances_frontier_without_input(&self) -> bool {
        true
    }

    #[cfg(feature = "cluster")]
    fn restored_output_frontier(&self) -> Option<InputFrontier> {
        self.metadata_restored.then(|| {
            self.output_frontier(InputFrontier {
                watermark: self.applied_watermark_ms(),
                idle: false,
            })
        })
    }

    #[cfg(feature = "cluster")]
    fn stage_checkpointed_shuffle(
        &mut self,
        stage: &str,
        batch: crate::operator::RetainedBatch,
        _watermark: i64,
    ) -> Result<(), DbError> {
        self.retain_shuffle_data(stage, batch)
    }

    #[cfg(feature = "cluster")]
    fn stage_checkpointed_shuffle_frontier(
        &mut self,
        stage: &str,
        peer: u64,
        frontier: InputFrontier,
        assignment_version: u64,
        recovery_gen: u64,
    ) -> Result<(), DbError> {
        self.retain_shuffle_frontier(stage, peer, frontier, assignment_version, recovery_gen)
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        if self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process input and worker invocations must drain before checkpoint capture".into(),
            ));
        }
        let frame = self.checkpoint_frame();
        let data = serde_json::to_vec(&frame)
            .map_err(|error| DbError::Checkpoint(format!("encode process checkpoint: {error}")))?;
        if data.len() > MAX_OPERATOR_FRAME_BYTES {
            return Err(DbError::Checkpoint(
                "process metadata frame exceeds its size bound".into(),
            ));
        }
        Ok(Some(OperatorCheckpoint { data }))
    }

    fn restore(&mut self, checkpoint: OperatorCheckpoint) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        if !self.vnode_transition.is_idle() || self.assignment_fence.is_some() {
            return Err(DbError::Checkpoint(
                "process metadata restore requires an unbound operator without a vnode transition"
                    .into(),
            ));
        }
        if !self.is_fresh() || self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process metadata restore requires a fresh operator before input admission".into(),
            ));
        }
        let frame = self.decode_metadata(&checkpoint.data)?;
        #[cfg(feature = "cluster")]
        if frame.shuffle.is_some()
            && !matches!(
                self.execution,
                super::execution::ProcessExecution::AwaitingAssignment(_)
            )
        {
            return Err(DbError::Checkpoint(
                "distributed process restore requires cluster execution selection".into(),
            ));
        }
        self.watermark_us = frame.watermark_us;
        #[cfg(feature = "cluster")]
        if let Some(shuffle) = frame.shuffle {
            self.shuffle = super::execution::shuffle::ShuffleState::Restored(Box::new(shuffle));
        }
        self.metadata_restored = true;
        Ok(())
    }

    fn checkpoint_vnodes(
        &mut self,
        required_vnodes: &[u32],
        vnode_count: u32,
        max_capture_bytes: u64,
    ) -> Result<Option<Vec<CapturedVnodeState>>, DbError> {
        if self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process worker invocation must drain before vnode capture".into(),
            ));
        }
        if vnode_count != self.vnode_count.get() {
            return Err(DbError::Checkpoint("process vnode domain changed".into()));
        }
        let mut remaining = max_capture_bytes;
        let mut captured = Vec::with_capacity(required_vnodes.len());
        for &vnode in required_vnodes {
            let keys = self.vnodes.get(vnode as usize).ok_or_else(|| {
                DbError::Checkpoint("process checkpoint requested invalid vnode".into())
            })?;
            let max_bytes = usize::try_from(remaining).unwrap_or(usize::MAX);
            let bytes = self.frame_codec().encode(vnode, keys, max_bytes)?;
            remaining = remaining
                .checked_sub(u64::try_from(bytes.capacity()).unwrap_or(u64::MAX))
                .ok_or_else(|| {
                    DbError::Checkpoint("process vnode capture budget exceeded".into())
                })?;
            captured.push(CapturedVnodeState {
                vnode,
                state: Some(StateFrameCapture::encoded(bytes)),
            });
        }
        Ok(Some(captured))
    }

    fn restore_vnode(&mut self, vnode: u32, vnode_count: u32, bytes: &[u8]) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        if !self.vnode_transition.is_idle() || self.assignment_fence.is_some() {
            return Err(DbError::Checkpoint(
                "process vnode restore requires an unbound operator without a vnode transition"
                    .into(),
            ));
        }
        // RECOVERY: vnode bytes do not repeat the state contract. Validate it in the whole
        // frame before installing keyed data, and keep worker proposals outside this restore cut.
        if !self.metadata_restored || self.has_unfinished_step() {
            return Err(DbError::Checkpoint(
                "process vnode restore requires validated metadata and no pending invocation"
                    .into(),
            ));
        }
        if vnode_count != self.vnode_count.get() || vnode >= vnode_count {
            return Err(DbError::Checkpoint(
                "process restore vnode domain mismatch".into(),
            ));
        }
        if !self.vnodes[vnode as usize].is_empty() {
            return Err(DbError::Checkpoint("process vnode restored twice".into()));
        }
        let available_bytes = self.graph_budget.saturating_sub(self.keyed_bytes());
        #[cfg(feature = "cluster")]
        let available_bytes = available_bytes.saturating_sub(self.cluster_retained_bytes());
        let restored = self.decode_vnode(vnode, bytes, available_bytes, self.watermark_us)?;
        let state_bytes = self.state_bytes + restored.state_bytes;
        let key_count = self.key_count + restored.keys.state.len();
        let timer_count = self.timer_count + restored.timer_count;
        self.check_restored_limits(state_bytes, key_count, timer_count)?;
        self.timers.extend(restored.timers);
        self.expiry_checks.extend(restored.expiry_checks);
        self.ready_keys.extend(restored.ready_keys);
        self.arrivals.add_all(restored.arrivals);
        self.vnodes[vnode as usize] = restored.keys;
        self.note_vnode_watermark(vnode as usize);
        self.state_bytes = state_bytes;
        self.waiting_bytes += restored.waiting_bytes;
        self.key_count = key_count;
        self.timer_count = timer_count;
        Ok(())
    }

    #[cfg(feature = "cluster")]
    fn prepare_vnode_transition(
        &mut self,
        transition: crate::operator_graph::ManagedVnodeTransition<'_>,
    ) -> Result<(), DbError> {
        let prepared = self.prepare_transition(&transition)?;
        self.vnode_transition = super::transition::ProcessVnodeTransition::Prepared(prepared);
        Ok(())
    }

    #[cfg(feature = "cluster")]
    fn abort_vnode_transition(&mut self) {
        self.vnode_transition.abort();
    }

    #[cfg(feature = "cluster")]
    fn publish_vnode_transition(&mut self) {
        self.publish_transition();
    }

    #[cfg(feature = "cluster")]
    fn finish_vnode_transition(&mut self) {
        self.vnode_transition.finish();
    }
}

impl ProcessFunctionOperator {
    fn applied_watermark_ms(&self) -> Option<i64> {
        (self.watermark_us != i64::MIN).then(|| self.watermark_us.div_euclid(1_000))
    }

    /// What state, timers and waiting rows count against the state budget.
    pub(super) fn keyed_bytes(&self) -> usize {
        self.state_bytes
            .saturating_add(self.charged_waiting_bytes())
    }

    /// Whether input the graph handed over is not applied yet, or a call has not returned.
    pub(super) fn has_unfinished_step(&self) -> bool {
        !self.backlog.is_empty() || self.step_pending()
    }

    /// Whether an earlier step still waits for a worker or for the shuffle.
    pub(super) fn step_pending(&self) -> bool {
        #[cfg(feature = "cluster")]
        if self
            .shuffle
            .active()
            .is_some_and(super::execution::shuffle::ProcessShuffle::pending)
        {
            return true;
        }
        self.is_applying()
    }

    /// Whether rows handed to the handler's step are not applied yet.
    pub(super) fn is_applying(&self) -> bool {
        #[cfg(feature = "process-remote")]
        if let Some(remote) = &self.remote {
            return remote.is_pending();
        }
        false
    }

    /// Apply one step's input. In a distributed assignment, first send each row to its key's owner.
    pub(super) fn process_step(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        #[cfg(feature = "cluster")]
        if matches!(
            self.execution,
            super::execution::ProcessExecution::Distributed(_)
        ) {
            return self.process_shuffled(input, frontier);
        }
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        self.apply_process_step(input, frontier)
    }

    pub(super) fn apply_process_step(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        let mut output = self.begin_output();
        if !self.descriptor.processing_time_timer_names.is_empty() {
            self.step_time_us = Some(self.clock.now_us());
        }
        let rows = if self.is_applying() {
            None
        } else if let Some(arrived) = self.on_time_rows(input, &mut output)? {
            self.has_applied_rows = true;
            self.keep_blocked_rows(arrived)?
        } else {
            self.release_waiting_rows()?
        };
        #[cfg(feature = "process-remote")]
        if matches!(&self.handler, ProcessHandler::Remote(_)) {
            #[cfg(feature = "cluster")]
            self.require_execution_current()?;
            self.process_remote(rows, frontier, &mut output)
                .map_err(|error| halt_unless_recoverable(error, "process worker step failed"))?;
            self.remove_expired_keys();
            return self.finish_output(output);
        }
        self.apply_native_step(rows, frontier, &mut output)
            .map_err(|error| halt_unless_recoverable(error, "process function rejected a call"))?;
        self.remove_expired_keys();
        self.finish_output(output)
    }

    fn apply_native_step(
        &mut self,
        rows: Option<StepRows>,
        frontier: InputFrontier,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        if let Some(rows) = rows {
            self.process_rows(&rows, output)?;
        }
        self.advance_watermark(frontier);
        self.fire_due_timers(output)
    }

    pub(super) fn advance_watermark(&mut self, frontier: InputFrontier) {
        let Some(watermark_ms) = frontier.watermark else {
            return;
        };
        let had_watermark = self.watermark_us != i64::MIN;
        self.watermark_us = self.watermark_us.max(watermark_ms.saturating_mul(1_000));
        if !had_watermark {
            self.start_missing_ttls();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::process_function::operator::OperatorFrame;

    #[test]
    fn metadata_frame_bound_covers_maximum_field_widths() {
        let frame = OperatorFrame {
            codec: u32::MAX,
            state_contract_sha256: "f".repeat(64),
            implementation_digest: "f".repeat(64),
            partitioning_abi: u16::MAX,
            vnode_count: u32::MAX,
            watermark_us: i64::MIN,
            #[cfg(feature = "cluster")]
            shuffle: None,
        };
        assert!(
            serde_json::to_vec(&frame).unwrap().len()
                <= super::super::restoration::MAX_LOCAL_METADATA_FRAME_BYTES
        );
    }
}
