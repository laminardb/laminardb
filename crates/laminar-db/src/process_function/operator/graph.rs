use super::restoration::MAX_OPERATOR_FRAME_BYTES;
use super::results::halt_unless_recoverable;
use super::step_output::StepOutput;
use super::{vnode_frame, ProcessFunctionOperator};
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
            .live_bytes
            .saturating_add(self.cluster_retained_bytes());
        #[cfg(not(feature = "cluster"))]
        let live = self.live_bytes;
        Some(ManagedStateAccountingSnapshot {
            live,
            prepared,
            retired,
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
        if !self.metadata_restored
            && (self.next_activation_id != 0
                || self.next_timer_generation != 0
                || self.watermark_us != i64::MIN
                || self.key_count != 0
                || self.timer_count != 0)
        {
            return Err(DbError::Checkpoint(
                "process startup assignment requires fresh or restored state".into(),
            ));
        }
        for (slot, state) in self.state.iter().enumerate() {
            if state.is_empty() && self.activation_sequences.get(slot).copied().unwrap_or(0) == 0 {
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
    fn bind_process_execution_authority(
        &mut self,
        config: &crate::operator::sql_query::ClusterShuffleConfig,
        deadline: std::sync::Arc<laminar_core::cluster::control::LeaseDeadline>,
    ) -> Result<(), DbError> {
        if !matches!(
            self.execution,
            super::execution::ProcessExecution::AwaitingAssignment { .. }
        ) || !self.vnode_transition.is_idle()
            || self.has_unfinished_step()
        {
            return Err(DbError::Checkpoint(
                "process execution binding requires a private startup graph".into(),
            ));
        }
        let assignment = self.assignment_fence.as_ref().ok_or_else(|| {
            DbError::Checkpoint("process execution requires bound startup state".into())
        })?;
        let super::execution::ProcessExecution::AwaitingAssignment {
            config: selected,
            stage,
            runtime,
        } = &self.execution
        else {
            unreachable!("validated unbound process execution");
        };
        if selected.self_id != config.self_id {
            return Err(DbError::Checkpoint(
                "process startup names another local node".into(),
            ));
        }
        let authority = super::execution::ProcessExecutionAuthority::bind(
            config,
            assignment,
            deadline,
            stage.clone(),
            runtime.clone(),
        )?;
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
            let shuffle = super::execution::shuffle::ProcessShuffle::new(
                stage.clone(),
                runtime.clone(),
                &authority,
                &self.shuffle,
            )?;
            if self
                .live_bytes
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
        if self.wants_input() {
            self.process_delivery(input, frontiers[0])
        } else if input.is_empty() {
            self.process_earlier_work()
        } else {
            Err(DbError::StatefulOperatorPartialApply(
                "process function received input while earlier work was pending".into(),
            ))
        }
    }

    fn output_frontier(&self, input: InputFrontier) -> InputFrontier {
        #[cfg(feature = "cluster")]
        let input = self
            .shuffle
            .active()
            .map_or(input, super::execution::shuffle::ProcessShuffle::frontier);
        // The graph can offer a frontier whose input still waits for a step. A waiting row behind
        // the applied watermark will be dropped, so the output may go as far as that watermark.
        let mut output =
            input.with_watermark_ceiling(Some(self.applied_watermark_ms().unwrap_or(i64::MIN)));
        output.idle &= self.wants_input();
        let due_from_us = self.next_due_timer().map(|timer| timer.at_us);
        for from_us in [due_from_us, self.held_output_from_us()]
            .into_iter()
            .flatten()
        {
            // Below the row's own time, so that a timer downstream cannot fire ahead of it.
            output = output.held_at(Some(from_us.saturating_sub(1).div_euclid(1_000)));
        }
        output
    }

    fn deferred_work_is_runnable(&self) -> bool {
        if !self.step_pending() {
            return !self.backlog.is_empty() || self.has_due_timer();
        }
        if self.rows_behind_timers.is_some() && !self.worker_pending() {
            return true;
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
        !self.has_unfinished_step() && !self.timers_go_first()
    }

    /// Timers that are due are part of the state, so a cut may leave them unfired.
    fn checkpoint_drain_pending(&self) -> bool {
        self.has_unfinished_step()
    }

    fn drain_waits_for_timers(&self) -> bool {
        self.rows_behind_timers.is_some()
    }

    fn set_execution_mode(&mut self, mode: GraphExecutionMode) {
        self.draining = mode.is_checkpoint_pass();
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
        if self.metadata_restored
            || self.next_activation_id != 0
            || self.next_timer_generation != 0
            || self.live_bytes != 0
            || self.watermark_us != i64::MIN
            || self.has_unfinished_step()
        {
            return Err(DbError::Checkpoint(
                "process metadata restore requires a fresh operator before input admission".into(),
            ));
        }
        let frame = self.decode_metadata(&checkpoint.data)?;
        if frame.implementation_digest != self.descriptor.implementation_digest {
            tracing::info!(
                function = %self.descriptor.function_id,
                "process function continues the state of another handler version"
            );
        }
        #[cfg(feature = "cluster")]
        if frame.shuffle.is_some()
            && !matches!(
                self.execution,
                super::execution::ProcessExecution::AwaitingAssignment { .. }
            )
        {
            return Err(DbError::Checkpoint(
                "distributed process restore requires cluster execution selection".into(),
            ));
        }
        self.next_activation_id = frame.next_activation_id;
        self.next_timer_generation = frame.next_timer_generation;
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
            let state = self.state.get(vnode as usize).ok_or_else(|| {
                DbError::Checkpoint("process checkpoint requested invalid vnode".into())
            })?;
            #[cfg(feature = "cluster")]
            let activation_sequence = self.activation_sequences.get(vnode as usize).copied();
            #[cfg(not(feature = "cluster"))]
            let activation_sequence = None;
            let bytes = vnode_frame::encode(
                vnode,
                activation_sequence,
                state,
                usize::try_from(remaining).unwrap_or(usize::MAX),
            )?;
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
        let state_limit = self
            .descriptor
            .limits
            .max_state_bytes
            .min(self.graph_budget);
        #[cfg(feature = "cluster")]
        let state_limit = state_limit.min(
            self.graph_budget
                .saturating_sub(self.cluster_retained_bytes()),
        );
        let remaining_state_bytes = state_limit.checked_sub(self.live_bytes).ok_or_else(|| {
            DbError::Checkpoint("process restored state exceeds its budget".into())
        })?;
        let already_restored = !self.state[vnode as usize].is_empty();
        #[cfg(feature = "cluster")]
        let already_restored = already_restored
            || self
                .activation_sequences
                .get(vnode as usize)
                .is_some_and(|sequence| *sequence != 0);
        if already_restored {
            return Err(DbError::Checkpoint("process vnode restored twice".into()));
        }
        let mut restored = self.decode_vnode(
            vnode,
            bytes,
            self.next_timer_generation,
            remaining_state_bytes,
        )?;
        let key_count = self
            .key_count
            .checked_add(restored.state.len())
            .ok_or_else(|| {
                DbError::Checkpoint("process restored key accounting overflow".into())
            })?;
        let timer_count = self
            .timer_count
            .checked_add(restored.due.len())
            .ok_or_else(|| {
                DbError::Checkpoint("process restored timer accounting overflow".into())
            })?;
        if key_count > self.descriptor.limits.max_keys
            || timer_count > self.descriptor.limits.max_timers
        {
            return Err(DbError::Checkpoint(
                "process restored state or timer budget exceeded".into(),
            ));
        }
        self.due.append(&mut restored.due);
        self.state[vnode as usize] = restored.state;
        #[cfg(feature = "cluster")]
        if let Some(sequence) = restored.activation_sequence {
            self.activation_sequences[vnode as usize] = sequence;
        }
        self.live_bytes += restored.live_bytes;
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

    /// The earliest row of the step's output that is not published yet.
    fn held_output_from_us(&self) -> Option<i64> {
        #[cfg(feature = "process-remote")]
        if let Some(remote) = &self.remote {
            return remote.held_output_from_us();
        }
        None
    }

    fn worker_pending(&self) -> bool {
        #[cfg(feature = "process-remote")]
        if let Some(remote) = &self.remote {
            return remote.is_pending();
        }
        false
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
        self.worker_pending() || self.rows_behind_timers.is_some()
    }

    /// Route one step's input to the vnodes this process owns, then apply it.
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
        let routed = self.route_owned_input(input)?;
        #[cfg(feature = "cluster")]
        let input = routed.as_deref().unwrap_or(input);
        self.apply_process_step(input, frontier)
    }

    pub(super) fn apply_process_step(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        if !self.is_applying() {
            self.hold_rows_behind_timers(input, frontier)?;
        }
        #[cfg(feature = "process-remote")]
        if matches!(&self.handler, ProcessHandler::Remote(_)) {
            return self.process_remote(input, frontier);
        }
        let mut output = StepOutput::new(&self.descriptor);
        self.apply_native_step(input, frontier, &mut output)
            .map_err(|error| {
                halt_unless_recoverable(error, "process function rejected an activation")
            })?;
        output.into_batches()
    }

    fn apply_native_step(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        if self.rows_behind_timers.is_some() {
            self.fire_due_timers(output)?;
            let Some(released) = self.release_rows_behind_timers() else {
                return Ok(());
            };
            self.process_rows(&released.rows, output)?;
            self.advance_watermark(released.frontier);
        } else {
            self.process_rows(input, output)?;
            self.advance_watermark(frontier);
        }
        self.fire_due_timers(output)
    }

    fn advance_watermark(&mut self, frontier: InputFrontier) {
        if let Some(watermark_ms) = frontier.watermark {
            self.watermark_us = self.watermark_us.max(watermark_ms.saturating_mul(1_000));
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
            next_activation_id: u64::MAX,
            next_timer_generation: u64::MAX,
            watermark_us: i64::MIN,
            #[cfg(feature = "cluster")]
            activation_id_abi: Some(super::super::sequencing::CLUSTER_ACTIVATION_ID_ABI),
            #[cfg(feature = "cluster")]
            shuffle: None,
        };
        assert!(
            serde_json::to_vec(&frame).unwrap().len()
                <= super::super::restoration::MAX_LOCAL_METADATA_FRAME_BYTES
        );
    }
}
