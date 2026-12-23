use std::sync::Arc;

use arrow::array::RecordBatch;
use rustc_hash::FxHashMap;

use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::connector::DeliveryGuarantee;

use super::{
    set_checkpoint_fault, validate_durable_source_checkpoint_roster, ConnectorPipelineCallback,
    HandoffCapture,
};
use crate::pipeline::{BarrierOutcome, CycleError, PipelineCallback, SkipReason};

/// When a drain gives way to due timers. The rest of the attempt's time lets the last pass write
/// its output to the sinks, which could otherwise run into the deadline and stop the pipeline.
pub(super) fn catch_up_deadline(deadline: tokio::time::Instant) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now + deadline.saturating_duration_since(now) / 2
}

impl ConnectorPipelineCallback {
    pub(super) fn capture_terminal_cut(&self, flags: u64) -> Option<HandoffCapture> {
        #[cfg(feature = "cluster")]
        let handoff_replay_pending = flags
            & (laminar_core::checkpoint::flags::HANDOFF
                | laminar_core::checkpoint::flags::TOPOLOGY_CUT)
            != 0
            && !self.graph.handoff_is_quiescent();
        #[cfg(not(feature = "cluster"))]
        let handoff_replay_pending = false;
        if flags & laminar_core::checkpoint::flags::TOPOLOGY_CUT != 0 && handoff_replay_pending {
            set_checkpoint_fault(
                &self.checkpoint_fault,
                "topology cut cannot retain replay; coordinated recovery is required",
            );
            return None;
        }
        Some(HandoffCapture::new(flags, handoff_replay_pending))
    }

    /// Check that the sources reported a complete cut and that the graph drain reached it.
    pub(super) fn admit_checkpoint_cut(
        &self,
        source_checkpoints: &FxHashMap<String, SourceCheckpoint>,
    ) -> Result<(), BarrierOutcome> {
        if self.operators_hold_checkpoint_admission() {
            return Err(BarrierOutcome::Skipped(SkipReason::TimerCatchUp));
        }
        if self.delivery_guarantee != DeliveryGuarantee::BestEffort {
            if let Err(error) = validate_durable_source_checkpoint_roster(
                &self.checkpoint_source_names,
                source_checkpoints,
            ) {
                set_checkpoint_fault(&self.checkpoint_fault, error.clone());
                tracing::warn!(%error, "checkpoint source cut is incomplete");
                return Err(BarrierOutcome::Failed);
            }
        }
        Ok(())
    }

    pub(super) fn checkpoint_drain_exhausted(&self) -> CycleError {
        let reason = format!(
            "checkpoint graph drain exhausted its end-to-end deadline with {} buffered bytes",
            self.graph.checkpoint_pending_input_bytes()
        );
        set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
        CycleError::Recovery(reason)
    }

    pub(super) fn checkpoint_drain_timeout(&mut self) -> CycleError {
        #[cfg(feature = "cluster")]
        self.abort_prepared_subscription_output_cycle();
        let reason = "checkpoint graph drain exceeded its absolute attempt deadline".to_string();
        set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
        CycleError::Recovery(reason)
    }

    pub(super) async fn publish_checkpoint_drain_results(
        &mut self,
        results: &FxHashMap<Arc<str>, Vec<RecordBatch>>,
        deadline: tokio::time::Instant,
    ) -> Result<(), CycleError> {
        #[cfg(feature = "cluster")]
        {
            let subscription_outputs = self.graph.take_prepared_subscription_outputs();
            if let Err(error) = self.stage_subscription_outputs(subscription_outputs) {
                self.abort_prepared_subscription_output_cycle();
                return Err(error);
            }
        }
        // A drain publishes graph-retained rows only. A leftover direct-sink stage belongs to a
        // cycle whose publication failed and whose source offsets were discarded.
        self.direct_sinks.discard_staged();
        let (any_failed, _) = self.graph.take_cycle_failures();
        if any_failed {
            #[cfg(feature = "cluster")]
            self.abort_prepared_subscription_output_cycle();
            let reason =
                "checkpoint graph drain encountered a partial operator-domain failure".to_string();
            set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
            return Err(CycleError::Recovery(reason));
        }
        // Checkpoint quiescence permits barrier-aligned shuffle replay; consume only the normal
        // cycle report here because the retained channel state is captured by the operator.
        let _ = self.graph.take_cycle_deferrals();

        #[cfg(feature = "cluster")]
        self.require_checkpoint_output_authority("materialized-view")?;
        if let Err(error) = <Self as PipelineCallback>::update_mv_stores(self, results) {
            #[cfg(feature = "cluster")]
            self.abort_prepared_subscription_output_cycle();
            if let CycleError::Halt(reason) = error {
                return Err(CycleError::Halt(format!(
                    "checkpoint graph drain halted: {reason}"
                )));
            }
            let reason = format!(
                "checkpoint graph drain could not publish materialized-view output: {error}"
            );
            set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
            return Err(CycleError::Recovery(reason));
        }

        #[cfg(feature = "cluster")]
        self.require_checkpoint_output_authority("stream")?;
        if let Err(error) = <Self as PipelineCallback>::push_to_streams(self, results) {
            #[cfg(feature = "cluster")]
            self.abort_prepared_subscription_output_cycle();
            let reason = format!("checkpoint graph drain could not publish stream output: {error}");
            set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
            return Err(CycleError::Recovery(reason));
        }

        #[cfg(feature = "cluster")]
        self.require_checkpoint_output_authority("sink")?;
        if let Err(error) =
            <Self as PipelineCallback>::write_to_sinks(self, results, Some(deadline)).await
        {
            #[cfg(feature = "cluster")]
            self.abort_prepared_subscription_output_cycle();
            if let CycleError::Recovery(reason) = &error {
                set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
            }
            return Err(error);
        }

        #[cfg(feature = "cluster")]
        {
            self.require_checkpoint_output_authority("continuation")?;
            self.commit_prepared_subscription_output_cycle();
        }
        Ok(())
    }

    #[cfg(feature = "cluster")]
    fn require_checkpoint_output_authority(&mut self, output: &str) -> Result<(), CycleError> {
        if let Err(error) =
            self.require_process_authority(&format!("checkpoint {output} publication"))
        {
            self.abort_prepared_subscription_output_cycle();
            return Err(error);
        }
        Ok(())
    }

    #[cfg(feature = "cluster")]
    pub(super) fn stage_subscription_outputs(
        &mut self,
        outputs: Vec<crate::subscription::PreparedSubscriptionOutput>,
    ) -> Result<(), CycleError> {
        if outputs.is_empty() {
            return Ok(());
        }
        let authority = self.subscription_writer_authority(&outputs)?;
        let result = self
            .cluster_subscription_output
            .stage_cycle(outputs, authority)
            .map_err(|error| {
                self.record_subscription_output_error(&error);
                let reason = format!("stage cluster subscription output: {error}");
                set_checkpoint_fault(&self.checkpoint_fault, reason.clone());
                CycleError::Recovery(reason)
            });
        self.record_subscription_pending_bytes();
        result
    }

    #[cfg(feature = "cluster")]
    pub(super) fn subscription_writer_authority(
        &mut self,
        outputs: &[crate::subscription::PreparedSubscriptionOutput],
    ) -> Result<crate::subscription::cluster::OutputWriterAuthority, CycleError> {
        let controller = self.cluster_controller.as_ref().ok_or_else(|| {
            CycleError::Recovery("cluster subscription output has no controller".into())
        })?;
        let registry = self.vnode_registry.as_ref().ok_or_else(|| {
            CycleError::Recovery("cluster subscription output has no vnode registry".into())
        })?;
        let expected_process = self
            .cluster_subscription_output
            .bound_process()
            .ok_or_else(|| {
                self.stale_subscription_writer(
                    "cluster subscription output has no bound process generation",
                )
            })?;
        let process = controller
            .try_live_local_process_authority_identity()
            .map_err(|error| self.stale_subscription_writer(error.clone()))?;
        if process != expected_process {
            return Err(self.stale_subscription_writer(format!(
                "process authority changed from {expected_process:?} to {process:?}"
            )));
        }
        let assignment_version = registry.assignment_version();
        let assignment = controller
            .checkpoint_assignment_fence(assignment_version)
            .ok_or_else(|| {
                self.stale_subscription_writer(format!(
                    "assignment {assignment_version} is not certified"
                ))
            })?;
        if assignment.participant_incarnation(process.participant.node_id)
            != Some(process.participant.boot_incarnation)
        {
            return Err(
                self.stale_subscription_writer("process incarnation is not assignment-certified")
            );
        }
        for frame in outputs.iter().flat_map(|output| &output.frames) {
            if registry.owner(u32::from(frame.id.partition.get())).0 != process.participant.node_id
            {
                return Err(self.stale_subscription_writer(format!(
                    "process does not own output partition {}",
                    frame.id.partition.get()
                )));
            }
        }
        Ok(crate::subscription::cluster::OutputWriterAuthority {
            participant: process.participant,
            process_term: process.process_term,
            assignment_version,
            assignment_digest: assignment.digest(),
        })
    }

    #[cfg(feature = "cluster")]
    pub(super) fn commit_prepared_subscription_output_cycle(&mut self) {
        self.cluster_subscription_output.commit_cycle();
        self.graph.commit_prepared_subscription_outputs();
    }

    #[cfg(feature = "cluster")]
    pub(super) fn abort_prepared_subscription_output_cycle(&mut self) {
        self.cluster_subscription_output.abort_cycle();
        self.graph.abort_prepared_subscription_outputs();
        self.record_subscription_pending_bytes();
    }

    #[cfg(feature = "cluster")]
    fn stale_subscription_writer(&self, reason: impl std::fmt::Display) -> CycleError {
        self.prom
            .cluster_subscription
            .stale_writer_rejections_total
            .inc();
        tracing::warn!(reason = %reason, "rejected stale cluster subscription writer");
        CycleError::Recovery(format!("stale subscription writer: {reason}"))
    }

    #[cfg(feature = "cluster")]
    fn record_subscription_output_error(&self, error: &crate::error::DbError) {
        match error {
            crate::error::DbError::Subscription(
                crate::subscription::ClusterSubscriptionError::PartitionSequenceGap { .. },
            ) => self.prom.cluster_subscription.sequence_gaps_total.inc(),
            crate::error::DbError::Subscription(
                crate::subscription::ClusterSubscriptionError::StaleOutputWriter,
            ) => self
                .prom
                .cluster_subscription
                .stale_writer_rejections_total
                .inc(),
            _ => {}
        }
    }

    #[cfg(feature = "cluster")]
    pub(super) fn record_subscription_pending_bytes(&self) {
        self.prom.cluster_subscription.pending_bytes.set(
            i64::try_from(self.cluster_subscription_output.retained_bytes()).unwrap_or(i64::MAX),
        );
    }
}
