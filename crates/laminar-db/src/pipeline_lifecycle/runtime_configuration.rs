//! Runtime batching and checkpoint cadence settings.

use std::time::Duration;

use super::{DbError, LaminarDB};
use crate::pipeline::config::RecentReadCheckpoints;
use crate::pipeline::{CheckpointSchedule, PipelineConfig};

impl LaminarDB {
    pub(super) fn prepare_pipeline_configuration(
        &self,
        has_external: bool,
        checkpoint_schedule: CheckpointSchedule,
        checkpoint_timeout: Duration,
    ) -> Result<PipelineConfig, DbError> {
        let drain_budget_ns = self.config.pipeline_drain_budget_ns.unwrap_or(1_000_000);
        let query_budget_ns = self.config.pipeline_query_budget_ns.unwrap_or(8_000_000);
        Ok(PipelineConfig {
            max_poll_records: self.config.default_buffer_size.min(1024),
            channel_capacity: self.config.pipeline_channel_capacity.unwrap_or(64),
            source_queue_max_bytes: self.config.source_queue_max_bytes,
            fallback_poll_interval: if has_external {
                Duration::from_millis(10)
            } else {
                Duration::from_millis(1)
            },
            checkpoint_schedule,
            recent_read_checkpoints: self.recent_read_checkpoints(checkpoint_schedule)?,
            batch_window: self
                .config
                .pipeline_batch_window
                .unwrap_or(if has_external {
                    Duration::from_millis(5)
                } else {
                    Duration::ZERO
                }),
            checkpoint_timeout,
            delivery_guarantee: self.config.delivery_guarantee,
            cycle_budget_ns: 10_000_000_u64.max(drain_budget_ns + query_budget_ns),
            drain_budget_ns,
            query_budget_ns,
            max_input_buf_batches: self.config.pipeline_max_input_buf_batches.unwrap_or(256),
            max_input_buf_bytes: self.config.pipeline_max_input_buf_bytes,
            backpressure_policy: self.config.pipeline_backpressure_policy,
            shared_source_isolation: self.config.shared_source_isolation,
            max_replay_buffer_bytes: 256 * 1024 * 1024,
        })
    }

    fn recent_read_checkpoints(
        &self,
        schedule: CheckpointSchedule,
    ) -> Result<Option<RecentReadCheckpoints>, DbError> {
        let Some(interval_ms) = self
            .config
            .checkpoint
            .as_ref()
            .and_then(|checkpoint| checkpoint.recent_read_interval_ms)
        else {
            return Ok(None);
        };
        let interval = Duration::from_millis(interval_ms);
        if interval.is_zero()
            || schedule
                .periodic_interval()
                .is_none_or(|periodic| interval >= periodic)
        {
            return Err(DbError::Config(
                "the recent-read checkpoint interval must be greater than zero and shorter than \
                 the periodic checkpoint interval"
                    .into(),
            ));
        }
        Ok(Some(RecentReadCheckpoints {
            interval,
            demand: self.mv_store.read().checkpoint_demand(),
        }))
    }
}
