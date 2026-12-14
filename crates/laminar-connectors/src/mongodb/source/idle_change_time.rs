//! Change time while the collection is quiet.
//!
//! A change stream's post-batch resume token moves on with the server's cluster time when no
//! change arrives, and no later change has an earlier cluster time. That time less a configured
//! lag is the earliest change time to come, as long as the server's cluster time leads its wall
//! clock, which stamps each change, by no more than the lag.

use std::sync::Arc;

use mongodb::bson::Timestamp;

use crate::connector::EventTimeFloor;
use crate::error::ConnectorError;

use super::buffering::{BufferedMongoEvent, BufferedMongoPayload};
use super::checkpoint::{resume_token_cluster_time, MongoCheckpointPosition, StreamPosition};
use super::MongoDbSourceConfig;

/// Reports the change-time floor of a quiet collection and stops at a change below it.
pub(super) struct IdleChangeTime {
    namespace: String,
    column: Arc<str>,
    lag_ms: i64,
    /// The last floor reported, or the restored position's until one is.
    floor_ms: Option<i64>,
    warned_unknown_token: bool,
}

impl IdleChangeTime {
    /// `None` unless the configuration sets both the change-time column and the idle lag.
    pub(super) fn new(
        config: &MongoDbSourceConfig,
        restored: &MongoCheckpointPosition,
    ) -> Option<Self> {
        let column = config.change_time_column.as_deref()?;
        let lag_ms = i64::from(config.change_time_idle_lag_ms?);
        // Every change after a restored position has a cluster time at or after it.
        let restored_at = match restored {
            MongoCheckpointPosition::Stream(
                StreamPosition::ResumeAfter(token) | StreamPosition::StartAfter(token),
            ) => resume_token_cluster_time(token),
            MongoCheckpointPosition::Stream(StreamPosition::StartAt(at)) => Some(*at),
            MongoCheckpointPosition::Snapshot(_) => None,
        };
        Some(Self {
            namespace: super::reader::namespace(config),
            column: Arc::from(column),
            lag_ms,
            floor_ms: restored_at.map(|at| floor_ms(at, lag_ms)),
            warned_unknown_token: false,
        })
    }

    /// The floor the batch's post-batch tokens give, when it rises above the last one.
    pub(super) fn next_floor(&mut self, items: &[BufferedMongoEvent]) -> Option<i64> {
        let mut next = None;
        for item in items {
            let BufferedMongoPayload::HighWatermark { token, .. } = &item.payload else {
                continue;
            };
            match resume_token_cluster_time(token) {
                Some(at) => next = next.max(Some(floor_ms(at, self.lag_ms))),
                None => self.warn_unknown_token(),
            }
        }
        next.filter(|next| self.floor_ms.is_none_or(|floor| *next > floor))
    }

    /// Records `floor_ms` as reported with the batch that carries the returned floor.
    pub(super) fn report(&mut self, floor_ms: i64) -> EventTimeFloor {
        self.floor_ms = Some(floor_ms);
        EventTimeFloor::new(Arc::clone(&self.column), floor_ms)
    }

    /// Stops at a change stamped below the floor already reported.
    pub(super) fn check(&self, changed_at_ms: Option<i64>) -> Result<(), ConnectorError> {
        match (changed_at_ms, self.floor_ms) {
            (Some(changed_at), Some(floor)) if changed_at < floor => {
                Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB CDC source {} stopped at a change stamped {changed_at} ms after the \
                     Unix epoch, {} ms below the change time {floor} its quiet collection had \
                     reached; the server's cluster time led its wall clock by more than \
                     change.time.idle.lag.ms={}. Raise change.time.idle.lag.ms",
                    self.namespace,
                    floor - changed_at,
                    self.lag_ms
                )))
            }
            _ => Ok(()),
        }
    }

    fn warn_unknown_token(&mut self) {
        if !std::mem::replace(&mut self.warned_unknown_token, true) {
            tracing::warn!(
                namespace = %self.namespace,
                "MongoDB CDC resume token has a layout this version cannot read; \
                 change.time.idle.lag.ms advances the change time only as changes arrive"
            );
        }
    }
}

fn floor_ms(at: Timestamp, lag_ms: i64) -> i64 {
    i64::from(at.time) * 1_000 - lag_ms
}
