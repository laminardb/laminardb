//! Change time while the collection is quiet.
//!
//! A change stream's post-batch resume token moves on with the server's cluster time when no
//! change arrives, and no later change has an earlier cluster time. Each change is stamped with
//! its wall time lifted to its cluster time's second, so no later change is stamped below the
//! token's second: that second is the earliest change time to come.

use std::sync::Arc;

use mongodb::bson::Timestamp;

use crate::connector::EventTimeFloor;
use crate::error::ConnectorError;

use super::buffering::{BufferedMongoEvent, BufferedMongoPayload};
use super::checkpoint::{resume_token_cluster_time, MongoCheckpointPosition, StreamPosition};
use super::MongoDbSourceConfig;

/// Stamps each change, reports the change-time floor of a quiet collection, and stops at a
/// change below it.
pub(super) struct IdleChangeTime {
    namespace: String,
    column: Arc<str>,
    /// The last floor reported, or the restored position's until one is.
    floor_ms: Option<i64>,
    warned_unknown_token: bool,
}

impl IdleChangeTime {
    /// `None` unless the configuration sets the change-time column and
    /// `change.time.idle.advance`.
    pub(super) fn new(
        config: &MongoDbSourceConfig,
        restored: &MongoCheckpointPosition,
    ) -> Option<Self> {
        if !config.change_time_idle_advance {
            return None;
        }
        let column = config.change_time_column.as_deref()?;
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
            floor_ms: restored_at.map(second_ms),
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
                Some(at) => next = next.max(Some(second_ms(at))),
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

    /// A change's time: its wall time, lifted to its cluster time's second when the member's
    /// clock is behind. A change below the floor already reported came after the resume token
    /// that raised it with an earlier cluster time, and stops the source. A change without a wall
    /// time is left to the projection, which refuses it.
    pub(super) fn stamp(
        &self,
        cluster_time: Option<Timestamp>,
        wall_ms: Option<i64>,
    ) -> Result<Option<i64>, ConnectorError> {
        let Some(wall_ms) = wall_ms else {
            return Ok(None);
        };
        let Some(at) = cluster_time else {
            return Err(ConnectorError::SchemaMismatch(format!(
                "MongoDB CDC source {} read a change without clusterTime, which \
                 change.time.idle.advance needs",
                self.namespace
            )));
        };
        let changed_at = wall_ms.max(second_ms(at));
        match self.floor_ms {
            Some(floor) if changed_at < floor => Err(ConnectorError::ConfigurationError(format!(
                "MongoDB CDC source {} stopped at a change with cluster time {}.{}, below the \
                 change time {floor} its resume token had reached: the change stream \
                 delivered a change out of cluster-time order",
                self.namespace, at.time, at.increment
            ))),
            _ => Ok(Some(changed_at)),
        }
    }

    fn warn_unknown_token(&mut self) {
        if !std::mem::replace(&mut self.warned_unknown_token, true) {
            tracing::warn!(
                namespace = %self.namespace,
                "MongoDB CDC resume token has a layout this version cannot read; \
                 change.time.idle.advance advances the change time only as changes arrive"
            );
        }
    }
}

/// A cluster time's second in milliseconds after the Unix epoch.
pub(super) fn second_ms(at: Timestamp) -> i64 {
    i64::from(at.time) * 1_000
}
