//! Event time while the collection is quiet.
//!
//! A change stream's post-batch resume token moves on with the server's cluster time when no
//! change arrives, and no later change has an earlier cluster time. The token's second, less the
//! lag the source allows its event-time column behind the cluster time, is the floor of the
//! event times to come.
//!
//! The exactly-once certification relies on every checkpoint's position being at or after the
//! tokens whose floors were reported before it. A restart then takes a floor at least as high from
//! that position, so what an earlier floor closed stays closed, although a replay may report its
//! floors with other batches.

use std::sync::Arc;

use mongodb::bson::Timestamp;

use crate::connector::EventTimeFloor;
use crate::error::ConnectorError;

use super::buffering::{BufferedMongoEvent, BufferedMongoPayload};
use super::checkpoint::{resume_token_cluster_time, MongoCheckpointPosition, StreamPosition};
use super::MongoDbSourceConfig;

/// How the floor's column relates to the cluster time.
#[derive(Debug, Clone, Copy)]
enum FloorGuarantee {
    /// `change.time.idle.advance`: each change is stamped with its wall time lifted to its
    /// cluster time's second, so no change falls below the token's second.
    StampedChangeTime,
    /// `event.time.idle.column`: a document's own time, declared to trail its cluster time by at
    /// most `max_lag_ms`.
    DeclaredLag { max_lag_ms: u32 },
}

impl FloorGuarantee {
    fn floor_ms(self, at: Timestamp) -> i64 {
        let lag_ms = match self {
            Self::StampedChangeTime => 0,
            Self::DeclaredLag { max_lag_ms } => i64::from(max_lag_ms),
        };
        second_ms(at) - lag_ms
    }

    fn option(self) -> &'static str {
        match self {
            Self::StampedChangeTime => "change.time.idle.advance",
            Self::DeclaredLag { .. } => "event.time.idle.column",
        }
    }
}

/// Reports the event-time floor of a quiet collection from the change stream's cluster time, and
/// stamps each change when the floor bounds the change time.
pub(super) struct ClusterTimeFloor {
    namespace: String,
    column: Arc<str>,
    guarantee: FloorGuarantee,
    /// The last floor reported, or the restored position's until one is.
    floor_ms: Option<i64>,
    warned_unknown_token: bool,
}

impl ClusterTimeFloor {
    /// `None` unless the configuration sets `change.time.idle.advance` with the change-time
    /// column, or `event.time.idle.column`.
    pub(super) fn new(
        config: &MongoDbSourceConfig,
        restored: &MongoCheckpointPosition,
    ) -> Option<Self> {
        let (column, guarantee) = match &config.event_time_idle {
            Some(idle) => (
                idle.column.as_str(),
                FloorGuarantee::DeclaredLag {
                    max_lag_ms: idle.max_lag_ms,
                },
            ),
            None if config.change_time_idle_advance => (
                config.change_time_column.as_deref()?,
                FloorGuarantee::StampedChangeTime,
            ),
            None => return None,
        };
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
            guarantee,
            floor_ms: restored_at.map(|at| guarantee.floor_ms(at)),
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
                Some(at) => next = next.max(Some(self.guarantee.floor_ms(at))),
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

    /// A change's time from its wall time, stamped when the floor bounds the change time.
    pub(super) fn change_time(
        &self,
        cluster_time: Option<Timestamp>,
        wall_ms: Option<i64>,
    ) -> Result<Option<i64>, ConnectorError> {
        match self.guarantee {
            FloorGuarantee::StampedChangeTime => self.stamp(cluster_time, wall_ms),
            FloorGuarantee::DeclaredLag { .. } => Ok(wall_ms),
        }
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
                option = self.guarantee.option(),
                "MongoDB CDC resume token has a layout this version cannot read; its event-time \
                 column advances only as changes arrive"
            );
        }
    }
}

/// A cluster time's second in milliseconds after the Unix epoch.
pub(super) fn second_ms(at: Timestamp) -> i64 {
    i64::from(at.time) * 1_000
}
