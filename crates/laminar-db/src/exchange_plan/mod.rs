//! Plan-time exchange plan: the distribution and changelog kind every stream provides, and how
//! each consumer input port receives rows.
//!
//! The same plan is derived in every mode. It records what the operators do: a keyed port
//! repartitions unless its input is already hashed on its key, and a global aggregate gathers to
//! one vnode (partial rows in cluster mode).

mod derivation;
mod event_time;
mod properties;
#[cfg(all(debug_assertions, feature = "cluster"))]
mod shadow;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use rustc_hash::{FxHashMap, FxHashSet};

pub(crate) use derivation::{
    carried_window_boundary, closes_windows, derive, window_boundary, window_retention_column,
};
pub(crate) use event_time::{EventTime, EventTimeOrigin, JoinSide, WindowBoundary};
pub(crate) use properties::{
    ChangelogKind, Distribution, InputPort, KeyColumn, PartitionKey, PortExchange,
    StreamProperties, GLOBAL_VNODE,
};

use crate::catalog::SourceEntry;
use crate::db::LaminarDB;
use crate::error::DbError;

/// One stream's input ports and the properties of its output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StreamPlan {
    pub(crate) inputs: BTreeMap<InputPort, PortExchange>,
    pub(crate) output: StreamProperties,
}

/// The inputs of planned streams that no SQL defines: sources and outputs of process functions.
#[derive(Clone, Debug, Default)]
pub(crate) struct DeclaredInputs {
    pub(crate) event_times: FxHashMap<String, EventTime>,
    /// What the function reads, by each of its outputs.
    function_inputs: FxHashMap<String, String>,
}

/// Plans for every stream of one catalog, by stream name.
#[derive(Debug, Default)]
pub(crate) struct ExchangePlan {
    streams: BTreeMap<String, StreamPlan>,
    declared: DeclaredInputs,
}

impl ExchangePlan {
    #[cfg(test)]
    pub(crate) fn from_streams(streams: impl IntoIterator<Item = (String, StreamPlan)>) -> Self {
        Self {
            streams: streams.into_iter().collect(),
            declared: DeclaredInputs::default(),
        }
    }

    pub(crate) fn stream(&self, name: &str) -> Option<&StreamPlan> {
        self.streams.get(name)
    }

    /// Streams whose aggregate input is colocated with its upstream.
    #[cfg(feature = "cluster")]
    pub(crate) fn colocated_aggregates(&self) -> FxHashSet<String> {
        self.streams
            .iter()
            .filter(|(_, plan)| {
                plan.inputs
                    .values()
                    .any(|exchange| matches!(exchange, PortExchange::Colocated(_)))
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Streams that keep their inputs' rows and event time unchanged (a stateless projection or a
    /// `UNION ALL` that forwards the event-time column), so a managed consumer may take the
    /// lowest of those inputs' frontiers.
    #[cfg(feature = "cluster")]
    pub(crate) fn event_time_forwards(&self) -> FxHashSet<String> {
        self.streams
            .iter()
            .filter(|(_, plan)| {
                plan.output.event_time.is_some()
                    && plan
                        .inputs
                        .values()
                        .all(|exchange| matches!(exchange, PortExchange::Forward))
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Longest chain of remote exchanges from a source to `stream`: one for each stream on the
    /// chain that reads an input through any port other than `Forward`, and one for each process
    /// function that reads a stream.
    pub(crate) fn remote_depth(&self, stream: &str) -> usize {
        self.depth_of_stream(stream, &mut FxHashMap::default())
    }

    /// The same down to the output of a process function that reads `input`.
    #[cfg(feature = "cluster")]
    pub(crate) fn remote_depth_of_function(&self, input: &str) -> usize {
        self.depth_of_function(input, &mut FxHashMap::default())
    }

    fn depth_of_stream<'a>(
        &'a self,
        stream: &'a str,
        memo: &mut FxHashMap<&'a str, usize>,
    ) -> usize {
        if let Some(&known) = memo.get(stream) {
            return known;
        }
        let Some(plan) = self.streams.get(stream) else {
            let function = self.declared.function_inputs.get(stream);
            return function.map_or(0, |input| self.depth_of_function(input, memo));
        };
        let upstream = plan
            .inputs
            .keys()
            .map(|port| self.depth_of_stream(port.upstream(), memo))
            .max()
            .unwrap_or(0);
        let exchanges = plan
            .inputs
            .values()
            .any(|exchange| !matches!(exchange, PortExchange::Forward));
        let known = upstream + usize::from(exchanges);
        memo.insert(stream, known);
        known
    }

    /// A function that reads a source sends rows over the network too, but does not count: clusters
    /// run pipelines at the limit behind it.
    fn depth_of_function<'a>(
        &'a self,
        input: &'a str,
        memo: &mut FxHashMap<&'a str, usize>,
    ) -> usize {
        self.depth_of_stream(input, memo) + usize::from(!self.is_source(input))
    }

    fn is_source(&self, name: &str) -> bool {
        !self.streams.contains_key(name) && !self.declared.function_inputs.contains_key(name)
    }

    /// What an input port reads from `upstream`: a planned stream's output, otherwise a source or
    /// an output of a process function, which is a weighted changelog when `changelog` names it and
    /// carries its declared event time.
    pub(crate) fn upstream_properties(
        &self,
        upstream: &str,
        changelog: &FxHashSet<String>,
    ) -> StreamProperties {
        self.streams.get(upstream).map_or_else(
            || StreamProperties {
                distribution: Distribution::Arbitrary,
                changelog: if changelog.contains(upstream) {
                    ChangelogKind::Weighted
                } else {
                    ChangelogKind::AppendOnly
                },
                event_time: self.declared.event_times.get(upstream).cloned(),
            },
            |stream| stream.output.clone(),
        )
    }
}

impl LaminarDB {
    pub(crate) fn declared_inputs(&self) -> DeclaredInputs {
        let sources = self.catalog.list_sources().into_iter();
        let mut declared = DeclaredInputs {
            event_times: sources
                .filter_map(|name| {
                    let event_time = source_event_time(&*self.catalog.get_source(&name)?)?;
                    Some((name, event_time))
                })
                .collect(),
            function_inputs: FxHashMap::default(),
        };
        let manager = self.connector_manager.lock();
        for name in manager.process_stream_names() {
            if let Some(event_time) = manager.process_event_time(name) {
                declared.event_times.insert(name.clone(), event_time);
            }
            if let Some(input) = manager.process_function_input(name) {
                declared
                    .function_inputs
                    .insert(name.clone(), input.to_owned());
            }
        }
        declared
    }
}

/// A source's watermark column, unless it orders by processing time.
pub(crate) fn source_event_time(source: &SourceEntry) -> Option<EventTime> {
    if source
        .is_processing_time
        .load(std::sync::atomic::Ordering::Acquire)
    {
        return None;
    }
    Some(EventTime {
        column: source.watermark_column.clone()?,
        max_out_of_orderness: source.max_out_of_orderness,
        origin: EventTimeOrigin::Source,
    })
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ExchangePlanError {
    #[error("streams [{}] read their own output through a cycle", .0.join(", "))]
    Cycle(Vec<String>),
    #[error("stream '{stream}' has no exchange plan: {reason}")]
    Unplannable { stream: String, reason: String },
}

impl From<ExchangePlanError> for DbError {
    fn from(error: ExchangePlanError) -> Self {
        match error {
            ExchangePlanError::Cycle(_) => Self::InvalidOperation(error.to_string()),
            ExchangePlanError::Unplannable { .. } => Self::Pipeline(error.to_string()),
        }
    }
}
