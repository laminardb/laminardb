//! Prospective per-port admission and ownership of deferred graph input.

use laminar_core::streaming::retained_arrow_bytes;

use crate::pipeline::callback::PortHeadroom;

#[cfg(feature = "cluster")]
use super::merge_input_frontier_iter;
use super::source_nodes::SourceBatchView;
use super::{
    Arc, BackpressurePolicy, DbError, FxHashMap, GateDecision, InputFrontier, OperatorGraph,
    OperatorImplementation, Ordering, RecordBatch,
};
#[cfg(feature = "cluster")]
use crate::operator::capability::ManagedStateContract;

/// A node and the stateless forwards and sources below it whose node-local frontiers it carries.
#[cfg(feature = "cluster")]
pub(super) type SourceFrontierChain = smallvec::SmallVec<[usize; 4]>;

pub(super) fn retained_input_bytes(batches: &[RecordBatch]) -> usize {
    batches.iter().fold(0usize, |total, batch| {
        total.saturating_add(retained_arrow_bytes(batch))
    })
}

impl OperatorGraph {
    fn prepare_output_admission(
        &self,
        node: usize,
        mut batches: Vec<RecordBatch>,
    ) -> Result<(Vec<RecordBatch>, usize), DbError> {
        let cap = self.max_input_buf_batches;
        let routes = &self.nodes[node].output_routes;
        // PERF: Inspect downstream plans only for interval-join batch-count pressure.
        // Ordinary output keeps its existing roster, without concatenation or new allocations.
        if cap > 0
            && batches.len() > 1
            && self.backpressure_policy != BackpressurePolicy::ShedOldest
            && self.nodes[node].capability.implementation == OperatorImplementation::IntervalJoin
            && routes.iter().any(|&(target, port)| {
                self.input_bufs[target][usize::from(port)]
                    .len()
                    .saturating_add(batches.len())
                    > cap
            })
            && routes.iter().all(|&(target, port)| {
                port == 0
                    && self.nodes[target]
                        .operator
                        .certifies_input_batch_coalescing()
            })
        {
            use crate::operator::sql_query::{
                coalesce_aggregate_batches, AggregateBatchCoalescing,
            };
            batches = coalesce_aggregate_batches(
                &self.nodes[node].name,
                batches,
                AggregateBatchCoalescing::Input,
            )
            .map_err(|error| {
                self.execution_poisoned.store(true, Ordering::Release);
                self.poison_after_terminal_error();
                DbError::PipelineTerminal(format!(
                    "interval join '{}' output admission failed: {error}",
                    self.nodes[node].name
                ))
            })?;
        }
        let bytes = retained_input_bytes(&batches);
        self.preflight_output(node, batches.len(), bytes)?;
        Ok((batches, bytes))
    }

    pub(super) fn route_output(
        &mut self,
        node_id: usize,
        batches: Vec<RecordBatch>,
        results: &mut FxHashMap<Arc<str>, Vec<RecordBatch>>,
    ) -> Result<(), DbError> {
        if batches.is_empty() {
            return Ok(());
        }
        let node_name = Arc::clone(&self.nodes[node_id].name);
        if let Some(expected) = self.intermediate_schemas.get(node_name.as_ref()).cloned() {
            for (batch_index, batch) in batches.iter().enumerate() {
                let actual = batch.schema();
                let exact_fields =
                    expected.fields().len() == actual.fields().len()
                        && expected.fields().iter().zip(actual.fields()).all(
                            |(expected, actual)| {
                                expected.name() == actual.name()
                                    && expected.data_type() == actual.data_type()
                                    && expected.is_nullable() == actual.is_nullable()
                            },
                        );
                if !exact_fields {
                    self.poison_after_terminal_error();
                    return Err(DbError::PipelineTerminal(format!(
                        "stream '{}' emitted batch {batch_index} with fields {:?}; startup resolved fields {:?}",
                        node_name,
                        actual.fields(),
                        expected.fields()
                    )));
                }
            }
        }
        let (batches, bytes) = self.prepare_output_admission(node_id, batches)?;
        let is_output = self.output_node_ids.contains(&node_id);

        if is_output {
            results.insert(node_name, batches.clone());
        }

        let route_count = self.nodes[node_id].output_routes.len();
        if route_count == 1 {
            let (target, port) = self.nodes[node_id].output_routes[0];
            self.push_to_port(target, port, batches, bytes);
        } else if route_count > 1 {
            // Clone batches N-1 times; the last route takes ownership.
            for i in 0..route_count - 1 {
                let (target, port) = self.nodes[node_id].output_routes[i];
                self.push_to_port(target, port, batches.clone(), bytes);
            }
            let (target, port) = self.nodes[node_id].output_routes[route_count - 1];
            self.push_to_port(target, port, batches, bytes);
        }
        Ok(())
    }

    /// Hand the rows of each side output to the node that publishes it.
    pub(super) fn route_side_output(&mut self, node_id: usize) -> Result<(), DbError> {
        let outputs = self.nodes[node_id].operator.take_side_output();
        for (output, batches) in outputs.into_iter().enumerate() {
            if batches.is_empty() {
                continue;
            }
            let target = self.nodes[node_id].side_outputs[output];
            let bytes = retained_input_bytes(&batches);
            self.preflight_target(target, 0, batches.len(), bytes)?;
            self.push_to_port(target, 0, batches, bytes);
        }
        Ok(())
    }

    /// Whether a process function writes the late rows of `source` to its dead letters.
    pub(crate) fn takes_late_rows(&self, source: &str) -> bool {
        self.late_source_map.contains_key(source)
    }

    /// Stage rows that `source` found late, for the cycle that takes the source's other rows. They
    /// hold the source's cursor back like those, until the graph has published them.
    pub(crate) fn stage_late_rows(
        &mut self,
        source: &str,
        rows: RecordBatch,
    ) -> Result<(), DbError> {
        let node = self.late_source_map.get(source).copied();
        let node = node.ok_or_else(|| {
            DbError::Pipeline(format!(
                "no process function takes the late rows of '{source}'"
            ))
        })?;
        let bytes = retained_arrow_bytes(&rows);
        self.require_port_capacity(node, 0, 1, bytes)?;
        self.push_to_port(node, 0, vec![rows], bytes);
        Ok(())
    }

    fn port_usage_fits(&self, batches: usize, bytes: usize) -> bool {
        (self.max_input_buf_batches == 0 || batches <= self.max_input_buf_batches)
            && self.max_input_buf_bytes.is_none_or(|max| bytes <= max)
            && bytes < usize::MAX
            && batches < usize::MAX
    }

    fn projected_port_usage(
        &self,
        target: usize,
        port: u8,
        batches: usize,
        bytes: usize,
    ) -> (usize, usize) {
        let port = usize::from(port);
        (
            self.input_bufs[target][port].len().saturating_add(batches),
            self.input_buf_bytes[target][port].saturating_add(bytes),
        )
    }

    pub(super) fn require_port_capacity(
        &self,
        target: usize,
        port: u8,
        batches: usize,
        bytes: usize,
    ) -> Result<(), DbError> {
        if self.backpressure_policy == BackpressurePolicy::ShedOldest {
            return Ok(());
        }
        let (batches, bytes) = self.projected_port_usage(target, port, batches, bytes);
        if self.port_usage_fits(batches, bytes) {
            return Ok(());
        }
        // The producer may already have changed state. No retry or checkpoint may reuse this
        // generation; the supervisor retains the terminal disposition across recovery attempts.
        self.execution_poisoned.store(true, Ordering::Release);
        self.poison_after_terminal_error();
        Err(DbError::GraphBufferBudgetExceeded {
            node: self.nodes[target].name.to_string(),
            port,
            batches,
            bytes,
            max_batches: self.max_input_buf_batches,
            max_bytes: self.max_input_buf_bytes,
        })
    }

    pub(super) fn preflight_output(
        &self,
        node: usize,
        batches: usize,
        bytes: usize,
    ) -> Result<(), DbError> {
        // Each destination owns its full charge even when Arrow backing storage is shared.
        // Duplicate edge registration is normalized when topology is built.
        for &(target, port) in &self.nodes[node].output_routes {
            self.preflight_target(target, port, batches, bytes)?;
        }
        Ok(())
    }

    fn preflight_target(
        &self,
        target: usize,
        port: u8,
        batches: usize,
        bytes: usize,
    ) -> Result<(), DbError> {
        // The output already exists and the producer's state has moved past it, and the gate ran
        // the producer only while every target port was below its bound. Under `Backpressure`
        // the port takes the whole output and the gate holds the producer until the consumer
        // drains it, so a port exceeds its bound by at most one producer run.
        if self.backpressure_policy == BackpressurePolicy::Fail {
            self.require_port_capacity(target, port, batches, bytes)?;
        }
        Ok(())
    }

    /// Room left on the ports a source's staged batches are primed into. The coordinator's drain
    /// stages a source message only when it fits, so source intake waits on a full port.
    pub(crate) fn source_port_headroom(&self, source: &str) -> PortHeadroom {
        let mut headroom = PortHeadroom::UNBOUNDED;
        if self.backpressure_policy == BackpressurePolicy::ShedOldest {
            return headroom;
        }
        let views = [
            self.source_map.get(source),
            self.positioned_source_map.get(source),
            self.late_source_map.get(source),
        ];
        for &node in views.into_iter().flatten() {
            let (batches, bytes) = (
                self.input_bufs[node][0].len(),
                self.input_buf_bytes[node][0],
            );
            if self.max_input_buf_batches > 0 {
                headroom.batches = headroom
                    .batches
                    .min(self.max_input_buf_batches.saturating_sub(batches));
            }
            if let Some(max) = self.max_input_buf_bytes {
                let left = max.saturating_sub(bytes);
                headroom.bytes = Some(headroom.bytes.map_or(left, |bytes| bytes.min(left)));
            }
            headroom.empty &= batches == 0;
        }
        headroom
    }

    pub(super) fn is_downstream_at_capacity(&self, node_id: usize) -> bool {
        let cap = self.max_input_buf_batches;
        let max_bytes = self.max_input_buf_bytes;
        if cap == 0 && max_bytes.is_none() {
            return false;
        }
        let source_input =
            self.source_node_ids.contains(&node_id) && !self.input_bufs[node_id][0].is_empty();
        self.nodes[node_id].targets().any(|(target, port)| {
            let p = usize::from(port);
            if source_input {
                // A source passthrough has an exact output size. Defer before consuming it when
                // a partially filled destination cannot fit, preserving its input and cursor.
                let (batches, bytes) = self.projected_port_usage(
                    target,
                    port,
                    self.input_bufs[node_id][0].len(),
                    self.input_buf_bytes[node_id][0],
                );
                !self.port_usage_fits(batches, bytes)
            } else {
                (cap > 0 && self.input_bufs[target][p].len() >= cap)
                    || max_bytes.is_some_and(|max| self.input_buf_bytes[target][p] >= max)
            }
        })
    }

    pub(super) fn gate_decision(&self, node_id: usize) -> GateDecision {
        if !self.is_downstream_at_capacity(node_id) {
            return GateDecision::Run;
        }
        match self.backpressure_policy {
            BackpressurePolicy::Backpressure => GateDecision::Skip,
            BackpressurePolicy::Fail => GateDecision::Fail,
            BackpressurePolicy::ShedOldest => GateDecision::Run,
        }
    }

    pub(super) fn push_to_port(
        &mut self,
        target: usize,
        port: u8,
        mut batches: Vec<RecordBatch>,
        mut bytes: usize,
    ) {
        if self.backpressure_policy == BackpressurePolicy::ShedOldest {
            bytes = self.shed_before_admission(target, port, &mut batches, bytes);
        }
        let buf = &mut self.input_bufs[target][usize::from(port)];
        if buf.is_empty() {
            *buf = batches;
        } else {
            buf.extend(batches);
        }
        self.input_buf_bytes[target][usize::from(port)] += bytes;
    }

    fn shed_before_admission(
        &mut self,
        target: usize,
        port: u8,
        incoming: &mut Vec<RecordBatch>,
        incoming_bytes: usize,
    ) -> usize {
        let p = usize::from(port);
        let buf = &self.input_bufs[target][p];
        let (mut count, mut bytes) =
            self.projected_port_usage(target, port, incoming.len(), incoming_bytes);
        let mut drop_n = 0;
        let mut rows = 0usize;
        for batch in buf.iter().chain(incoming.iter()) {
            if self.port_usage_fits(count, bytes) {
                break;
            }
            count -= 1;
            bytes = bytes.saturating_sub(retained_arrow_bytes(batch));
            rows = rows.saturating_add(batch.num_rows());
            drop_n += 1;
        }
        let drop_old = drop_n.min(buf.len());
        let old_bytes = retained_input_bytes(&buf[..drop_old]);
        self.input_bufs[target][p].drain(..drop_old);
        self.input_buf_bytes[target][p] -= old_bytes;
        incoming.drain(..drop_n - drop_old);
        if rows > 0 {
            if let Some(prom) = &self.prom {
                prom.shed_records_total
                    .with_label_values(&[&self.nodes[target].name])
                    .inc_by(rows as u64);
            }
        }
        bytes - self.input_buf_bytes[target][p]
    }

    pub(super) fn prime_sources(
        &mut self,
        source_batches: &FxHashMap<Arc<str>, Vec<RecordBatch>>,
        visible_source_batches: &FxHashMap<Arc<str>, Vec<RecordBatch>>,
        current_watermark: i64,
        source_frontiers: Option<&FxHashMap<Arc<str>, InputFrontier>>,
    ) -> Result<(), DbError> {
        for route in &self.source_list {
            let batches = match route.view {
                SourceBatchView::Visible => visible_source_batches.get(&route.name),
                SourceBatchView::Positioned => source_batches.get(&route.name),
                SourceBatchView::Late => None,
            };
            if let Some(batches) = batches.filter(|batches| !batches.is_empty()) {
                self.require_port_capacity(
                    route.node_id,
                    0,
                    batches.len(),
                    retained_input_bytes(batches),
                )?;
            }
        }
        for index in 0..self.source_list.len() {
            let route = &self.source_list[index];
            let node = route.node_id;
            let batches = match route.view {
                SourceBatchView::Visible => visible_source_batches.get(&route.name),
                SourceBatchView::Positioned => source_batches.get(&route.name),
                SourceBatchView::Late => None,
            };
            if let Some(batches) = batches.filter(|batches| !batches.is_empty()) {
                self.push_to_port(node, 0, batches.clone(), retained_input_bytes(batches));
            }
            let name = &self.source_list[index].name;
            let frontier = source_frontiers
                .and_then(|frontiers| frontiers.get(name).copied())
                .unwrap_or_else(|| InputFrontier::from_watermark(current_watermark));
            self.source_input_frontiers[node] = frontier;
            if !self.node_has_buffered_input(node) {
                self.propagate_operator_frontier(node, &[], current_watermark, false);
            }
        }
        Ok(())
    }

    pub(super) fn operator_input_frontiers(
        &self,
        node_id: usize,
        current_watermark: i64,
    ) -> smallvec::SmallVec<[InputFrontier; 2]> {
        let port_count = self.nodes[node_id].input_port_count;
        #[cfg(feature = "cluster")]
        let managed_state = self.nodes[node_id].capability.managed_state;
        #[cfg(feature = "cluster")]
        let use_local_source_frontier = self.cluster_shuffle.is_some()
            && matches!(
                managed_state,
                Some(
                    ManagedStateContract::CoreWindowV1
                        | ManagedStateContract::SqlAggregateV1
                        | ManagedStateContract::BoundedIntervalJoinV3
                        | ManagedStateContract::TemporalJoinV1
                        | ManagedStateContract::ProcessFunctionV1
                )
            );
        // A managed stage's idle output can revive below the frontier its peers merged to: an
        // interval join matches a stored row against a revived input. A cluster window, interval
        // join or process function that merges that output across nodes must wait for it rather than
        // exclude it.
        #[cfg(feature = "cluster")]
        let stage_output_never_idle = self.cluster_shuffle.is_some()
            && matches!(
                managed_state,
                Some(
                    ManagedStateContract::CoreWindowV1
                        | ManagedStateContract::BoundedIntervalJoinV3
                        | ManagedStateContract::ProcessFunctionV1
                )
            );
        #[cfg(not(feature = "cluster"))]
        let stage_output_never_idle = false;
        #[cfg(feature = "cluster")]
        let capped_source_frontiers = match managed_state {
            Some(ManagedStateContract::TemporalJoinV1) => Some(&self.temporal_source_frontiers),
            Some(
                ManagedStateContract::CoreWindowV1
                | ManagedStateContract::SqlAggregateV1
                | ManagedStateContract::BoundedIntervalJoinV3
                | ManagedStateContract::ProcessFunctionV1,
            ) => Some(&self.idle_source_frontiers),
            _ => None,
        };
        (0..port_count)
            .map(|port| {
                let upstream = self.input_sources[node_id][port];
                #[cfg(feature = "cluster")]
                if let Some(chain) = use_local_source_frontier
                    .then(|| self.event_time_chains.get(upstream))
                    .flatten()
                    .filter(|chain| !chain.is_empty())
                {
                    let roots = chain
                        .iter()
                        .filter(|node| self.source_node_ids.contains(node))
                        .map(|root| {
                            capped_source_frontiers
                                .and_then(|capped| capped.get(root).copied())
                                .unwrap_or(self.local_source_frontiers[*root])
                        });
                    let frontier = merge_input_frontier_iter(roots, current_watermark);
                    return self.hold_buffered_chain_frontier(upstream, chain, frontier);
                }
                if upstream < self.output_watermarks.len() {
                    InputFrontier {
                        watermark: (self.output_watermarks[upstream] != i64::MIN)
                            .then_some(self.output_watermarks[upstream]),
                        idle: !stage_output_never_idle
                            && self.output_idle[upstream]
                            && !self.node_has_buffered_input(upstream),
                    }
                } else {
                    InputFrontier::from_watermark(current_watermark)
                }
            })
            .collect()
    }

    /// Node-local source frontiers pass to a managed port only once the sources and every
    /// stateless forward between them have delivered their buffered rows.
    #[cfg(feature = "cluster")]
    fn hold_buffered_chain_frontier(
        &self,
        upstream: usize,
        chain: &[usize],
        frontier: InputFrontier,
    ) -> InputFrontier {
        if chain.iter().any(|&node| self.node_has_buffered_input(node)) {
            return frontier.held_at(Some(self.output_watermarks[upstream]));
        }
        frontier
    }

    /// Longest chain of managed operators, each of which may route its input across the cluster.
    #[cfg(feature = "cluster")]
    pub(crate) fn remote_exchange_depth(&self) -> u64 {
        self.remote_exchange_depth
    }

    /// Per topology: for every node, the chain whose node-local source frontiers it carries (a
    /// source alone; a stateless event-time forward, itself and the chains of all its inputs;
    /// empty otherwise) and whether it follows a process function; and the remote exchange depth.
    #[cfg(feature = "cluster")]
    pub(super) fn compute_cluster_routing(&mut self) {
        let mut chains = vec![SourceFrontierChain::new(); self.nodes.len()];
        let mut depths = vec![0_u64; self.nodes.len()];
        let mut follows_function = vec![false; self.nodes.len()];
        for &node in &self.topo_order {
            follows_function[node] = match self.nodes[node].capability.managed_state {
                Some(state) => state == ManagedStateContract::ProcessFunctionV1,
                None => {
                    let upstream = self.input_sources[node].iter();
                    upstream
                        .copied()
                        .any(|node| follows_function.get(node) == Some(&true))
                }
            };
            depths[node] = self.input_sources[node]
                .iter()
                .filter_map(|&upstream| depths.get(upstream).copied())
                .max()
                .unwrap_or(0)
                + u64::from(self.nodes[node].capability.managed_state.is_some());
            chains[node] = if self.source_node_ids.contains(&node) {
                smallvec::smallvec![node]
            } else if self.event_time_forwards.contains(&*self.nodes[node].name) {
                self.forward_chain(node, &chains)
            } else {
                SourceFrontierChain::new()
            };
        }
        self.event_time_chains = chains;
        self.follows_function = follows_function;
        self.remote_exchange_depth = depths.into_iter().max().unwrap_or(0);
    }

    /// A forward carries its inputs' source frontiers only when every input carries some.
    #[cfg(feature = "cluster")]
    fn forward_chain(&self, node: usize, chains: &[SourceFrontierChain]) -> SourceFrontierChain {
        if self.input_sources[node].is_empty() {
            return SourceFrontierChain::new();
        }
        let mut chain: SourceFrontierChain = smallvec::smallvec![node];
        for &upstream in &self.input_sources[node] {
            let Some(upstream_chain) = chains.get(upstream).filter(|chain| !chain.is_empty())
            else {
                return SourceFrontierChain::new();
            };
            for &member in upstream_chain {
                if !chain.contains(&member) {
                    chain.push(member);
                }
            }
        }
        chain
    }

    pub(super) fn bind_input_tables(&mut self, node: usize, inputs: &[Vec<RecordBatch>]) {
        for (port, batches) in inputs.iter().enumerate() {
            let upstream = self.input_sources[node][port];
            if upstream == usize::MAX {
                continue;
            }
            let name = Arc::clone(&self.nodes[upstream].name);
            if let Some(batch) = batches.first() {
                if !self.live_handles.contains_key(name.as_ref()) {
                    self.ensure_live_provider(&name, &batch.schema());
                }
            }
            if let Some(handle) = self.live_handles.get(name.as_ref()) {
                // Cached SQL plans must see exactly the accepted port input, including batches
                // retained across cycles. Empty ports clear any other branch's provider view.
                handle.swap(batches.clone());
            }
        }
    }

    #[cfg(debug_assertions)]
    pub(super) fn debug_assert_byte_sums(&self) {
        for (id, ports) in self.input_bufs.iter().enumerate() {
            for (port, buf) in ports.iter().enumerate() {
                debug_assert_eq!(
                    self.input_buf_bytes[id][port],
                    retained_input_bytes(buf),
                    "input_buf_bytes drift at node={} port={}",
                    &*self.nodes[id].name,
                    port,
                );
            }
        }
    }
}
