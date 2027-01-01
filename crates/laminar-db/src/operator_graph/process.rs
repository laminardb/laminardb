//! Process function registration in the existing operator graph.

use super::source_nodes::SourcePassthrough;
use super::{Arc, DbError, GraphEdge, OperatorGraph};
use crate::process_function::{
    DeadLetterOperator, DeadLetters, LateRowPolicy, ProcessFunctionRegistration, ProcessHandler,
};

impl OperatorGraph {
    pub(crate) fn add_process_function(
        &mut self,
        registration: &ProcessFunctionRegistration,
    ) -> Result<(), DbError> {
        let wake = self
            .work_arrival_wake()
            .unwrap_or_else(|| Arc::clone(self.process_work_wake.insert(Arc::default())));
        let handler = registration.handler.as_ref().ok_or_else(|| {
            DbError::InvalidOperation(format!(
                "the catalog holds process function '{}', which is not registered: register it, or \
                 drop it in a topology change",
                registration.output_name
            ))
        })?;
        let mut operator = match handler {
            ProcessHandler::Native(handler) => {
                crate::process_function::ProcessFunctionOperator::new(
                    registration.descriptor.clone(),
                    Arc::clone(handler),
                    u32::from(self.key_group_count),
                )?
            }
            #[cfg(feature = "process-remote")]
            ProcessHandler::Remote(client) => {
                let runtime = self.main_runtime_handle.clone().ok_or_else(|| {
                    DbError::Config("process worker requires a main runtime handle".into())
                })?;
                crate::process_function::ProcessFunctionOperator::new_remote(
                    registration.descriptor.clone(),
                    client,
                    runtime,
                    Arc::clone(&wake),
                    u32::from(self.key_group_count),
                )?
            }
        };
        operator.set_work_wake(wake);
        if let Some(prom) = &self.prom {
            operator.set_counters(prom.flow.process.counters(&registration.output_name));
            #[cfg(feature = "process-remote")]
            if let ProcessHandler::Remote(client) = handler {
                let worker = &prom.flow.process_worker;
                operator.set_call_metrics(worker.calls(&registration.output_name));
                client.count_restarts_for(
                    &registration.output_name,
                    worker.restarts(&registration.output_name),
                );
            }
        }
        #[cfg(feature = "cluster")]
        if let Some(scope) = &self.cluster_shuffle {
            let runtime = self.main_runtime_handle.clone().ok_or_else(|| {
                DbError::Config("process shuffle requires a main runtime handle".into())
            })?;
            operator.require_cluster_execution(&registration.output_name, runtime, scope)?;
        }
        // An input that is installed later takes over the source node that stands in for it.
        let input = self
            .find_node(&registration.input_name)
            .unwrap_or_else(|| self.ensure_source_node(&registration.input_name));
        let node =
            self.place_prepared_operator_node(&registration.output_name, Box::new(operator), 1);
        self.add_edge(input, node, 0);
        self.output_map
            .insert(Arc::from(registration.output_name.as_str()), node);
        self.register_intermediate_schema(
            &registration.output_name,
            &registration.descriptor.output_schema,
        );
        self.add_side_outputs(node, registration)?;
        self.topo_dirty = true;
        Ok(())
    }

    /// Give every output besides the main one a node that publishes it.
    fn add_side_outputs(
        &mut self,
        function: usize,
        registration: &ProcessFunctionRegistration,
    ) -> Result<(), DbError> {
        for output in registration.side_outputs() {
            // A source finds late rows itself. Behind a stream only the function does.
            let takes_late_rows = output.is_dead_letter()
                && registration.descriptor.late_row_policy == LateRowPolicy::DeadLetter
                && self.source_schemas.contains_key(&registration.input_name);
            let node = if takes_late_rows {
                let letters = DeadLetters::of_function(&registration.descriptor)?;
                let publisher = Box::new(DeadLetterOperator::new(letters));
                let node = self.place_prepared_operator_node(&output.name, publisher, 2);
                let late_rows = self.ensure_late_source_node(&registration.input_name);
                self.add_edge(late_rows, node, DeadLetterOperator::LATE_ROWS_PORT);
                node
            } else {
                self.place_prepared_operator_node(&output.name, Box::new(SourcePassthrough), 1)
            };
            self.edges.push(GraphEdge {
                source: function,
                target: node,
            });
            self.input_sources[node][0] = function;
            self.nodes[function].side_outputs.push(node);
            self.output_map
                .insert(Arc::from(output.name.as_str()), node);
            self.register_intermediate_schema(&output.name, &output.schema);
        }
        Ok(())
    }

    /// The one wake for work between cycles: shuffle input, finished worker calls, and what a step of
    /// a process function left for the next one.
    pub(crate) fn work_arrival_wake(&self) -> Option<Arc<tokio::sync::Notify>> {
        #[cfg(feature = "cluster")]
        if let Some(shuffle) = &self.cluster_shuffle {
            return Some(shuffle.receiver.work_ready_notify());
        }
        self.process_work_wake.clone()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatch;
    use rustc_hash::FxHashMap;

    use super::*;
    use crate::operator_graph::tests::total_rows;
    use crate::operator_graph::BackpressurePolicy;
    use crate::process_function::named_output_tests::{triage_descriptor, Triage};
    use crate::process_function::tests::{build_graph, input_batch, totals};

    type Published = FxHashMap<Arc<str>, Vec<RecordBatch>>;

    fn triage_graph() -> OperatorGraph {
        build_graph(triage_descriptor(), Arc::new(Triage))
    }

    async fn run(graph: &mut OperatorGraph, rows: &[(&str, i64, i64)]) -> Published {
        let mut source = FxHashMap::default();
        if !rows.is_empty() {
            source.insert(Arc::from("events"), vec![input_batch(rows)]);
        }
        graph.execute_cycle(&source, 0, None).await.unwrap()
    }

    #[tokio::test]
    async fn a_full_named_output_holds_the_function_and_its_source_back() {
        let mut graph = triage_graph();
        graph.set_max_input_buf_batches(1);
        graph.set_backpressure_policy(BackpressurePolicy::Backpressure);
        let alerts = graph.output_map["activity_alerts"];
        let waiting = vec![input_batch(&[("a", 900, 0)])];
        graph.push_to_port(alerts, 0, waiting, 1);

        let published = run(&mut graph, &[("a", 100, 0)]).await;
        assert_eq!(total_rows(&published, "activity"), 0);
        assert_eq!(total_rows(&published, "activity_alerts"), 1);
        assert!(!graph.checkpoint_is_quiescent());
        assert!(graph.take_cycle_deferrals().1.contains("events"));

        let published = run(&mut graph, &[]).await;
        assert_eq!(totals(&published["activity"]), [100]);
        assert_eq!(total_rows(&published, "activity_alerts"), 1);
        assert!(graph.checkpoint_is_quiescent());
        assert!(!graph.take_cycle_deferrals().0);
    }

    #[tokio::test]
    async fn late_rows_hold_their_source_back_until_they_are_published() {
        let mut graph = triage_graph();
        graph.set_max_input_buf_batches(1);
        graph.set_backpressure_policy(BackpressurePolicy::Backpressure);
        assert!(graph.takes_late_rows("events"));
        assert!(!graph.takes_late_rows("activity"));
        let dead_letters = graph.output_map["activity_dead_letter"];
        let late_row = || input_batch(&[("a", 1, -5)]);
        let late_rows_port = DeadLetterOperator::LATE_ROWS_PORT;
        graph.push_to_port(dead_letters, late_rows_port, vec![late_row()], 1);
        graph.stage_late_rows("events", late_row()).unwrap();
        assert_eq!(graph.source_port_headroom("events").batches, 0);
        assert!(!graph.checkpoint_is_quiescent());

        let published = run(&mut graph, &[]).await;
        assert_eq!(total_rows(&published, "activity_dead_letter"), 1);
        assert!(graph.take_cycle_deferrals().1.contains("events"));

        let published = run(&mut graph, &[]).await;
        assert_eq!(total_rows(&published, "activity_dead_letter"), 1);
        assert_eq!(total_rows(&published, "activity"), 0);
        assert!(graph.checkpoint_is_quiescent());
        assert!(!graph.take_cycle_deferrals().0);
    }

    #[tokio::test]
    async fn the_late_rows_of_a_cycle_are_published_as_one_batch() {
        let mut graph = triage_graph();
        for amount in [1, 2] {
            let late_row = input_batch(&[("a", amount, -5)]);
            graph.stage_late_rows("events", late_row).unwrap();
        }
        let published = run(&mut graph, &[("b", -1, 0)]).await;
        let [refused, late] = &published["activity_dead_letter"][..] else {
            panic!("the letters of the function, then the late rows");
        };
        assert_eq!((refused.num_rows(), late.num_rows()), (1, 2));
    }

    #[tokio::test]
    async fn dropping_a_stream_leaves_the_nodes_of_the_sources() {
        let mut graph = triage_graph();
        graph.remove_query("__late_rows");
        graph
            .stage_late_rows("events", input_batch(&[("a", 1, -5)]))
            .unwrap();
        let published = run(&mut graph, &[]).await;
        assert_eq!(total_rows(&published, "activity_dead_letter"), 1);
    }

    #[tokio::test]
    async fn a_checkpoint_drain_publishes_what_waits_for_a_named_output() {
        let mut graph = triage_graph();
        let alerts = graph.output_map["activity_alerts"];
        graph.push_to_port(alerts, 0, vec![input_batch(&[("a", 900, 0)])], 1);
        graph
            .stage_late_rows("events", input_batch(&[("a", 1, -5)]))
            .unwrap();
        let drained = graph
            .execute_checkpoint_pass(super::super::GraphExecutionMode::CheckpointDrain, 0, None)
            .await
            .unwrap();
        assert_eq!(total_rows(&drained, "activity_alerts"), 1);
        assert_eq!(total_rows(&drained, "activity_dead_letter"), 1);
        assert!(graph.checkpoint_is_quiescent());
    }
}
