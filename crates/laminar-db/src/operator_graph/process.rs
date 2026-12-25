//! Process function registration in the existing operator graph.

use super::{Arc, DbError, OperatorGraph};

impl OperatorGraph {
    pub(crate) fn add_process_function(
        &mut self,
        registration: &crate::process_function::ProcessFunctionRegistration,
    ) -> Result<(), DbError> {
        let mut operator = match &registration.handler {
            crate::process_function::ProcessHandler::Native(handler) => {
                crate::process_function::ProcessFunctionOperator::new(
                    registration.descriptor.clone(),
                    Arc::clone(handler),
                    u32::from(self.key_group_count),
                )?
            }
            #[cfg(feature = "process-remote")]
            crate::process_function::ProcessHandler::Remote(client) => {
                let runtime = self.main_runtime_handle.clone().ok_or_else(|| {
                    DbError::Config("process worker requires a main runtime handle".into())
                })?;
                let wake = self
                    .work_arrival_wake()
                    .unwrap_or_else(|| Arc::clone(self.process_work_wake.insert(Arc::default())));
                crate::process_function::ProcessFunctionOperator::new_remote(
                    registration.descriptor.clone(),
                    client,
                    runtime,
                    wake,
                    u32::from(self.key_group_count),
                )?
            }
        };
        if let Some(prom) = &self.prom {
            let dropped_input = prom.flow.process.dropped_input(&registration.output_name);
            operator.set_dropped_input_counters(dropped_input);
            #[cfg(feature = "process-remote")]
            if let crate::process_function::ProcessHandler::Remote(client) = &registration.handler {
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
        let source = self.ensure_source_node(&registration.source_name);
        let node =
            self.place_prepared_operator_node(&registration.output_name, Box::new(operator), 1);
        self.add_edge(source, node, 0);
        self.output_map
            .insert(Arc::from(registration.output_name.as_str()), node);
        self.register_intermediate_schema(
            &registration.output_name,
            &registration.descriptor.output_schema,
        );
        self.topo_dirty = true;
        Ok(())
    }

    pub(crate) fn drain_waits_for_timers(&self) -> bool {
        self.nodes
            .iter()
            .any(|node| !node.removed && node.operator.drain_waits_for_timers())
    }

    /// The one wake for work that arrives between cycles: shuffle input and finished worker calls.
    pub(crate) fn work_arrival_wake(&self) -> Option<Arc<tokio::sync::Notify>> {
        #[cfg(feature = "cluster")]
        if let Some(shuffle) = &self.cluster_shuffle {
            return Some(shuffle.receiver.work_ready_notify());
        }
        #[cfg(feature = "process-remote")]
        return self.process_work_wake.clone();
        #[cfg(not(feature = "process-remote"))]
        None
    }
}
