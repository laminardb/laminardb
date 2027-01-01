use std::sync::Arc;
use std::time::Duration;

use datafusion::datasource::empty::EmptyTable;
use laminar_core::catalog::CatalogObjectKind;

use super::named_outputs::{is_stream_name, OutputStream};
use super::{
    creation_statement, NativeProcessFunction, ProcessFunctionDescriptor, ProcessFunctionInfo,
    ProcessFunctionRegistration, ProcessHandler, ProcessRuntime,
};
use crate::connector_manager::FunctionStart;
use crate::db::{exact_table_reference, DbState, LaminarDB};
use crate::ddl::catalog::CatalogNameReservation;
use crate::error::DbError;

/// Takes a registration back, with the streams that it published, unless it is committed.
struct RegistrationGuard<'a> {
    db: &'a LaminarDB,
    output_name: &'a str,
    committed: bool,
}

impl Drop for RegistrationGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.db.withdraw_process_function(self.output_name);
        }
    }
}

impl LaminarDB {
    /// Inspect process functions registered on this database instance.
    #[must_use]
    pub fn process_functions(&self) -> Vec<ProcessFunctionInfo> {
        let manager = self.connector_manager.lock();
        manager
            .registered_process_functions()
            .filter(|registration| registration.handler.is_some())
            .map(|registration| ProcessFunctionInfo {
                output_name: registration.output_name.clone(),
                side_output_names: registration
                    .side_outputs()
                    .map(|output| output.name)
                    .collect(),
                source_name: registration.input_name.clone(),
                descriptor: registration.descriptor.clone(),
                is_running: manager.runs_process_function(&registration.output_name),
            })
            .collect()
    }

    /// Register a trusted native keyed process function over one append-only source or over one
    /// append-only stream that carries the function's event-time column: a projection, a
    /// `UNION ALL`, an interval join, a closed window or the output of another function. The columns
    /// of the stream must be those of the input schema, and may be null only where the schema says
    /// so.
    ///
    /// Before the first checkpoint, registering a function is enough to run it. Call this before
    /// `start()`, and before the statements that read the output. The source or stream may be
    /// created before or after it; its creation then publishes the output, and fails if the
    /// function cannot read it.
    ///
    /// Once a checkpoint has committed, a topology change adds and drops functions: register the
    /// new one, also beside a running pipeline, then run
    /// `CREATE STREAM output AS SELECT * FROM laminar_process('input')` or `DROP STREAM output`, as
    /// [`LaminarDB::migrate_topology`] describes. The new function starts empty at the checkpoint
    /// of the change. After the first such change, the catalog decides which registered functions
    /// a start runs, and each of those must be registered before the start.
    ///
    /// A database that restores a checkpoint may register a newer handler. The function id,
    /// `pipeline_state_id`, schemas, key and event-time columns must stay the same, except for
    /// state columns added in [`ProcessFunctionDescriptor::added_state_columns`].
    ///
    /// At-least-once and exactly-once execution require checkpointing and replayable append-only
    /// connector sources; both are verified before any connector starts. Exactly-once also needs a
    /// source and sinks that are certified for it, and covers state, timers and sink output: what a
    /// handler writes to another system can repeat after a failure. A source that the application
    /// pushes rows into is available only with best-effort delivery, and not in a cluster.
    /// Native code runs in the compute process and must be trusted and nonblocking.
    ///
    /// # Errors
    /// Rejects incompatible schemas, identities, source modes, runtime modes, or resource limits.
    pub async fn register_native_process_function(
        &self,
        output_name: &str,
        source_name: &str,
        descriptor: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
    ) -> Result<(), DbError> {
        if descriptor.runtime != ProcessRuntime::NativeRust {
            return Err(DbError::Unsupported(
                "native registration requires the trusted native Rust runtime".into(),
            ));
        }
        self.register_process_function(
            output_name,
            source_name,
            descriptor,
            ProcessHandler::Native(handler),
        )
        .await
    }

    /// Register a connected Rust or Python worker on this machine, under the same input and
    /// delivery rules as [`Self::register_native_process_function`]. The caller owns the worker
    /// process and must keep it available until shutdown.
    ///
    /// # Errors
    /// Rejects mismatched descriptors, unsupported modes, schemas, or resource limits.
    #[cfg(feature = "process-remote")]
    pub async fn register_remote_process_function(
        &self,
        output_name: &str,
        source_name: &str,
        descriptor: ProcessFunctionDescriptor,
        client: Arc<super::remote::RemoteProcessClient>,
    ) -> Result<(), DbError> {
        if descriptor.runtime == ProcessRuntime::NativeRust {
            return Err(DbError::InvalidOperation(
                "remote registration requires a remote runtime".into(),
            ));
        }
        if descriptor.to_manifest_json()? != client.descriptor().to_manifest_json()? {
            return Err(DbError::InvalidOperation(
                "connected process worker descriptor differs from registration".into(),
            ));
        }
        self.register_process_function(
            output_name,
            source_name,
            descriptor,
            ProcessHandler::Remote(client),
        )
        .await
    }

    async fn register_process_function(
        &self,
        output_name: &str,
        source_name: &str,
        descriptor: ProcessFunctionDescriptor,
        handler: ProcessHandler,
    ) -> Result<(), DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        let _topology = self.topology_ddl_lock.write().await;
        let start = self.start_of_new_function().await?;
        descriptor.to_manifest_json()?;
        let registration = ProcessFunctionRegistration {
            output_name: output_name.into(),
            input_name: source_name.into(),
            descriptor,
            handler: Some(handler),
            catalog_generation: 1,
        };
        if self.give_recorded_function_its_handler(&registration)? {
            return Ok(());
        }
        self.require_new_stream_names(&registration)?;
        self.connector_manager
            .lock()
            .register_process_function(registration, start);
        let mut guard = RegistrationGuard {
            db: self,
            output_name,
            committed: false,
        };
        if self.catalog_namespace.lock().contains_key(source_name) {
            self.publish_process_functions_of(source_name).await?;
            self.install_restated_functions().await?;
        }
        guard.committed = true;
        Ok(())
    }

    /// What starts a function that is registered now. Before the first start its input does, unless
    /// the catalog names the functions that run. A cluster, and a database on one node that has
    /// committed a checkpoint, start it by a statement.
    async fn start_of_new_function(&self) -> Result<FunctionStart, DbError> {
        const OPERATION: &str = "REGISTER PROCESS FUNCTION";
        self.ensure_catalog_cleanup_unfenced(OPERATION)?;
        match DbState::load(&self.state) {
            DbState::Created if self.is_cluster_runtime() => Ok(FunctionStart::Statement),
            DbState::Created
                if self.keeps_local_catalog()
                    && self.local_checkpoint_may_have_committed().await =>
            {
                Ok(FunctionStart::Statement)
            }
            DbState::Created => {
                self.ensure_local_checkpoint_allows_topology_change(OPERATION)
                    .await?;
                Ok(if self.restated_catalog_names_functions() {
                    FunctionStart::Statement
                } else {
                    FunctionStart::Input
                })
            }
            DbState::Running if self.keeps_local_catalog() => Ok(FunctionStart::Statement),
            _ => Err(DbError::Unsupported(
                "a process function is registered before the pipeline starts, or beside a running \
                 pipeline on one node that keeps its checkpoints in a local directory"
                    .into(),
            )),
        }
    }

    /// Forget a registered process function that does not run, so that no statement can create it.
    /// To end one that runs, drop its main output first.
    ///
    /// # Errors
    /// Refuses a function that runs, an output that no registered function has as its main one, and
    /// every function of a cluster whose topology changes, because the change may run it.
    pub async fn unregister_process_function(&self, output_name: &str) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        let topology_changes = self.topology_change_is_unsettled().await?;
        let _creation = self.schema_creation_lock.lock().await;
        let _topology = self.topology_ddl_lock.write().await;
        #[cfg(feature = "cluster")]
        if topology_changes || self.holds_topology_change() {
            return Err(DbError::InvalidOperation(format!(
                "process function '{output_name}' cannot be unregistered while the topology changes"
            )));
        }
        let mut manager = self.connector_manager.lock();
        if manager.registered_process_function(output_name).is_none() {
            return Err(DbError::InvalidOperation(format!(
                "no process function with the output '{output_name}' is registered"
            )));
        }
        if manager.runs_process_function(output_name) {
            return Err(DbError::InvalidOperation(format!(
                "process function '{output_name}' runs; drop its stream first"
            )));
        }
        manager.unregister_process_function(output_name);
        Ok(())
    }

    /// Put `registration` in the place of a function that the local catalog has installed and that
    /// nothing can run without it. Returns whether there is one.
    fn give_recorded_function_its_handler(
        &self,
        registration: &ProcessFunctionRegistration,
    ) -> Result<bool, DbError> {
        let mut manager = self.connector_manager.lock();
        let output = &registration.output_name;
        let recorded = manager.registered_process_function(output);
        let Some(recorded) = recorded.filter(|function| function.handler.is_none()) else {
            return Ok(false);
        };
        if recorded.catalog_statements()? != registration.catalog_statements()? {
            return Err(DbError::InvalidOperation(format!(
                "process function '{output}' is installed from the catalog with another input, \
                 contract or other outputs: register the new one in a process that has not \
                 changed the topology yet"
            )));
        }
        manager.register_process_function(registration.clone(), FunctionStart::Statement);
        Ok(true)
    }

    fn require_new_stream_names(
        &self,
        registration: &ProcessFunctionRegistration,
    ) -> Result<(), DbError> {
        let input = &registration.input_name;
        let outputs = registration.output_streams().collect::<Vec<_>>();
        if !is_stream_name(input)
            || !outputs
                .iter()
                .all(|output| is_stream_name(&output.name) && output.name != *input)
        {
            return Err(DbError::InvalidOperation(
                "a process function's input and output streams require distinct lowercase SQL \
                 identifiers of at most 128 bytes"
                    .into(),
            ));
        }
        let repeated = self
            .connector_manager
            .lock()
            .registered_process_functions()
            .flat_map(ProcessFunctionRegistration::output_streams)
            .find(|stream| outputs.iter().any(|output| output.name == stream.name));
        match repeated {
            Some(stream) => Err(DbError::InvalidOperation(format!(
                "a process function already publishes '{}'",
                stream.name
            ))),
            None => Ok(()),
        }
    }

    /// Publish the functions that `input`, which the catalog now holds, starts, then those that
    /// their outputs start.
    pub(crate) async fn publish_process_functions_of(&self, input: &str) -> Result<(), DbError> {
        let mut inputs = vec![input.to_owned()];
        while let Some(input) = inputs.pop() {
            let mut started = self.functions_waiting_for_input();
            started.retain(|function| function.input_name == input);
            for function in started {
                let event_time = self.admit_process_input(&function).await?;
                let outputs = function.output_streams().collect::<Vec<_>>();
                self.publish_process_streams(
                    &function.output_name,
                    &outputs,
                    event_time.max_out_of_orderness,
                )?;
                inputs.extend(outputs.into_iter().map(|output| output.name));
            }
        }
        Ok(())
    }

    /// The functions that do not run because nothing has created their input.
    pub(super) fn functions_waiting_for_input(&self) -> Vec<ProcessFunctionRegistration> {
        let manager = self.connector_manager.lock();
        let waiting = manager.waiting_process_functions(FunctionStart::Input);
        waiting.cloned().collect()
    }

    /// Say which registered functions do not run because the catalog does not hold them.
    pub(crate) fn warn_about_functions_that_do_not_run(&self) {
        let manager = self.connector_manager.lock();
        for function in manager.waiting_process_functions(FunctionStart::Statement) {
            tracing::warn!(
                function = %function.output_name,
                input = %function.input_name,
                "a registered process function does not run, because the catalog does not hold it; \
                 create it with {}",
                creation_statement(&function.output_name, &function.input_name),
            );
        }
    }

    fn withdraw_process_function(&self, output_name: &str) {
        let published = self
            .connector_manager
            .lock()
            .published_process_streams(output_name);
        for stream in published {
            self.rollback_catalog_create_or_fence(
                &stream,
                CatalogObjectKind::Stream,
                "process function registration rollback",
            );
        }
        self.connector_manager
            .lock()
            .unregister_process_function(output_name);
    }

    /// The streams that leave the catalog with `name` on one node: the other outputs of the function
    /// whose main output it is, and those of the functions that read it.
    pub(crate) fn process_streams_dropped_with(&self, name: &str) -> Vec<String> {
        let manager = self.connector_manager.lock();
        let readers = manager.registered_process_functions();
        let mut streams = readers
            .filter(|function| function.input_name == name)
            .flat_map(|function| manager.published_process_streams(&function.output_name))
            .collect::<Vec<_>>();
        streams.extend(manager.published_process_streams(name));
        streams.retain(|stream| stream != name);
        streams
    }

    /// Enter `outputs` of an admitted function in the catalog, all of them or none. Callers hold the
    /// topology lock.
    pub(super) fn publish_process_streams(
        &self,
        main_output: &str,
        outputs: &[OutputStream],
        max_out_of_orderness: Option<Duration>,
    ) -> Result<(), DbError> {
        let reservations = outputs
            .iter()
            .map(|output| self.publish_process_stream(output, main_output, max_out_of_orderness))
            .collect::<Result<Vec<_>, _>>()?;
        reservations
            .into_iter()
            .for_each(CatalogNameReservation::commit);
        Ok(())
    }

    /// Enter one output in the catalog, until the reservation is dropped or committed.
    fn publish_process_stream(
        &self,
        output: &OutputStream,
        main_output: &str,
        max_out_of_orderness: Option<Duration>,
    ) -> Result<CatalogNameReservation<'_>, DbError> {
        let OutputStream { name, schema, .. } = output;
        let reservation = self
            .reserve_catalog_name(name, CatalogObjectKind::Stream, false)?
            .ok_or_else(|| DbError::InvalidOperation("process output already exists".into()))?;
        self.catalog.register_stream(name)?;
        self.ctx
            .register_table(
                exact_table_reference(name),
                Arc::new(EmptyTable::new(Arc::clone(schema))),
            )
            .map_err(|error| {
                DbError::Pipeline(format!(
                    "could not register process output '{name}' for SQL planning: {error}"
                ))
            })?;
        self.stream_schemas
            .write()
            .insert(name.clone(), Arc::clone(schema));
        self.connector_manager.lock().register_process_stream(
            name,
            main_output,
            max_out_of_orderness,
        );
        Ok(reservation)
    }
}
