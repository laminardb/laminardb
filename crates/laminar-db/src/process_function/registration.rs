use std::sync::Arc;
use std::time::Duration;

use datafusion::datasource::empty::EmptyTable;
use laminar_core::catalog::CatalogObjectKind;

use super::named_outputs::{is_stream_name, OutputStream};
use super::{
    NativeProcessFunction, ProcessFunctionDescriptor, ProcessFunctionInfo,
    ProcessFunctionRegistration, ProcessHandler, ProcessRuntime,
};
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
            .process_functions()
            .values()
            .map(|registration| ProcessFunctionInfo {
                output_name: registration.output_name.clone(),
                side_output_names: registration
                    .side_outputs()
                    .map(|output| output.name)
                    .collect(),
                source_name: registration.input_name.clone(),
                descriptor: registration.descriptor.clone(),
            })
            .collect()
    }

    /// Register a trusted native keyed process function over one append-only source or over one
    /// append-only stream that carries the function's event-time column: a projection, a
    /// `UNION ALL`, an interval join, a closed window or the output of another function. The columns
    /// of the stream must be those of the input schema, and may be null only where the schema says
    /// so.
    ///
    /// Registration is offline: call it before `start()`, and before the statements that read the
    /// output. The source or stream may be created before or after it; its creation then publishes
    /// the output, and fails if the function cannot read it. A database that restores a checkpoint
    /// may register a newer handler. The function id, `pipeline_state_id`, schemas, key and
    /// event-time columns must stay the same, except for state columns added in
    /// [`ProcessFunctionDescriptor::added_state_columns`].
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
        let _topology = self.topology_ddl_lock.write().await;
        self.ensure_topology_ddl_allowed("REGISTER PROCESS FUNCTION")?;
        self.ensure_local_checkpoint_allows_topology_change("REGISTER PROCESS FUNCTION")
            .await?;
        if DbState::load(&self.state) != DbState::Created {
            return Err(DbError::Unsupported(
                "process functions require registration before pipeline startup".into(),
            ));
        }
        descriptor.to_manifest_json()?;
        let registration = ProcessFunctionRegistration {
            output_name: output_name.into(),
            input_name: source_name.into(),
            descriptor,
            handler,
        };
        self.require_new_stream_names(&registration)?;
        self.connector_manager
            .lock()
            .register_process_function(registration);
        let mut guard = RegistrationGuard {
            db: self,
            output_name,
            committed: false,
        };
        if self.catalog_namespace.lock().contains_key(source_name) {
            self.publish_process_functions_of(source_name).await?;
        }
        guard.committed = true;
        Ok(())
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
            .process_functions()
            .values()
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

    /// Publish the registered functions that wait for `input`, which the catalog now holds, then
    /// those that wait for their outputs. In a cluster the catalog's own statements publish them.
    pub(crate) async fn publish_process_functions_of(&self, input: &str) -> Result<(), DbError> {
        if self.is_cluster_runtime() {
            return Ok(());
        }
        let mut inputs = vec![input.to_owned()];
        while let Some(input) = inputs.pop() {
            for function in self.process_functions_waiting_for(&input) {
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

    fn process_functions_waiting_for(&self, input: &str) -> Vec<ProcessFunctionRegistration> {
        let manager = self.connector_manager.lock();
        let waiting = manager.waiting_process_functions();
        waiting
            .filter(|function| function.input_name == input)
            .cloned()
            .collect()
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

    /// The streams that the catalog holds of the functions that read `input`.
    pub(crate) fn published_process_streams_of(&self, input: &str) -> Vec<String> {
        let manager = self.connector_manager.lock();
        let functions = manager.process_functions().values();
        functions
            .filter(|function| function.input_name == input)
            .flat_map(|function| manager.published_process_streams(&function.output_name))
            .collect()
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
