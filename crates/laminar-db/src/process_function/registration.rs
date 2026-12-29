use std::sync::Arc;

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

impl LaminarDB {
    /// Inspect process functions registered on this database instance.
    #[must_use]
    pub fn process_functions(&self) -> Vec<ProcessFunctionInfo> {
        let manager = self.connector_manager.lock();
        let mut functions = manager
            .process_functions()
            .values()
            .map(|registration| ProcessFunctionInfo {
                output_name: registration.output_name.clone(),
                side_output_names: registration
                    .side_outputs()
                    .map(|output| output.name)
                    .collect(),
                source_name: registration.source_name.clone(),
                descriptor: registration.descriptor.clone(),
            })
            .collect::<Vec<_>>();
        functions.sort_unstable_by(|left, right| left.output_name.cmp(&right.output_name));
        functions
    }

    /// Register a trusted native keyed process function over one append-only source.
    /// Registration is offline: call it before `start()`, and before the statements that read the
    /// output. The source may be created before or after it; its creation then publishes the
    /// output, and fails if the function cannot read it. A database that restores a checkpoint may
    /// register a newer handler. The function id, `pipeline_state_id`, schemas, key and event-time
    /// columns must stay the same, except for state columns added in
    /// [`ProcessFunctionDescriptor::added_state_columns`].
    ///
    /// At-least-once and exactly-once execution require checkpointing and a replayable append-only
    /// connector source; both are verified before any connector starts. Exactly-once also needs a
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

    /// Register a connected Rust or Python worker on this machine, under the same source and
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
            source_name: source_name.into(),
            descriptor,
            handler,
        };
        let outputs = registration.output_streams().collect::<Vec<_>>();
        if !is_stream_name(source_name)
            || !outputs
                .iter()
                .all(|output| is_stream_name(&output.name) && output.name != source_name)
        {
            return Err(DbError::InvalidOperation(
                "a process function's source and output streams require distinct lowercase SQL \
                 identifiers of at most 128 bytes"
                    .into(),
            ));
        }
        let is_source_missing = self.catalog.get_source(source_name).is_none();
        {
            let mut manager = self.connector_manager.lock();
            let repeated = manager
                .process_functions()
                .values()
                .flat_map(ProcessFunctionRegistration::output_streams)
                .find(|stream| outputs.iter().any(|output| output.name == stream.name));
            if let Some(stream) = repeated {
                return Err(DbError::InvalidOperation(format!(
                    "a process function already publishes '{}'",
                    stream.name
                )));
            }
            if self.is_cluster_runtime() || is_source_missing {
                manager.register_process_function(registration);
                return Ok(());
            }
        }
        self.publish_process_function(&registration, &outputs)
    }

    /// Publish the registered functions that read `source`, which was just created. In a cluster
    /// the catalog's own statements publish them.
    pub(crate) fn publish_process_functions_of(&self, source: &str) -> Result<(), DbError> {
        if self.is_cluster_runtime() {
            return Ok(());
        }
        let mut functions = {
            let manager = self.connector_manager.lock();
            let functions = manager.process_functions().values();
            functions
                .filter(|function| function.source_name == source)
                .cloned()
                .collect::<Vec<_>>()
        };
        functions.sort_unstable_by(|left, right| left.output_name.cmp(&right.output_name));
        for function in &functions {
            let outputs = function.output_streams().collect::<Vec<_>>();
            self.publish_process_function(function, &outputs)?;
        }
        Ok(())
    }

    /// The streams that the catalog holds of the functions that read `source`.
    pub(crate) fn published_process_streams_of(&self, source: &str) -> Vec<String> {
        let manager = self.connector_manager.lock();
        let functions = manager.process_functions().values();
        functions
            .filter(|function| function.source_name == source)
            .flat_map(ProcessFunctionRegistration::output_streams)
            .map(|output| output.name)
            .filter(|stream| manager.process_function_of(stream).is_some())
            .collect()
    }

    /// Enter `outputs` of a function in the catalog, all of them or none.
    pub(super) fn publish_process_function(
        &self,
        registration: &ProcessFunctionRegistration,
        outputs: &[OutputStream],
    ) -> Result<(), DbError> {
        let ProcessFunctionRegistration {
            output_name,
            source_name,
            descriptor,
            ..
        } = registration;
        let source = self.catalog.get_source(source_name).ok_or_else(|| {
            DbError::InvalidOperation(format!("process source '{source_name}' does not exist"))
        })?;
        self.admit_registered_process_source(
            output_name,
            source_name,
            self.connector_manager.lock().sources(),
        )?;
        if source.schema.as_ref() != descriptor.input_schema.as_ref() {
            return Err(DbError::InvalidOperation(
                "process descriptor input schema differs from its source".into(),
            ));
        }
        if source.watermark_column.as_deref() != Some(descriptor.event_time_column.as_str())
            || source
                .is_processing_time
                .load(std::sync::atomic::Ordering::Acquire)
            || !source.primary_key.is_empty()
        {
            return Err(DbError::Unsupported(
                "process source requires an append-only event-time watermark on the declared column"
                    .into(),
            ));
        }
        let reservations = outputs
            .iter()
            .map(|output| self.publish_process_stream(output, output_name))
            .collect::<Result<Vec<_>, _>>()?;
        self.connector_manager
            .lock()
            .register_process_function(registration.clone());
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
        self.connector_manager
            .lock()
            .register_process_stream(name, main_output);
        Ok(reservation)
    }
}
