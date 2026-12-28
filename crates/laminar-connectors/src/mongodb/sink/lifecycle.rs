//! Sink admission, buffering lifecycle, flushing, and shutdown.

use super::{
    async_trait, info, Arc, ConnectorConfig, ConnectorError, ConnectorState, ConnectorTaskTracker,
    CoordinatedCommitter, Duration, MongoDbSink, RecordBatch, SchemaRef, SinkConnector,
    SinkConsistency, SinkContract, SinkInputMode, SinkTopology, WriteMode, WriteResult,
    MAX_BUFFERED_RETAINED_BYTES,
};

#[async_trait]
impl SinkConnector for MongoDbSink {
    fn terminal_task_tracker(&self) -> Option<ConnectorTaskTracker> {
        Some(self.task_tracker.clone())
    }

    fn contract(&self, config: &ConnectorConfig) -> Result<SinkContract, ConnectorError> {
        let (cfg, schema, _) = if config.properties().is_empty() {
            (
                self.config.clone(),
                Arc::clone(&self.schema),
                self.write_timeout,
            )
        } else {
            Self::decode_connector_config(config)?
        };
        cfg.validate()?;
        Self::validate_schema(&schema, &cfg)?;
        // `cdc_replay` interprets immutable history records itself; it consumes no engine
        // changelog, so it advertises append-only input and admission rejects retractions.
        let (topology, input_mode) = match cfg.write_mode {
            WriteMode::Insert => (SinkTopology::MultiWriter, SinkInputMode::AppendOnly),
            WriteMode::CdcReplay => (SinkTopology::Singleton, SinkInputMode::AppendOnly),
            WriteMode::Upsert { .. } => {
                (SinkTopology::KeyPartitioned, SinkInputMode::FullChangelog)
            }
        };
        let consistency = if cfg.exactly_once.is_some() {
            SinkConsistency::CheckpointCommittable
        } else {
            SinkConsistency::DurableAtLeastOnce
        };
        Ok(SinkContract::new(consistency, topology, input_mode))
    }

    fn destination_key(
        &self,
        config: &ConnectorConfig,
    ) -> Result<Option<Vec<String>>, ConnectorError> {
        let cfg = if config.properties().is_empty() {
            self.config.clone()
        } else {
            Self::decode_connector_config(config)?.0
        };
        Ok(match cfg.write_mode {
            WriteMode::Upsert { key_fields } => Some(key_fields),
            WriteMode::Insert | WriteMode::CdcReplay => None,
        })
    }

    fn share_destination_by_key(&mut self, _writer: crate::connector::DestinationWriter) {
        self.shared_by_key = true;
    }

    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        input: SchemaRef,
    ) -> Result<crate::schema::resolution::SchemaBinding, ConnectorError> {
        let parsed = super::super::config::MongoDbSinkConfig::from_config(config)?;
        super::schema_resolution::resolve(config, &parsed, input).await
    }

    async fn open(&mut self, config: &ConnectorConfig) -> Result<(), ConnectorError> {
        if self.state != ConnectorState::Created {
            return Err(ConnectorError::InvalidState {
                expected: ConnectorState::Created.to_string(),
                actual: self.state.to_string(),
            });
        }
        if config.properties().is_empty() {
            self.config.validate()?;
            Self::validate_schema(&self.schema, &self.config)?;
        } else {
            self.apply_connector_config(config)?;
        }
        if self.shared_by_key {
            Self::require_exact_upsert_keys(&self.schema, &self.config)?;
        }
        let mut current =
            super::schema_resolution::resolve(config, &self.config, self.schema.clone()).await?;
        if config
            .schema_binding()
            .is_some_and(|binding| binding.value != current.value)
        {
            return Err(ConnectorError::SchemaMismatch("MongoDB collection identity or validator changed before activation; migrate the binding".into()));
        }
        if config.schema_binding().is_none() {
            self.prepare_target(config, &mut current).await?;
        }
        if current.value.is_none() {
            return Err(ConnectorError::SchemaMismatch(
                "MongoDB activation requires a prepared collection UUID".into(),
            ));
        }
        self.binding = Some(current);
        self.connect().await?;

        self.state = ConnectorState::Running;
        info!(
            database = %self.config.database,
            collection = %self.config.collection,
            write_mode = ?self.config.write_mode,
            "MongoDB sink opened"
        );

        Ok(())
    }

    async fn prepare_schema(
        &mut self,
        config: &ConnectorConfig,
        binding: &mut crate::schema::resolution::SchemaBinding,
    ) -> Result<(), ConnectorError> {
        self.prepare_target(config, binding).await
    }

    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<WriteResult, ConnectorError> {
        self.write_batch_with_retained_limit(batch, MAX_BUFFERED_RETAINED_BYTES)
            .await
    }

    async fn begin_epoch(&mut self, _epoch: u64) -> Result<(), ConnectorError> {
        let staged = self.exactly_once.as_ref();
        if staged.is_some_and(|exactly_once| !exactly_once.staged.is_empty())
            || !self.buffer.is_empty()
        {
            return Err(ConnectorError::InvalidState {
                expected: "the previous exactly-once epoch to be prepared or rolled back".into(),
                actual: "MongoDB output remains".into(),
            });
        }
        Ok(())
    }

    /// Checks the target here, where a refusal still fails the checkpoint instead of its
    /// publication.
    async fn pre_commit(&mut self, _epoch: u64) -> Result<Option<Vec<u8>>, ConnectorError> {
        self.flush().await?;
        if self.exactly_once.is_none() {
            return Ok(None);
        }
        self.require_unchanged_target().await?;
        let staged = self.exactly_once.as_mut();
        staged.map_or(Ok(None), |exactly_once| {
            exactly_once.staged.take_descriptor()
        })
    }

    async fn rollback_epoch(&mut self, _epoch: u64) -> Result<(), ConnectorError> {
        drop(self.take_buffer());
        if let Some(exactly_once) = &mut self.exactly_once {
            exactly_once.staged.clear();
        }
        Ok(())
    }

    fn as_coordinated_committer(&self) -> Option<&dyn CoordinatedCommitter> {
        self.exactly_once
            .is_some()
            .then_some(self as &dyn CoordinatedCommitter)
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn suggested_write_timeout(&self) -> Duration {
        self.write_timeout
    }

    fn flush_interval(&self) -> Duration {
        self.config.flush_interval()
    }

    async fn flush(&mut self) -> Result<(), ConnectorError> {
        if self.state != ConnectorState::Running {
            return Err(ConnectorError::InvalidState {
                expected: ConnectorState::Running.to_string(),
                actual: self.state.to_string(),
            });
        }
        self.flush_inner().await.map(|_| ())
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        if self.state == ConnectorState::Closed {
            return Ok(());
        }

        let writes_on_close = self.state == ConnectorState::Running && self.exactly_once.is_none();
        let flush_result = if writes_on_close && !self.buffer.is_empty() {
            self.flush_inner().await.map(|_| ())
        } else {
            drop(self.take_buffer());
            Ok(())
        };
        self.collection = None;
        self.client = None;
        self.state = ConnectorState::Closed;
        info!("MongoDB sink closed");
        flush_result
    }
}
