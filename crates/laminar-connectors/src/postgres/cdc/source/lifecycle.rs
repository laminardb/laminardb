//! Source contract, startup, polling, durable feedback, and shutdown ownership.

use std::collections::BTreeMap;

use arrow_schema::SchemaRef;
use async_trait::async_trait;

use crate::checkpoint::SourceCheckpoint;
use crate::config::{ConnectorConfig, ConnectorState};
use crate::connector::{
    ConnectorTaskTracker, DeliveryGuarantee, SourceBatch, SourceCheckpointUnavailablePolicy,
    SourceConnector, SourceConsistency, SourceContract, SourceInputMode, SourcePosition,
    SourceRowPositionCapability, SourceStart, SourceTopology,
};
use crate::error::ConnectorError;

use super::super::config::{OutputMode, PostgresCdcConfig};
use super::super::schema_resolution::{committed_relation, declared_primary_key, declared_schema};
use super::super::typed_rows::RowBuilder;
use super::checkpoint::{parse_cursor, validate_live_binding, write_cursor, CursorPhase};
use super::claim::incarnation;
use super::decoding::Decoded;
use super::startup::{guard, prepare, ReaderRuntime, StartInputs, StartPhase};
use super::{reap_postgres_reader, Arc, ChunkedSnapshot, Lsn, Notify, Phase, PostgresCdcSource};

/// Minimum spacing of live publication/table revalidation at checkpoint commits.
const CONTRACT_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

fn parsed_config(
    current: &PostgresCdcConfig,
    config: &ConnectorConfig,
) -> Result<PostgresCdcConfig, ConnectorError> {
    if config.properties().is_empty() {
        current.validate()?;
        Ok(current.clone())
    } else {
        PostgresCdcConfig::from_config(config)
    }
}

impl PostgresCdcSource {
    /// Decode queued WAL within one bounded work quantum and emit whole committed transactions.
    fn poll_streaming(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        self.decode_queued(max_records)?;
        let batch = self.drain_committed(max_records)?;
        if max_records > 0 && (!self.pending_payloads.is_empty() || !self.committed.is_empty()) {
            self.data_ready.notify_one();
        }
        self.metrics
            .set_replication_lag_bytes(self.replication_lag_bytes());
        Ok(batch)
    }

    /// Decode queued WAL within one bounded work quantum; `true` when any payload was decoded.
    pub(super) fn decode_queued(&mut self, max_records: usize) -> Result<bool, ConnectorError> {
        self.fail_on_terminal_wal_error()?;
        let payload_budget = max_records.max(1);
        let mut processed = 0_usize;
        let mut reader_closed = false;
        while processed < payload_budget {
            let payload = if let Some(payload) = self.pending_payloads.pop_front() {
                payload
            } else {
                match self.wal_rx.as_ref().map(crossfire::AsyncRx::try_recv) {
                    Some(Ok(payload)) => payload,
                    Some(Err(crossfire::TryRecvError::Empty)) | None => break,
                    Some(Err(crossfire::TryRecvError::Disconnected)) => {
                        reader_closed = true;
                        break;
                    }
                }
            };
            match self.process_owned_wal_payload(payload) {
                Ok(Decoded::Applied) => processed += 1,
                Ok(Decoded::Deferred(payload)) => {
                    self.pending_payloads.push_front(payload);
                    break;
                }
                Err(error) => return Err(self.fail(error)),
            }
        }
        // A full quantum may hide queued work behind a coalesced notification; keep one
        // payload so the next poll is self-notified instead of waiting on the reader.
        if processed == payload_budget && self.pending_payloads.is_empty() {
            match self.wal_rx.as_ref().map(crossfire::AsyncRx::try_recv) {
                Some(Ok(payload)) => self.pending_payloads.push_back(payload),
                Some(Err(crossfire::TryRecvError::Disconnected)) => reader_closed = true,
                Some(Err(crossfire::TryRecvError::Empty)) | None => {}
            }
        }
        #[cfg(test)]
        self.process_pending_messages()?;
        self.fail_on_terminal_wal_error()?;
        if reader_closed && self.committed.is_empty() && self.pending_payloads.is_empty() {
            return Err(self.fail(ConnectorError::ReadError(
                "WAL reader task terminated unexpectedly — replication stream lost".to_string(),
            )));
        }
        Ok(processed > 0)
    }

    /// Launch the replication reader of the owned slot at `start_lsn`.
    pub(super) async fn begin_streaming(&mut self, start_lsn: Lsn) -> Result<(), ConnectorError> {
        let (Some(binding), Some(claim)) = (&self.checkpoint_binding, &self.claim) else {
            return Err(self.fail(ConnectorError::Internal(
                "PostgreSQL CDC streams without a binding or a slot claim".into(),
            )));
        };
        if let Err(error) = super::claim::require_live(self.process_lease.as_ref()) {
            return Err(self.fail(error));
        }
        let launched = super::startup::launch_reader(
            &self.task_owner,
            Arc::clone(&self.data_ready),
            &self.config,
            claim,
            &self.incarnation,
            binding,
            start_lsn,
        )
        .await;
        match launched {
            Ok(runtime) => {
                self.install_reader(start_lsn, runtime);
                Ok(())
            }
            Err(error) => Err(self.fail(error)),
        }
    }

    fn install_reader(&mut self, start_lsn: Lsn, runtime: ReaderRuntime) {
        self.wal_rx = Some(runtime.wal_rx);
        self.wal_byte_budget = Some(runtime.wal_byte_budget);
        self.wal_terminal_error = Some(runtime.terminal_error);
        self.reader_handle = Some(runtime.reader_handle);
        self.reader_shutdown = Some(runtime.shutdown_tx);
        self.applied_lsn = Some(runtime.applied_lsn);
        self.polled_lsn = start_lsn;
        self.write_lsn = self.write_lsn.max(start_lsn);
        self.confirmed_flush_lsn = start_lsn;
        self.metrics.set_confirmed_flush_lsn(start_lsn.as_u64());
        self.data_ready.notify_one();
    }

    /// The resumable cursor of the current phase: always present once started, so barriers
    /// keep flowing while the claim, the slot creation, and the snapshot or stream gate are
    /// pending.
    pub(super) fn cursor(&self) -> SourceCheckpoint {
        // A source that failed while installing its slot still reports where it stands: a
        // barrier captured between a retried poll error and the fault may commit.
        let phase = match (&self.phase, self.consistent_point) {
            (Phase::Claiming(_), _) | (Phase::Idle, None) => Some(CursorPhase::Claimed),
            (Phase::Snapshot(snapshot), Some(consistent_point)) => Some(CursorPhase::Snapshot(
                snapshot.position(consistent_point, self.polled_lsn),
            )),
            (
                Phase::AwaitingStream { .. } | Phase::Streaming | Phase::Idle,
                Some(consistent_point),
            ) => Some(CursorPhase::Streaming {
                consistent_point,
                lsn: self.polled_lsn,
            }),
            (Phase::AwaitingStream { .. } | Phase::Snapshot(_) | Phase::Streaming, None) => None,
        };
        let position = match (&self.claim, &self.checkpoint_binding, phase) {
            (Some(claim), Some(binding), Some(phase)) => Some((claim, binding, phase)),
            _ => None,
        };
        let mut checkpoint = write_cursor(&self.config, position);
        // Rows are positioned under the claimed slot, the one input channel a watermark follows.
        checkpoint
            .set_input_channels(
                self.claim
                    .iter()
                    .map(|claim| claim.slot().as_bytes().to_vec())
                    .collect::<Arc<[_]>>(),
            )
            .expect("a claim slot name is a non-empty channel");
        checkpoint
    }

    /// Re-read the live contract and report orphaned slots at most every
    /// [`CONTRACT_CHECK_INTERVAL`].
    async fn revalidate_contract(&mut self) -> Result<(), ConnectorError> {
        let now = tokio::time::Instant::now();
        if self.next_contract_check.is_some_and(|due| now < due) {
            return Ok(());
        }
        let (Some(binding), Some(relation), Some(claim)) =
            (&self.checkpoint_binding, &self.relation, &self.claim)
        else {
            return Ok(());
        };
        self.next_contract_check = Some(now + CONTRACT_CHECK_INTERVAL);
        super::claim::require_live(self.process_lease.as_ref())?;
        let checked = super::startup::revalidate(
            &self.task_owner,
            &self.config,
            claim,
            &self.incarnation,
            binding,
            relation,
        )
        .await;
        match checked {
            Ok(orphans) => {
                if let Some(orphans) = orphans {
                    self.metrics.set_orphaned_slots(orphans);
                }
                Ok(())
            }
            // An unreachable control plane is not drift; replication itself is still healthy.
            Err(ConnectorError::ConnectionFailed(reason)) => {
                tracing::warn!(%reason, "PostgreSQL CDC contract revalidation deferred");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl SourceConnector for PostgresCdcSource {
    fn terminal_task_tracker(&self) -> Option<ConnectorTaskTracker> {
        Some(self.task_tracker.clone())
    }

    fn recovery_identity_options(
        &self,
        config: &ConnectorConfig,
    ) -> Result<Option<BTreeMap<String, String>>, ConnectorError> {
        let parsed = parsed_config(&self.config, config)?;
        let mut options = BTreeMap::from([
            ("database".into(), parsed.database),
            ("publication".into(), parsed.publication),
            ("slot.name".into(), parsed.slot_name),
            ("table".into(), parsed.table.to_string()),
            ("output.mode".into(), parsed.output_mode.to_string()),
            ("wire.protocol".into(), "pgoutput-v1-typed".into()),
        ]);
        if let Some(column) = parsed.change_time_column {
            options.insert("change.time.column".into(), column);
        }
        Ok(Some(options))
    }

    fn supports_initialized_start(&self) -> bool {
        true
    }

    async fn resolve_initial_position(
        &mut self,
        config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
    ) -> Result<SourceCheckpoint, ConnectorError> {
        let parsed = parsed_config(&self.config, config)?;
        super::sealed_start::resolve(&parsed, config, guard(&self.task_owner)?).await
    }

    async fn validate_initial_position(
        &mut self,
        config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
        checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        let parsed = parsed_config(&self.config, config)?;
        super::sealed_start::validate(&parsed, config, checkpoint, guard(&self.task_owner)?).await
    }

    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        explicit: Option<SchemaRef>,
    ) -> Result<crate::schema::resolution::SchemaBinding, ConnectorError> {
        let guard = self.task_owner.track().ok_or_else(|| {
            ConnectorError::Internal("PostgreSQL CDC schema owner is retired".into())
        })?;
        super::super::schema_resolution::resolve(config, explicit, guard).await
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        // A cluster placement closes the source when another node takes it over, and starts it
        // again if it comes back.
        match self.state {
            ConnectorState::Created => {}
            ConnectorState::Closed => self.reset_to_created(),
            actual => {
                return Err(ConnectorError::InvalidState {
                    expected: "a created or closed source".into(),
                    actual: actual.to_string(),
                });
            }
        }
        let process_lease = request.process_lease().cloned();
        let replay_requirement = request.replay_requirement();
        let (config, position, _) = request.into_parts();
        let parsed = parsed_config(&self.config, &config)?;
        let declared = declared_schema(&config, None)?;
        let primary_key = declared_primary_key(&config);
        let committed = committed_relation(config.schema_binding(), &parsed)?;
        let cursor = match position {
            SourcePosition::Initial => None,
            SourcePosition::Initialized { checkpoint } => {
                super::sealed_start::require(&parsed)?;
                Some(super::sealed_start::claimed_cursor(&checkpoint, &parsed)?)
            }
            SourcePosition::Resume {
                attempt,
                checkpoint,
            } => Some(parse_cursor(
                &checkpoint,
                &parsed,
                &format!("checkpoint {attempt:?}"),
            )?),
        };

        let incarnation = incarnation();
        let prepared = prepare(
            &self.task_owner,
            StartInputs {
                data_ready: &self.data_ready,
                config: &parsed,
                declared: &declared,
                primary_key: &primary_key,
                committed_relation: committed.as_ref(),
                incarnation: &incarnation,
                process_lease: process_lease.as_ref(),
                replay_requirement,
            },
            cursor,
        )
        .await?;
        // Publish the runtime only after all fallible network preparation succeeded.
        self.open_rows = Some(RowBuilder::new(&prepared.layout));
        self.layout = Some(prepared.layout);
        self.relation = Some(prepared.relation);
        self.checkpoint_binding = Some(prepared.binding);
        self.copy_plan = prepared.copy_plan.map(Arc::new);
        self.incarnation = incarnation;
        self.process_lease = process_lease;
        self.config = parsed;
        self.schema = declared;
        if let Some(orphans) = prepared.orphans {
            self.metrics.set_orphaned_slots(orphans);
        }
        match prepared.phase {
            StartPhase::Claim { claim, committed } => self.begin_claim(claim, committed)?,
            StartPhase::AwaitStream {
                claim,
                consistent_point,
            } => {
                self.claim = Some(claim);
                self.consistent_point = Some(consistent_point);
                self.polled_lsn = consistent_point;
                self.phase = Phase::AwaitingStream { released: false };
            }
            StartPhase::Snapshot {
                claim,
                position,
                runtime,
            } => {
                let plan = self.copy_plan.clone().ok_or_else(|| {
                    ConnectorError::Internal("PostgreSQL CDC resumes a copy without a plan".into())
                })?;
                let (consistent_point, lsn) = (position.consistent_point, position.lsn);
                let snapshot = ChunkedSnapshot::resume(
                    plan,
                    claim.application_name(&self.incarnation),
                    self.process_lease.clone(),
                    position,
                )?;
                self.consistent_point = Some(consistent_point);
                self.install_reader(lsn, runtime);
                self.claim = Some(claim);
                self.phase = Phase::Snapshot(Box::new(snapshot));
            }
            StartPhase::Stream {
                claim,
                consistent_point,
                lsn,
                runtime,
            } => {
                self.claim = Some(claim);
                self.consistent_point = Some(consistent_point);
                self.install_reader(lsn, runtime);
                self.phase = Phase::Streaming;
            }
        }
        self.state = ConnectorState::Running;
        tracing::info!(
            table = %self.config.table,
            slot = self.slot_name()?,
            output_mode = %self.config.output_mode,
            snapshot_mode = ?self.config.snapshot_mode,
            "PostgreSQL CDC source opened"
        );
        Ok(())
    }

    async fn poll_batch(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        if self.state != ConnectorState::Running {
            // Repeat the cause as a terminal error: the engine retries transient errors, and a
            // failed source never recovers in place.
            let actual = match (self.state, self.failure.as_deref()) {
                (ConnectorState::Failed, Some(cause)) => format!("Failed: {cause}"),
                (state, _) => state.to_string(),
            };
            return Err(ConnectorError::InvalidState {
                expected: "Running".to_string(),
                actual,
            });
        }
        match self.phase {
            Phase::Claiming(_) => self.poll_claim().await,
            Phase::AwaitingStream { released: false } => Ok(None),
            Phase::AwaitingStream { released: true } => {
                let start = self.consistent_point.ok_or_else(|| {
                    ConnectorError::Internal(
                        "PostgreSQL CDC awaits streaming without a consistent point".into(),
                    )
                })?;
                self.begin_streaming(start).await?;
                self.phase = Phase::Streaming;
                Ok(None)
            }
            Phase::Snapshot(_) => self.poll_snapshot(max_records).await,
            Phase::Streaming => self.poll_streaming(max_records),
            Phase::Idle => Err(ConnectorError::Internal(
                "PostgreSQL CDC is running without a read phase".into(),
            )),
        }
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        self.cursor()
    }

    fn try_checkpoint(&self) -> Result<Option<SourceCheckpoint>, ConnectorError> {
        if matches!(&self.phase, Phase::Snapshot(snapshot) if snapshot.is_emitting_chunk()) {
            return Ok(None);
        }
        Ok(Some(self.cursor()))
    }

    fn checkpoint_unavailable_policy(&self) -> SourceCheckpointUnavailablePolicy {
        SourceCheckpointUnavailablePolicy::PollToReplayBoundary
    }

    async fn notify_epoch_committed(
        &mut self,
        epoch: u64,
        checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        // Empty cursors (another source's commit) and unstarted ones carry no position.
        if checkpoint.get_metadata("phase").is_none() {
            return Ok(());
        }
        let context = format!("committed epoch {epoch} checkpoint");
        let committed = parse_cursor(checkpoint, &self.config, &context)?;
        let (Some(active), Some(claim)) = (&self.checkpoint_binding, &self.claim) else {
            return Err(ConnectorError::InvalidState {
                expected: "running PostgreSQL CDC slot claim".into(),
                actual: "the source has no slot claim".into(),
            });
        };
        validate_live_binding(&committed.binding, active, &context)?;
        if committed.claim != *claim {
            // A claim replaced after its slot proved unusable can still commit; it emitted
            // nothing, so it is not feedback.
            return match committed.phase {
                CursorPhase::Claimed => Ok(()),
                CursorPhase::Snapshot { .. } | CursorPhase::Streaming { .. } => {
                    Err(ConnectorError::ConfigurationError(format!(
                        "committed PostgreSQL CDC epoch {epoch} names slot '{}', not this \
                         source's slot '{}'",
                        committed.claim.slot(),
                        claim.slot()
                    )))
                }
            };
        }
        let lsn = match (committed.phase, &mut self.phase) {
            (CursorPhase::Claimed, Phase::Claiming(task)) => {
                task.commit();
                return Ok(());
            }
            (CursorPhase::Snapshot(_), Phase::Snapshot(snapshot)) if !snapshot.released() => {
                snapshot.release();
                return Ok(());
            }
            (CursorPhase::Streaming { .. }, Phase::AwaitingStream { released }) => {
                *released = true;
                return Ok(());
            }
            (CursorPhase::Streaming { lsn, .. }, _) => lsn,
            // Released but the stream not opened yet: nothing past the consistent point was read.
            (CursorPhase::Snapshot(_), _) if self.applied_lsn.is_none() => return Ok(()),
            (CursorPhase::Snapshot(position), _) => position.lsn,
            (CursorPhase::Claimed, _) => return Ok(()),
        };
        // Advance the slot only after the epoch is durably committed (manifest persisted and
        // sinks committed), so PostgreSQL never reclaims WAL for rows still in the pipeline.
        if lsn > self.polled_lsn {
            return Err(ConnectorError::ConfigurationError(format!(
                "committed PostgreSQL CDC epoch {epoch} LSN {lsn} is ahead of the source's polled LSN {}; refusing irreversible slot feedback",
                self.polled_lsn
            )));
        }
        if lsn < self.confirmed_flush_lsn {
            return Ok(());
        }
        self.revalidate_contract().await?;
        let applied = self
            .applied_lsn
            .as_ref()
            .ok_or_else(|| ConnectorError::InvalidState {
                expected: "running PostgreSQL CDC replication feedback".into(),
                actual: "replication feedback handle is missing".into(),
            })?;
        applied.update(pgwire_replication::Lsn::from_u64(lsn.as_u64()));
        self.confirmed_flush_lsn = lsn;
        self.metrics.set_confirmed_flush_lsn(lsn.as_u64());
        Ok(())
    }

    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        let parsed = parsed_config(&self.config, config)?;
        // Slot WAL is reclaimed only as durable commits advance the confirmed-flush LSN, so the
        // source is commit-coupled. Exact delivery is not certified: feedback and sink commits
        // are not one atomic protocol.
        let input_mode = match parsed.output_mode {
            OutputMode::Upsert => SourceInputMode::KeyedUpsert,
            OutputMode::Changelog => SourceInputMode::FullChangelog,
        };
        let contract = SourceContract::new(
            SourceConsistency::CommitCoupled,
            SourceTopology::Singleton,
            input_mode,
        )
        .with_row_positions(SourceRowPositionCapability::OrderedDeterministic);
        // Any one node may stream the slot and continue the copy: the cursor holds the claim, the
        // position and the copy's progress, and a node ends another session of the claim only
        // while its process lease is live.
        Ok(contract.with_cluster_singleton_placement())
    }

    fn data_ready_notify(&self) -> Option<Arc<Notify>> {
        Some(Arc::clone(&self.data_ready))
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        // Keep both fields installed while awaiting. If this close future is
        // cancelled, the same instance still owns the reader and can retry.
        if let Some(tx) = self.reader_shutdown.as_ref() {
            tx.send_replace(true);
        }
        let detach_reader = if let Some(handle) = self.reader_handle.as_mut() {
            tokio::time::timeout(std::time::Duration::from_secs(5), &mut *handle)
                .await
                .is_err()
        } else {
            false
        };
        if detach_reader {
            tracing::warn!(
                "PostgreSQL CDC reader did not stop before the close deadline; its tracked reaper retains shutdown ownership"
            );
            if let Some(handle) = self.reader_handle.take() {
                reap_postgres_reader(handle, &self.task_owner);
            }
        }
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Claiming(task) => task.cancel().await,
            Phase::Snapshot(snapshot) => drop(snapshot),
            Phase::Idle | Phase::AwaitingStream { .. } | Phase::Streaming => {}
        }
        self.reader_handle = None;
        self.reader_shutdown = None;
        self.wal_rx = None;
        self.applied_lsn = None;
        self.pending_payloads.clear();
        self.wal_byte_budget = None;
        self.wal_terminal_error = None;
        self.state = ConnectorState::Closed;
        self.committed.clear();
        self.committed_bytes = 0;
        self.open_transaction = None;
        self.open_mutations.clear();
        if let (Some(rows), Some(layout)) = (self.open_rows.as_mut(), self.layout.as_ref()) {
            drop(rows.finish(layout));
        }
        #[cfg(test)]
        self.pending_messages.clear();
        Ok(())
    }
}
