use futures::{stream::FuturesOrdered, StreamExt};
use laminar_connectors::connector::{
    CoordinatedAbortBatch, CoordinatedAbortDescriptor, CoordinatedAbortEntry,
    CoordinatedCommitBatch, CoordinatedCommitNamespace, CoordinatedCommitPayload,
    MAX_COORDINATED_COMMIT_BATCH_BYTES, MAX_COORDINATED_COMMIT_BATCH_ENTRIES,
    MAX_COORDINATED_COMMIT_PAYLOAD_BYTES,
};
use laminar_core::checkpoint::{
    CheckpointAttempt, CheckpointManifest, CheckpointSinkArtifactIntent, CheckpointStore,
    CommittedCheckpointRef, PipelineIdentity, PreparedSinkArtifactIntent, PreparedSinkDescriptor,
};

use super::sink_cursor::ExternalPublication;
use super::{CheckpointCoordinator, DbError, RegisteredSink};

const MAX_EXTERNAL_SINK_COMMIT_CONCURRENCY: usize = 8;
pub(super) const MAX_EXTERNAL_SINK_DESCRIPTOR_READ_CONCURRENCY: usize = 8;

/// Debug fault hook: park at `gate` (`<sink>` after publication, `before:<sink>` before it) while
/// the gate file names it, so a test can kill the process at that exact boundary.
#[cfg(all(debug_assertions, feature = "cluster"))]
async fn external_sink_commit_gate(
    gate: &str,
    sink_name: &str,
    attempt: CheckpointAttempt,
    fencing_token: u64,
) {
    static GATE_FILE: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();
    let Some(gate_file) = GATE_FILE
        .get_or_init(|| std::env::var_os("LAMINAR_EXTERNAL_SINK_COMMIT_GATE_FILE").map(Into::into))
        .as_ref()
    else {
        return;
    };
    if std::fs::read_to_string(gate_file)
        .ok()
        .is_none_or(|requested| requested.trim() != gate)
    {
        return;
    }

    let ready_file = gate_file.with_extension("ready");
    if std::fs::write(
        &ready_file,
        format!(
            "{sink_name} {} {} {fencing_token}",
            attempt.checkpoint_id, attempt.epoch
        ),
    )
    .is_err()
    {
        return;
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    while gate_file.is_file() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let _ = std::fs::remove_file(ready_file);
}

impl CheckpointCoordinator {
    /// Clean up the aborted `attempt` in the commit namespace of `identity`, the pipeline that
    /// opened it. Settling another pipeline's attempt, across a topology migration, skips this
    /// pipeline's sinks that the attempt never recorded.
    #[allow(clippy::too_many_arguments)] // Exact abort authority stays visible at connector I/O.
    pub(super) async fn cleanup_aborted_external_sinks_until(
        &self,
        identity: &PipelineIdentity,
        attempt: CheckpointAttempt,
        participant_ids: &[u64],
        manifests: &[&CheckpointManifest],
        open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
        fencing_token: u64,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        if !self.has_checkpoint_committable_sinks() {
            return Ok(());
        }
        if fencing_token == 0 {
            return Err(DbError::Checkpoint(
                "external sink cleanup requires a nonzero fencing token".into(),
            ));
        }
        let is_own_attempt = *identity == self.expected_pipeline_identity()?;
        let deployment_id = self.expected_deployment_id()?.to_owned();
        let mut pending = self.sinks.iter().filter(|sink| {
            sink.handle.checkpoint_committable()
                && (is_own_attempt || is_sink_recorded(manifests, open_intents, &sink.name))
        });
        let mut active = FuturesOrdered::new();
        for sink in pending.by_ref().take(MAX_EXTERNAL_SINK_COMMIT_CONCURRENCY) {
            active.push_back(self.cleanup_aborted_external_sink_until(
                sink,
                attempt,
                participant_ids,
                manifests,
                open_intents,
                fencing_token,
                identity,
                &deployment_id,
                deadline,
            ));
        }
        let mut first_error = None;
        while let Some(result) = active.next().await {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
            if let Some(sink) = pending.next() {
                active.push_back(self.cleanup_aborted_external_sink_until(
                    sink,
                    attempt,
                    participant_ids,
                    manifests,
                    open_intents,
                    fencing_token,
                    identity,
                    &deployment_id,
                    deadline,
                ));
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    #[allow(clippy::too_many_arguments)] // Exact abort authority stays visible at connector I/O.
    async fn cleanup_aborted_external_sink_until(
        &self,
        sink: &RegisteredSink,
        attempt: CheckpointAttempt,
        participant_ids: &[u64],
        manifests: &[&CheckpointManifest],
        open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
        fencing_token: u64,
        identity: &PipelineIdentity,
        deployment_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let Some(cleaner) = sink.abort_cleaner.as_ref() else {
            return reject_abort_evidence_without_cleaner(
                &sink.name,
                participant_ids,
                manifests,
                open_intents,
            );
        };
        let namespace = CoordinatedCommitNamespace::try_new(
            identity.clone(),
            deployment_id.to_owned(),
            sink.name.clone(),
        )
        .map_err(|error| DbError::Checkpoint(error.to_string()))?;
        let entries = self
            .load_external_sink_abort_entries(
                sink,
                attempt,
                participant_ids,
                manifests,
                open_intents,
                deadline,
            )
            .await?;
        if entries.is_empty() {
            return Ok(());
        }
        if sink
            .abort_cleaner_retired
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(DbError::Checkpoint(format!(
                "sink '{}' abort cleaner was retired after an ambiguous recovery operation",
                sink.name
            )));
        }
        let batch = CoordinatedAbortBatch {
            namespace,
            fencing_token,
            target: attempt,
            entries,
        };
        batch.validate_shape().map_err(|error| {
            DbError::Checkpoint(format!("sink '{}' abort cleanup batch: {error}", sink.name))
        })?;
        let mut cleanup = std::pin::pin!(cleaner.cleanup_aborted(
            batch,
            laminar_connectors::connector::CoordinatedCommitContext::new(deadline),
        ));
        #[cfg(feature = "cluster")]
        let result = if let Some(controller) = self.cluster_controller.as_ref() {
            tokio::select! {
                biased;
                () = controller.wait_for_process_lease_loss() => {
                    sink.abort_cleaner_retired
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(DbError::Checkpoint(format!(
                        "sink '{}' lost process authority during aborted artifact cleanup",
                        sink.name
                    )));
                }
                result = tokio::time::timeout_at(deadline, cleanup.as_mut()) => result,
            }
        } else {
            tokio::time::timeout_at(deadline, cleanup.as_mut()).await
        };
        #[cfg(not(feature = "cluster"))]
        let result = tokio::time::timeout_at(deadline, cleanup.as_mut()).await;

        match result {
            Err(_) => {
                sink.abort_cleaner_retired
                    .store(true, std::sync::atomic::Ordering::Release);
                Err(DbError::Checkpoint(format!(
                    "sink '{}' aborted artifact cleanup exceeded its recovery deadline",
                    sink.name
                )))
            }
            Ok(Err(error)) => {
                if error.is_outcome_unknown() {
                    sink.abort_cleaner_retired
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                Err(DbError::Checkpoint(format!(
                    "sink '{}' aborted artifact cleanup failed: {error}",
                    sink.name
                )))
            }
            Ok(Ok(())) => Ok(()),
        }
    }

    pub(super) async fn load_external_sink_abort_entries(
        &self,
        sink: &RegisteredSink,
        attempt: CheckpointAttempt,
        participant_ids: &[u64],
        manifests: &[&CheckpointManifest],
        open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<CoordinatedAbortEntry>, DbError> {
        let manifests = abort_roster(participant_ids, manifests, open_intents)?;
        validate_abort_payload_bounds(&sink.name, participant_ids, &manifests, open_intents)?;
        let mut pending = participant_ids.iter().copied();
        let mut active = FuturesOrdered::new();
        for participant_id in pending
            .by_ref()
            .take(MAX_EXTERNAL_SINK_DESCRIPTOR_READ_CONCURRENCY)
        {
            active.push_back(load_external_sink_abort_entry(
                self.store.as_ref(),
                &sink.name,
                attempt,
                participant_id,
                manifests.get(&participant_id).copied(),
                open_intents,
                deadline,
            ));
        }
        let mut entries = Vec::with_capacity(participant_ids.len());
        while let Some(entry) = active.next().await {
            if let Some(entry) = entry? {
                entries.push(entry);
            }
            if let Some(participant_id) = pending.next() {
                active.push_back(load_external_sink_abort_entry(
                    self.store.as_ref(),
                    &sink.name,
                    attempt,
                    participant_id,
                    manifests.get(&participant_id).copied(),
                    open_intents,
                    deadline,
                ));
            }
        }
        Ok(entries)
    }

    /// Publish `attempt` in the commit namespace of `identity`, the pipeline that committed it.
    /// A topology migration's target recovering the parent's cut publishes it under the parent,
    /// for the sinks the cut prepared: one the migration added has nothing in it.
    pub(super) async fn commit_external_sinks_until(
        &self,
        identity: &PipelineIdentity,
        attempt: CheckpointAttempt,
        manifests: &[&CheckpointManifest],
        fencing_token: u64,
        predecessor: Option<&CommittedCheckpointRef>,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        if !self.has_checkpoint_committable_sinks() {
            return Ok(());
        }
        if fencing_token == 0 {
            return Err(DbError::Checkpoint(
                "external checkpoint publication requires a nonzero fencing token".into(),
            ));
        }
        let is_own_cut = *identity == self.expected_pipeline_identity()?;
        let deployment_id = self.expected_deployment_id()?.to_owned();
        let mut pending = self.sinks.iter().filter(|sink| {
            sink.handle.checkpoint_committable()
                && (is_own_cut || is_sink_prepared(manifests, &sink.name))
        });
        let mut active = FuturesOrdered::new();
        for sink in pending.by_ref().take(MAX_EXTERNAL_SINK_COMMIT_CONCURRENCY) {
            active.push_back(self.commit_external_sink_until(
                sink,
                attempt,
                manifests,
                fencing_token,
                predecessor,
                identity,
                &deployment_id,
                deadline,
            ));
        }
        let mut first_error = None;
        while let Some(result) = active.next().await {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
            if let Some(sink) = pending.next() {
                active.push_back(self.commit_external_sink_until(
                    sink,
                    attempt,
                    manifests,
                    fencing_token,
                    predecessor,
                    identity,
                    &deployment_id,
                    deadline,
                ));
            }
        }

        // RECOVERY: durable Commit cannot be rolled back. Attempt and drain every sink even after
        // one failure; ordered completion preserves the registration-order first error.
        first_error.map_or(Ok(()), Err)
    }

    #[allow(clippy::too_many_arguments)] // Protocol authority stays explicit at the I/O boundary.
    async fn commit_external_sink_until(
        &self,
        sink: &RegisteredSink,
        attempt: CheckpointAttempt,
        manifests: &[&CheckpointManifest],
        fencing_token: u64,
        predecessor: Option<&CommittedCheckpointRef>,
        identity: &PipelineIdentity,
        deployment_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let namespace = CoordinatedCommitNamespace::try_new(
            identity.clone(),
            deployment_id.to_owned(),
            sink.name.clone(),
        )
        .map_err(|error| DbError::Checkpoint(error.to_string()))?;
        let expected_predecessor = match self
            .external_publication_until(
                sink,
                &namespace,
                attempt,
                fencing_token,
                predecessor,
                deadline,
            )
            .await?
        {
            ExternalPublication::Published => return Ok(()),
            ExternalPublication::After(cursor) => cursor,
        };

        let entries = self
            .load_external_sink_entries(sink, attempt, manifests, deadline)
            .await?;
        let batch = CoordinatedCommitBatch {
            namespace,
            expected_predecessor,
            fencing_token,
            target: attempt,
            entries,
        };
        #[cfg(all(debug_assertions, feature = "cluster"))]
        let has_payload = batch.entries.iter().any(|entry| entry.payload.is_some());
        batch.validate_shape().map_err(|error| {
            DbError::Checkpoint(format!("sink '{}' commit batch: {error}", sink.name))
        })?;
        #[cfg(all(debug_assertions, feature = "cluster"))]
        if has_payload {
            let gate = format!("before:{}", sink.name);
            external_sink_commit_gate(&gate, &sink.name, attempt, fencing_token).await;
        }
        tokio::time::timeout_at(deadline, sink.handle.commit_aggregated(batch))
            .await
            .map_err(|_| {
                DbError::Checkpoint(format!("sink '{}' external commit timed out", sink.name))
            })?
            .map_err(|error| {
                DbError::Checkpoint(format!(
                    "sink '{}' external commit failed: {error}",
                    sink.name
                ))
            })?;
        #[cfg(all(debug_assertions, feature = "cluster"))]
        if has_payload {
            external_sink_commit_gate(&sink.name, &sink.name, attempt, fencing_token).await;
        }
        Ok(())
    }

    /// Refuse to commit a cut that no designated committer could publish. Publication checks the
    /// same bounds, but only after the durable Commit, where recovery can only re-drive the same
    /// batch.
    pub(super) fn validate_external_sink_publication(
        &self,
        manifests: &[&CheckpointManifest],
    ) -> Result<(), DbError> {
        for sink in self
            .sinks
            .iter()
            .filter(|sink| sink.handle.checkpoint_committable())
        {
            validated_external_sink_descriptors(&sink.name, manifests)?;
        }
        Ok(())
    }

    async fn load_external_sink_entries(
        &self,
        sink: &RegisteredSink,
        attempt: CheckpointAttempt,
        manifests: &[&CheckpointManifest],
        deadline: tokio::time::Instant,
    ) -> Result<Vec<CoordinatedCommitPayload>, DbError> {
        let descriptors = validated_external_sink_descriptors(&sink.name, manifests)?;
        let mut pending = descriptors.into_iter();
        let mut active = FuturesOrdered::new();
        for (manifest, descriptor) in pending
            .by_ref()
            .take(MAX_EXTERNAL_SINK_DESCRIPTOR_READ_CONCURRENCY)
        {
            active.push_back(load_external_sink_entry(
                self.store.as_ref(),
                &sink.name,
                attempt,
                manifest,
                descriptor,
                deadline,
            ));
        }
        let mut entries = Vec::with_capacity(manifests.len());
        while let Some(entry) = active.next().await {
            entries.push(entry?);
            if let Some((manifest, descriptor)) = pending.next() {
                active.push_back(load_external_sink_entry(
                    self.store.as_ref(),
                    &sink.name,
                    attempt,
                    manifest,
                    descriptor,
                    deadline,
                ));
            }
        }
        entries.sort_unstable_by_key(|entry| entry.participant_id);
        Ok(entries)
    }
}

/// Index the aborted participants' manifests, checking the roster is canonical and that the
/// manifests and open-participant evidence cover exactly that roster.
fn abort_roster<'a>(
    participant_ids: &[u64],
    manifests: &[&'a CheckpointManifest],
    open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
) -> Result<std::collections::BTreeMap<u64, &'a CheckpointManifest>, DbError> {
    if participant_ids.is_empty()
        || participant_ids.len() > MAX_COORDINATED_COMMIT_BATCH_ENTRIES
        || participant_ids.contains(&0)
        || !participant_ids.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(DbError::Checkpoint(
            "aborted sink cleanup participant roster is not canonical".into(),
        ));
    }
    let indexed = manifests
        .iter()
        .map(|manifest| (manifest.participant_id, *manifest))
        .collect::<std::collections::BTreeMap<_, _>>();
    if indexed.len() != manifests.len()
        || indexed
            .keys()
            .any(|participant| participant_ids.binary_search(participant).is_err())
        || !open_intents
            .keys()
            .copied()
            .eq(participant_ids.iter().copied())
    {
        return Err(DbError::Checkpoint(
            "aborted sink cleanup evidence does not match the participant roster".into(),
        ));
    }
    Ok(indexed)
}

/// A sink without a detached cleaner has nothing to release unless a participant durably recorded
/// cleanup evidence for it. Decided from manifest metadata alone: no descriptor is read or bounded,
/// so an attempt aborted because its descriptors were too large to publish still settles.
fn reject_abort_evidence_without_cleaner(
    sink_name: &str,
    participant_ids: &[u64],
    manifests: &[&CheckpointManifest],
    open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
) -> Result<(), DbError> {
    let manifests = abort_roster(participant_ids, manifests, open_intents)?;
    for participant_id in participant_ids {
        let has_evidence = if let Some(manifest) = manifests.get(participant_id) {
            find_prepared_sink_descriptor(manifest, sink_name)?;
            find_prepared_sink_artifact_intent(manifest, sink_name)
                .is_some_and(|intent| intent.payload.is_some())
        } else {
            open_sink_artifact_intent(*participant_id, open_intents, sink_name)?
                .is_some_and(|intent| intent.payload.is_some())
        };
        if has_evidence {
            return Err(DbError::Checkpoint(format!(
                "[LDB-CHECKPOINT-ABORT-CLEANER-MISSING] sink '{sink_name}' persisted abort-cleanup evidence but exposed no detached cleaner"
            )));
        }
    }
    Ok(())
}

/// The artifact intent an open (never prepared) participant recorded for `sink_name`; `None` when
/// it recorded no intents at all.
fn open_sink_artifact_intent<'a>(
    participant_id: u64,
    open_intents: &'a std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
    sink_name: &str,
) -> Result<Option<&'a CheckpointSinkArtifactIntent>, DbError> {
    let protocol = open_intents.get(&participant_id).ok_or_else(|| {
        DbError::Checkpoint(format!(
            "aborted participant {participant_id} has no sealed artifact state"
        ))
    })?;
    let intents = protocol.as_ref().ok_or_else(|| {
        DbError::Checkpoint(format!(
            "[LDB-CHECKPOINT-LEGACY-SINK-INTENT] aborted participant {participant_id} predates durable sink artifact admission"
        ))
    })?;
    if intents.is_empty() {
        return Ok(None);
    }
    intents
        .binary_search_by(|intent| intent.sink_name.as_str().cmp(sink_name))
        .ok()
        .map(|index| Some(&intents[index]))
        .ok_or_else(|| {
            DbError::Checkpoint(format!(
                "aborted participant {participant_id} has no artifact intent for sink '{sink_name}'"
            ))
        })
}

fn validate_abort_payload_bounds(
    sink_name: &str,
    participant_ids: &[u64],
    manifests: &std::collections::BTreeMap<u64, &CheckpointManifest>,
    open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
) -> Result<(), DbError> {
    let per_entry_limit = u64::try_from(MAX_COORDINATED_COMMIT_PAYLOAD_BYTES)
        .map_err(|_| DbError::Checkpoint("external sink payload limit exceeds u64".into()))?;
    let aggregate_limit = u64::try_from(MAX_COORDINATED_COMMIT_BATCH_BYTES)
        .map_err(|_| DbError::Checkpoint("external sink aggregate limit exceeds u64".into()))?;
    let mut aggregate = 0_u64;
    for participant_id in participant_ids {
        let lengths = if let Some(manifest) = manifests.get(participant_id) {
            let descriptor = find_prepared_sink_descriptor(manifest, sink_name)?;
            let intent = find_prepared_sink_artifact_intent(manifest, sink_name);
            [
                descriptor.payload.map(|range| range.length),
                intent.and_then(|intent| intent.payload.map(|range| range.length)),
            ]
        } else {
            let intent_length =
                open_sink_artifact_intent(*participant_id, open_intents, sink_name)?
                    .and_then(|intent| intent.payload.as_ref())
                    .map(|payload| {
                        u64::try_from(payload.len()).map_err(|_| {
                            DbError::Checkpoint("external sink payload length exceeds u64".into())
                        })
                    })
                    .transpose()?;
            [None, intent_length]
        };
        for length in lengths.into_iter().flatten() {
            if length > per_entry_limit {
                return Err(DbError::Checkpoint(format!(
                    "sink '{sink_name}' participant {participant_id} abort payload exceeds {MAX_COORDINATED_COMMIT_PAYLOAD_BYTES} bytes"
                )));
            }
            aggregate = aggregate
                .checked_add(length)
                .ok_or_else(|| DbError::Checkpoint("external sink payload byte overflow".into()))?;
            if aggregate > aggregate_limit {
                return Err(DbError::Checkpoint(format!(
                    "sink '{sink_name}' abort payloads exceed {MAX_COORDINATED_COMMIT_BATCH_BYTES} aggregate bytes"
                )));
            }
        }
    }
    Ok(())
}

async fn load_external_sink_abort_entry(
    store: &dyn CheckpointStore,
    sink_name: &str,
    attempt: CheckpointAttempt,
    participant_id: u64,
    manifest: Option<&CheckpointManifest>,
    open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
    deadline: tokio::time::Instant,
) -> Result<Option<CoordinatedAbortEntry>, DbError> {
    let Some(manifest) = manifest else {
        return Ok(
            open_sink_artifact_intent(participant_id, open_intents, sink_name)?.map(|intent| {
                CoordinatedAbortEntry {
                    attempt,
                    participant_id,
                    descriptor: CoordinatedAbortDescriptor::Open,
                    artifact_intent: intent.payload.clone(),
                }
            }),
        );
    };
    let descriptor = find_prepared_sink_descriptor(manifest, sink_name)?;
    let intent = find_prepared_sink_artifact_intent(manifest, sink_name);
    let descriptor_payload = tokio::time::timeout_at(
        deadline,
        store.load_prepared_sink_descriptor(manifest, descriptor),
    )
    .await
    .map_err(|_| {
        DbError::Checkpoint(format!(
            "sink '{sink_name}' descriptor read timed out for participant {participant_id}"
        ))
    })?
    .map_err(DbError::from)?
    .map(|bytes| bytes.to_vec());
    let artifact_intent = match intent {
        Some(intent) => {
            tokio::time::timeout_at(deadline, store.load_sink_artifact_intent(manifest, intent))
                .await
                .map_err(|_| {
                    DbError::Checkpoint(format!(
                "sink '{sink_name}' artifact intent read timed out for participant {participant_id}"
            ))
                })?
                .map_err(DbError::from)?
                .map(|bytes| bytes.to_vec())
        }
        None => None,
    };
    Ok(Some(CoordinatedAbortEntry {
        attempt,
        participant_id,
        descriptor: CoordinatedAbortDescriptor::Prepared(descriptor_payload),
        artifact_intent,
    }))
}

/// Whether every participant of a cut prepared a descriptor for `sink`.
fn is_sink_prepared(manifests: &[&CheckpointManifest], sink: &str) -> bool {
    manifests
        .iter()
        .all(|manifest| find_prepared_sink_descriptor(manifest, sink).is_ok())
}

/// Whether an aborted attempt recorded `sink`: every prepared participant has its descriptor and
/// every open one its artifact intent, or no intent at all.
fn is_sink_recorded(
    manifests: &[&CheckpointManifest],
    open_intents: &std::collections::BTreeMap<u64, Option<Vec<CheckpointSinkArtifactIntent>>>,
    sink: &str,
) -> bool {
    is_sink_prepared(manifests, sink)
        && open_intents.values().flatten().all(|intents| {
            intents.is_empty()
                || intents
                    .binary_search_by(|intent| intent.sink_name.as_str().cmp(sink))
                    .is_ok()
        })
}

fn find_prepared_sink_descriptor<'a>(
    manifest: &'a CheckpointManifest,
    sink_name: &str,
) -> Result<&'a PreparedSinkDescriptor, DbError> {
    manifest
        .prepared_sinks
        .binary_search_by(|descriptor| descriptor.sink_name.as_str().cmp(sink_name))
        .ok()
        .map(|index| &manifest.prepared_sinks[index])
        .ok_or_else(|| {
            DbError::Checkpoint(format!(
                "participant {} has no prepared descriptor for sink '{sink_name}'",
                manifest.participant_id
            ))
        })
}

fn find_prepared_sink_artifact_intent<'a>(
    manifest: &'a CheckpointManifest,
    sink_name: &str,
) -> Option<&'a PreparedSinkArtifactIntent> {
    manifest
        .sink_artifact_intents
        .binary_search_by(|intent| intent.sink_name.as_str().cmp(sink_name))
        .ok()
        .map(|index| &manifest.sink_artifact_intents[index])
}

async fn load_external_sink_entry(
    store: &dyn CheckpointStore,
    sink_name: &str,
    attempt: CheckpointAttempt,
    manifest: &CheckpointManifest,
    descriptor: &PreparedSinkDescriptor,
    deadline: tokio::time::Instant,
) -> Result<CoordinatedCommitPayload, DbError> {
    let payload = tokio::time::timeout_at(
        deadline,
        store.load_prepared_sink_descriptor(manifest, descriptor),
    )
    .await
    .map_err(|_| {
        DbError::Checkpoint(format!(
            "sink '{sink_name}' descriptor read timed out for participant {}",
            manifest.participant_id
        ))
    })?
    .map_err(DbError::from)?
    .map(|bytes| bytes.to_vec());
    Ok(CoordinatedCommitPayload {
        attempt,
        participant_id: manifest.participant_id,
        payload,
    })
}

pub(super) fn validated_external_sink_descriptors<'a>(
    sink_name: &str,
    manifests: &[&'a CheckpointManifest],
) -> Result<
    Vec<(
        &'a CheckpointManifest,
        &'a laminar_core::checkpoint::PreparedSinkDescriptor,
    )>,
    DbError,
> {
    if manifests.is_empty() || manifests.len() > MAX_COORDINATED_COMMIT_BATCH_ENTRIES {
        return Err(DbError::Checkpoint(format!(
            "sink '{sink_name}' participant count must be in 1..={MAX_COORDINATED_COMMIT_BATCH_ENTRIES}"
        )));
    }
    let per_entry_limit = u64::try_from(MAX_COORDINATED_COMMIT_PAYLOAD_BYTES)
        .map_err(|_| DbError::Checkpoint("external sink payload limit exceeds u64".into()))?;
    let aggregate_limit = u64::try_from(MAX_COORDINATED_COMMIT_BATCH_BYTES)
        .map_err(|_| DbError::Checkpoint("external sink aggregate limit exceeds u64".into()))?;
    let mut aggregate_bytes = 0_u64;
    let mut descriptors = Vec::with_capacity(manifests.len());
    for &manifest in manifests {
        let descriptor = manifest
            .prepared_sinks
            .binary_search_by(|descriptor| descriptor.sink_name.as_str().cmp(sink_name))
            .ok()
            .map(|index| &manifest.prepared_sinks[index])
            .ok_or_else(|| {
                DbError::Checkpoint(format!(
                    "participant {} has no prepared descriptor for sink '{sink_name}'",
                    manifest.participant_id
                ))
            })?;
        if let Some(payload) = descriptor.payload {
            if payload.length > per_entry_limit {
                return Err(DbError::Checkpoint(format!(
                    "sink '{sink_name}' participant {} descriptor exceeds {MAX_COORDINATED_COMMIT_PAYLOAD_BYTES} bytes",
                    manifest.participant_id
                )));
            }
            aggregate_bytes = aggregate_bytes
                .checked_add(payload.length)
                .ok_or_else(|| DbError::Checkpoint("external sink payload byte overflow".into()))?;
            if aggregate_bytes > aggregate_limit {
                return Err(DbError::Checkpoint(format!(
                    "sink '{sink_name}' descriptors from {} participants exceed \
                     {MAX_COORDINATED_COMMIT_BATCH_BYTES} aggregate bytes; checkpoint more often or \
                     lower the sink's per-epoch output bound",
                    manifests.len()
                )));
            }
        }
        descriptors.push((manifest, descriptor));
    }
    Ok(descriptors)
}
