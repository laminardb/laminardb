//! The committer of an exactly-once sink. It publishes the writes of a committed checkpoint in
//! `MongoDB` transactions that also advance the sink's commit marker.
//!
//! Only the writer whose session the marker names can publish: each transaction replaces the
//! marker first, on the condition that it is unchanged. A successor ends the session of the writer
//! it replaces, which frees what an abandoned transaction still holds, before it takes the marker.

use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use mongodb::bson::{doc, Bson, Uuid};
use mongodb::error::{ErrorKind, TRANSIENT_TRANSACTION_ERROR, UNKNOWN_TRANSACTION_COMMIT_RESULT};
use mongodb::options::{ReadConcern, ReadPreference, ReturnDocument, SelectionCriteria};
use mongodb::results::{CollectionSpecification, CollectionType};
use mongodb::{Client, ClientSession, Collection, Namespace};
use tokio::time::Instant;
use tracing::warn;

use super::bulk::{await_mongo_sink_operation, MongoOperationOutcome};
use super::commit_marker::CommitMarker;
use super::exactly_once::ExactlyOnce;
use super::staged_epoch::StagedWrites;
use super::{MongoDbSink, MongoDbSinkMetrics};
use crate::connector::{
    CoordinatedCommitBatch, CoordinatedCommitContext, CoordinatedCommitCursor,
    CoordinatedCommitNamespace, CoordinatedCommitter,
};
use crate::error::ConnectorError;
use crate::mongodb::schema_metadata::collection_entry;
use crate::retry::Backoff;

/// BSON tried in one transaction. A server refuses less when its cache is small.
const MAX_TRANSACTION_BYTES: usize = 16 * 1024 * 1024;
/// Writes sent in one command. It bounds the memory that decoded small writes take.
const MAX_BULK_WRITES: usize = 10_000;
const TRANSACTION_TOO_LARGE_FOR_CACHE_CODE: i32 = 388;
const MARKER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_BACKOFF: Backoff =
    Backoff::new(Duration::from_millis(50), Duration::from_secs(1), 0.25);

impl MongoDbSink {
    /// What an open exactly-once sink publishes with, and its commit markers.
    fn committing(&self) -> Result<(&ExactlyOnce, Collection<CommitMarker>), ConnectorError> {
        let (Some(exactly_once), Some(client)) = (&self.exactly_once, &self.client) else {
            return Err(ConnectorError::InvalidState {
                expected: "an open exactly-once MongoDB sink".into(),
                actual: self.state.to_string(),
            });
        };
        let database = client.database(&self.config.database);
        let commits = database.collection(&exactly_once.commit_collection);
        Ok((exactly_once, commits))
    }

    /// The collection whose identity every checkpoint of this sink was checked against.
    fn bound_collection_uuid(&self) -> Result<Uuid, ConnectorError> {
        self.binding
            .as_ref()
            .and_then(|binding| binding.value.as_ref())
            .and_then(|native| native.identity.get("collection_uuid"))
            .and_then(|uuid| Uuid::parse_str(uuid).ok())
            .ok_or_else(|| {
                ConnectorError::Internal("open MongoDB sink has no bound collection UUID".into())
            })
    }
}

#[async_trait]
impl CoordinatedCommitter for MongoDbSink {
    async fn commit_aggregated(
        &self,
        batch: CoordinatedCommitBatch,
        context: CoordinatedCommitContext,
    ) -> Result<(), ConnectorError> {
        batch.validate_shape().map_err(|error| {
            ConnectorError::TransactionError(format!("MongoDB commit batch is invalid: {error}"))
        })?;
        let (exactly_once, commits) = self.committing()?;
        let deadline = context.deadline();
        let checkpoint_id = batch.target.checkpoint_id;
        let publisher = exactly_once.publisher.lock().take();
        let publisher = publisher.filter(|publisher| publisher.precedes(&batch));
        let target = Namespace::new(&self.config.database, &self.config.collection);
        let bound_uuid = self.bound_collection_uuid()?;
        let metrics = self.metrics.clone();
        let publication = async move {
            let mut publisher = match publisher {
                Some(publisher) => publisher,
                None => {
                    Publisher::take_over(commits, target, bound_uuid, metrics, &batch, deadline)
                        .await?
                }
            };
            publisher.publish(&batch, deadline).await?;
            Ok(publisher)
        };
        let unresolved = |detail: String| {
            ConnectorError::outcome_unknown(
                format!(
                    "MongoDB publication of checkpoint {checkpoint_id} {detail}; the commit \
                     marker decides it"
                ),
                true,
            )
        };
        let error =
            match await_mongo_sink_operation(&self.task_owner, deadline, publication).await? {
                MongoOperationOutcome::Completed(Ok(publisher)) => {
                    *exactly_once.publisher.lock() = Some(publisher);
                    return Ok(());
                }
                MongoOperationOutcome::Completed(Err(error)) => error,
                MongoOperationOutcome::Deadline => unresolved("exceeded its deadline".into()),
                MongoOperationOutcome::TaskFailed(error) => unresolved(format!("stopped: {error}")),
            };
        self.metrics.record_error();
        Err(error)
    }

    async fn committed_cursor(
        &self,
        namespace: &CoordinatedCommitNamespace,
    ) -> Result<Option<CoordinatedCommitCursor>, ConnectorError> {
        namespace.validate()?;
        let (_, commits) = self.committing()?;
        let marker = read_marker(&commits, &namespace.external_key()).await?;
        Ok(marker.and_then(|marker| marker.committed))
    }
}

/// The writer that a namespace's marker names.
pub(super) struct Publisher {
    session: ClientSession,
    commits: Collection<CommitMarker>,
    marker: CommitMarker,
    target: Namespace,
    metrics: MongoDbSinkMetrics,
}

impl Publisher {
    /// Become the namespace's writer.
    async fn take_over(
        commits: Collection<CommitMarker>,
        target: Namespace,
        bound_uuid: Uuid,
        metrics: MongoDbSinkMetrics,
        batch: &CoordinatedCommitBatch,
        deadline: Instant,
    ) -> Result<Self, ConnectorError> {
        let session = commits
            .client()
            .start_session()
            .await
            .map_err(|error| marker_error("start a session", &error))?;
        let session_id = match session.id().get("id") {
            Some(Bson::Binary(id)) => id.to_uuid().ok(),
            _ => None,
        }
        .ok_or_else(|| ConnectorError::Internal("MongoDB session id is not a UUID".into()))?;
        let marker = match read_marker(&commits, &batch.namespace.external_key()).await? {
            None => create_marker(&commits, &target, bound_uuid, session_id, batch).await?,
            Some(found) => {
                claim_marker(&commits, &target, found, session_id, batch, deadline).await?
            }
        };
        Ok(Self {
            session,
            commits,
            marker,
            target,
            metrics,
        })
    }

    /// Whether `batch` follows what this writer knows to be published. If not, another writer has
    /// published since.
    fn precedes(&self, batch: &CoordinatedCommitBatch) -> bool {
        self.marker.namespace_key == batch.namespace.external_key()
            && batch
                .validate_observed_cursor(self.marker.committed)
                .is_ok()
    }

    /// Publish what the marker does not cover yet of `batch`.
    async fn publish(
        &mut self,
        batch: &CoordinatedCommitBatch,
        deadline: Instant,
    ) -> Result<(), ConnectorError> {
        let committed = self.marker.committed;
        check_cursor(batch, committed, &self.commits)?;
        let after = committed.map_or(0, |cursor| cursor.checkpoint_id);
        if after >= batch.target.checkpoint_id {
            return Ok(());
        }
        let mut staged = StagedWrites::new(self.target.clone());
        for entry in &batch.entries {
            let is_published = entry.attempt.checkpoint_id <= after;
            if let (false, Some(descriptor)) = (is_published, &entry.payload) {
                staged.append(descriptor)?;
            }
        }
        let mut published = self.marker.published_writes(batch, staged.len())?;
        let mut transaction_bytes = MAX_TRANSACTION_BYTES;
        let mut attempt = 0;
        loop {
            remaining(deadline)?;
            let writes = staged.fitting(published, transaction_bytes);
            let advanced = self.marker.advanced(batch, writes.end, staged.len());
            let failure = match self
                .transact(&mut staged, writes.clone(), &advanced, deadline)
                .await
            {
                Ok(()) => {
                    self.record(&staged, writes.clone());
                    self.marker = advanced;
                    published = writes.end;
                    if published == staged.len() {
                        return Ok(());
                    }
                    continue;
                }
                Err(failure) => failure,
            };
            // The transaction is over or its session is; either way the next one starts anew.
            let _ = self.session.abort_transaction().await;
            let delay = RETRY_BACKOFF.delay(attempt);
            match failure {
                TransactionFailure::TooLarge(_) if writes.len() > 1 => {
                    transaction_bytes = staged.bytes(writes) / 2;
                }
                TransactionFailure::Transient(_) if Instant::now() + delay < deadline => {
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
                failure => return Err(failure.into_error(batch.target.checkpoint_id, &mut staged)),
            }
        }
    }

    /// Commit `writes` and the `advanced` marker in one transaction.
    async fn transact(
        &mut self,
        staged: &mut StagedWrites<'_>,
        writes: Range<usize>,
        advanced: &CommitMarker,
        deadline: Instant,
    ) -> Result<(), TransactionFailure> {
        self.session
            .start_transaction()
            .read_concern(ReadConcern::snapshot())
            .selection_criteria(primary())
            .await?;
        // First, so that the transaction's snapshot is taken with the marker held.
        let replacement = self
            .commits
            .replace_one(self.marker.unchanged()?, advanced)
            .session(&mut self.session)
            .await?;
        if replacement.matched_count == 0 {
            return Err(replaced(&self.commits).into());
        }
        self.require_same_target().await?;
        for first in writes.clone().step_by(MAX_BULK_WRITES) {
            let sent = first..writes.end.min(first + MAX_BULK_WRITES);
            self.commits
                .client()
                .bulk_write(staged.models(sent)?)
                .ordered(true)
                .session(&mut self.session)
                .await
                .map_err(|error| TransactionFailure::from(error).after(first))?;
        }
        self.commit(deadline).await
    }

    /// Refuse a target that is not the collection the marker counts. One that is replaced after
    /// this check fails the transaction's writes, because its snapshot is older.
    async fn require_same_target(&self) -> Result<(), TransactionFailure> {
        let found = match target_uuid(self.commits.client(), &self.target).await {
            Err(ConnectorError::ConnectionFailed(detail)) => {
                return Err(TransactionFailure::Transient(detail))
            }
            found => found?,
        };
        if self.marker.target_uuid == found {
            return Ok(());
        }
        Err(replaced_target(&self.target).into())
    }

    /// Commit, asking again while the outcome is unknown.
    async fn commit(&mut self, deadline: Instant) -> Result<(), TransactionFailure> {
        let mut attempt = 0;
        while let Err(error) = self.session.commit_transaction().await {
            if !error.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT) {
                return Err(error.into());
            }
            let delay = RETRY_BACKOFF.delay(attempt);
            if Instant::now() + delay >= deadline {
                return Err(ConnectorError::outcome_unknown(
                    format!("MongoDB transaction commit: {error}; the commit marker decides it"),
                    true,
                )
                .into());
            }
            tokio::time::sleep(delay).await;
            attempt += 1;
        }
        Ok(())
    }

    fn record(&self, staged: &StagedWrites<'_>, writes: Range<usize>) {
        if writes.is_empty() {
            return;
        }
        staged.counts(writes.clone()).record(&self.metrics);
        self.metrics
            .record_flush(writes.len() as u64, staged.bytes(writes) as u64);
    }
}

/// Why a transaction did not commit.
enum TransactionFailure {
    /// Nothing was applied and the whole transaction can be repeated.
    Transient(String),
    /// The transaction does not fit the server's cache.
    TooLarge(String),
    /// `MongoDB` refused the checkpoint's write at this position.
    Refused {
        position: usize,
        reason: String,
    },
    Final(ConnectorError),
}

impl From<ConnectorError> for TransactionFailure {
    fn from(error: ConnectorError) -> Self {
        Self::Final(error)
    }
}

impl From<mongodb::error::Error> for TransactionFailure {
    fn from(error: mongodb::error::Error) -> Self {
        if error.contains_label(TRANSIENT_TRANSACTION_ERROR) {
            return Self::Transient(error.to_string());
        }
        if server_code(&error) == Some(TRANSACTION_TOO_LARGE_FOR_CACHE_CODE) {
            return Self::TooLarge(error.to_string());
        }
        if let ErrorKind::BulkWrite(bulk) = error.kind.as_ref() {
            // Ordered writes stop at the first refusal.
            if let Some((position, refused)) = bulk.write_errors.iter().next() {
                if refused.code == TRANSACTION_TOO_LARGE_FOR_CACHE_CODE {
                    return Self::TooLarge(refused.message.clone());
                }
                let details = refused.details.as_ref();
                let details = details.map_or(String::new(), |details| format!(": {details}"));
                return Self::Refused {
                    position: *position,
                    reason: format!("{} (code {}){details}", refused.message, refused.code),
                };
            }
        }
        Self::Final(ConnectorError::TransactionError(format!(
            "MongoDB transaction: {error}"
        )))
    }
}

impl TransactionFailure {
    /// The failure of a command behind `preceding` writes of the checkpoint.
    fn after(self, preceding: usize) -> Self {
        match self {
            Self::Refused { position, reason } => Self::Refused {
                position: preceding + position,
                reason,
            },
            other => other,
        }
    }

    fn into_error(self, checkpoint_id: u64, staged: &mut StagedWrites<'_>) -> ConnectorError {
        match self {
            Self::Final(error) => error,
            Self::Transient(detail) => ConnectorError::TransactionError(format!(
                "MongoDB publication of checkpoint {checkpoint_id} kept failing: {detail}"
            )),
            Self::TooLarge(detail) => ConnectorError::TransactionError(format!(
                "MongoDB publication of checkpoint {checkpoint_id}: one write does not fit the \
                 server's cache: {detail}"
            )),
            Self::Refused { position, reason } => ConnectorError::ConfigurationError(format!(
                "MongoDB refused the {} in committed checkpoint {checkpoint_id}: {reason}. The \
                 checkpoint is kept; make the collection accept this write and start the pipeline \
                 again",
                staged.describe(position)
            )),
        }
    }
}

/// The code of a refused command, which a bulk write reports as the source of its own error.
fn server_code(error: &mongodb::error::Error) -> Option<i32> {
    use std::error::Error as _;

    if let ErrorKind::Command(command) = error.kind.as_ref() {
        return Some(command.code);
    }
    let source = error.source()?.downcast_ref::<mongodb::error::Error>()?;
    server_code(source)
}

fn remaining(deadline: Instant) -> Result<Duration, ConnectorError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(|| {
            ConnectorError::outcome_unknown(
                "MongoDB publication reached its deadline; the commit marker decides it",
                true,
            )
        })
}

fn primary() -> SelectionCriteria {
    SelectionCriteria::ReadPreference(ReadPreference::Primary)
}

fn marker_error(step: &str, error: &mongodb::error::Error) -> ConnectorError {
    ConnectorError::TransactionError(format!("MongoDB commit marker: {step}: {error}"))
}

/// The marker that is committed now, whatever a deposed primary still believes.
async fn read_marker(
    commits: &Collection<CommitMarker>,
    namespace_key: &str,
) -> Result<Option<CommitMarker>, ConnectorError> {
    commits
        .find_one(doc! { "_id": namespace_key })
        .read_concern(ReadConcern::linearizable())
        .selection_criteria(primary())
        .max_time(MARKER_READ_TIMEOUT)
        .await
        .map_err(|error| marker_error("read", &error))
}

/// The first marker of a namespace, with `session` as its writer. It names the collection that the
/// checkpoint was prepared for, so the transaction refuses one recreated since.
async fn create_marker(
    commits: &Collection<CommitMarker>,
    target: &Namespace,
    bound_uuid: Uuid,
    session: Uuid,
    batch: &CoordinatedCommitBatch,
) -> Result<CommitMarker, ConnectorError> {
    check_cursor(batch, None, commits)?;
    let marker = CommitMarker {
        namespace_key: batch.namespace.external_key(),
        target: target.to_string(),
        target_uuid: bound_uuid,
        session,
        committed: None,
        publishing: None,
    };
    commits
        .insert_one(&marker)
        .await
        .map_err(|error| marker_error("insert", &error))?;
    Ok(marker)
}

/// Make `session` the writer of the `found` marker. The update waits for a transaction that still
/// holds the marker, so what it returns is final: what the replaced writer committed is in it, and
/// nothing more will be.
async fn claim_marker(
    commits: &Collection<CommitMarker>,
    target: &Namespace,
    found: CommitMarker,
    session: Uuid,
    batch: &CoordinatedCommitBatch,
    deadline: Instant,
) -> Result<CommitMarker, ConnectorError> {
    if found.target != target.to_string() {
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB commit marker records output to '{}', but the sink writes '{target}'",
            found.target
        )));
    }
    if found.fencing_token() > batch.fencing_token {
        return Err(ConnectorError::TransactionError(format!(
            "MongoDB commit marker fencing token {} is newer than this committer's token {}; a \
             successor owns the sink",
            found.fencing_token(),
            batch.fencing_token
        )));
    }
    // The driver can hand out the session of this process's last writer again.
    if found.session != session {
        end_session(commits.client(), found.session).await;
    }
    commits
        .find_one_and_update(
            found.held_under(batch.fencing_token)?,
            doc! { "$set": { "session": session } },
        )
        .return_document(ReturnDocument::After)
        .max_time(remaining(deadline)?)
        .await
        .map_err(|error| marker_error("take over", &error))?
        .ok_or_else(|| replaced(commits))
}

fn check_cursor(
    batch: &CoordinatedCommitBatch,
    committed: Option<CoordinatedCommitCursor>,
    commits: &Collection<CommitMarker>,
) -> Result<(), ConnectorError> {
    batch.validate_observed_cursor(committed).map_err(|error| {
        ConnectorError::TransactionError(format!(
            "MongoDB commit marker '{}' of '{}': {error}",
            batch.namespace.external_key(),
            commits.namespace()
        ))
    })
}

fn replaced(commits: &Collection<CommitMarker>) -> ConnectorError {
    ConnectorError::TransactionError(format!(
        "another writer took this sink's marker in '{}'; the next attempt continues from what it \
         published",
        commits.namespace()
    ))
}

async fn target_uuid(client: &Client, target: &Namespace) -> Result<Uuid, ConnectorError> {
    collection_entry::<CollectionSpecification>(&client.database(&target.db), &target.coll)
        .await?
        .filter(|spec| spec.collection_type == CollectionType::Collection)
        .and_then(|spec| spec.info.uuid?.to_uuid().ok())
        .ok_or_else(|| replaced_target(target))
}

fn replaced_target(target: &Namespace) -> ConnectorError {
    ConnectorError::SchemaMismatch(format!(
        "MongoDB collection '{target}' was dropped, recreated or resharded while this sink used \
         it, so earlier rows may be missing; start a new pipeline with a new checkpoint location \
         and an empty collection"
    ))
}

/// End the session of the writer that is being replaced. This only shortens the wait for its open
/// transaction: without the right to do it, the server aborts the transaction in about a minute.
async fn end_session(client: &Client, session: Uuid) {
    let command = doc! { "killSessions": [{ "id": session }] };
    if let Err(error) = client.database("admin").run_command(command).await {
        warn!(%error, "cannot end the replaced MongoDB writer's session");
    }
}
