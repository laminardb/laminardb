//! Exactly-once epoch staging: the writes of an epoch as encoded BSON, and the descriptor that
//! carries them through the checkpoint to the committer.
//!
//! The descriptor's body holds the target namespace and the write count, then per write its kind
//! and BSON documents: the document to insert, a filter and its replacement or update, or a filter.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use mongodb::bson::{oid::ObjectId, Document};
use mongodb::options::{
    DeleteOneModel, InsertOneModel, ReplaceOneModel, UpdateModifications, UpdateOneModel,
    WriteModel,
};
use mongodb::Namespace;

use super::bulk::BulkCounts;
use crate::connector::staged_output::{StagedOutputFormat, StagedOutputReader, MAX_EPOCH_BYTES};
use crate::error::ConnectorError;

const MAGIC: &[u8; 4] = b"LDBM";
const FORMAT_VERSION: u8 = 1;
const FORMAT: StagedOutputFormat = StagedOutputFormat {
    connector: "MongoDB",
    magic: MAGIC,
    version: FORMAT_VERSION,
    // The largest epoch behind the target namespace and the write count.
    max_body_bytes: MAX_EPOCH_BYTES + 2 + u16::MAX as usize + 4,
};
/// Estimated memory of one staged write besides its BSON: its map entries and an upsert's copy of
/// its key.
const STAGED_WRITE_OVERHEAD_BYTES: usize = 128;
/// Longest key shown for a write that `MongoDB` refused.
const MAX_SHOWN_KEY_CHARS: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum WriteKind {
    Insert = 1,
    /// Replaces the matching document or inserts one.
    Replace = 2,
    Update = 3,
    Delete = 4,
}

impl WriteKind {
    fn from_byte(byte: u8) -> Option<Self> {
        [Self::Insert, Self::Replace, Self::Update, Self::Delete]
            .into_iter()
            .find(|kind| *kind as u8 == byte)
    }

    fn document_count(self) -> usize {
        match self {
            Self::Insert | Self::Delete => 1,
            Self::Replace | Self::Update => 2,
        }
    }
}

/// Writes of the open epoch, bounded by `max_bytes`.
#[derive(Debug)]
pub(super) struct StagedEpoch {
    target: Namespace,
    /// Encoded writes by arrival.
    writes: BTreeMap<u64, Vec<u8>>,
    /// Arrival of each key's newest write, for a sink that keeps no other.
    newest_by_key: Option<HashMap<Vec<u8>, u64>>,
    arrivals: u64,
    retained_bytes: usize,
    max_bytes: usize,
}

impl StagedEpoch {
    /// With `newest_per_key`, a write replaces the earlier writes with the same filter.
    pub(super) fn new(target: Namespace, max_bytes: usize, newest_per_key: bool) -> Self {
        Self {
            target,
            writes: BTreeMap::new(),
            newest_by_key: newest_per_key.then(HashMap::new),
            arrivals: 0,
            retained_bytes: 0,
            max_bytes,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.writes.clear();
        if let Some(newest) = &mut self.newest_by_key {
            newest.clear();
        }
        self.retained_bytes = 0;
    }

    /// Stage one write. Fails when the epoch would exceed its bound.
    pub(super) fn push(&mut self, write: WriteModel) -> Result<(), ConnectorError> {
        let encoded = encode_write(write)?;
        let retained = |write: &[u8]| write.len() + STAGED_WRITE_OVERHEAD_BYTES;
        if let Some(newest) = &mut self.newest_by_key {
            let key = &encoded[1..=document_len(&encoded[1..])?];
            let superseded = newest.insert(key.to_vec(), self.arrivals);
            if let Some(write) = superseded.and_then(|arrival| self.writes.remove(&arrival)) {
                self.retained_bytes -= retained(&write);
            }
        }
        self.retained_bytes += retained(&encoded);
        if self.retained_bytes > self.max_bytes {
            return Err(FORMAT.epoch_too_large(self.max_bytes));
        }
        self.writes.insert(self.arrivals, encoded);
        self.arrivals += 1;
        Ok(())
    }

    /// The descriptor of what is staged, if anything is.
    pub(super) fn take_descriptor(&mut self) -> Result<Option<Vec<u8>>, ConnectorError> {
        if self.is_empty() {
            return Ok(None);
        }
        let descriptor = self.encode()?;
        self.clear();
        Ok(Some(descriptor))
    }

    fn encode(&self) -> Result<Vec<u8>, ConnectorError> {
        let mut body = Vec::with_capacity(self.retained_bytes);
        FORMAT.push_text(&mut body, "target", &self.target.to_string())?;
        let count = u32::try_from(self.writes.len())
            .map_err(|_| ConnectorError::WriteError("too many staged MongoDB writes".into()))?;
        body.extend_from_slice(&count.to_le_bytes());
        for write in self.writes.values() {
            body.extend_from_slice(write);
        }
        FORMAT.encode(&body)
    }
}

/// The kind byte and documents of a write. An insert without an `_id` gets one, so publishing the
/// same descriptor again cannot add a second document.
fn encode_write(write: WriteModel) -> Result<Vec<u8>, ConnectorError> {
    let (kind, first, second) = match write {
        WriteModel::InsertOne(insert) if !insert.document.contains_key("_id") => {
            let mut document = Document::new();
            document.insert("_id", ObjectId::new());
            document.extend(insert.document);
            (WriteKind::Insert, document, None)
        }
        WriteModel::InsertOne(insert) => (WriteKind::Insert, insert.document, None),
        WriteModel::ReplaceOne(replace) => (
            WriteKind::Replace,
            replace.filter,
            Some(replace.replacement),
        ),
        WriteModel::UpdateOne(UpdateOneModel {
            filter,
            update: UpdateModifications::Document(update),
            ..
        }) => (WriteKind::Update, filter, Some(update)),
        WriteModel::DeleteOne(delete) => (WriteKind::Delete, delete.filter, None),
        other => {
            return Err(ConnectorError::Internal(format!(
                "MongoDB sink cannot stage {other:?}"
            )))
        }
    };
    let mut encoded = vec![kind as u8];
    for document in std::iter::once(first).chain(second) {
        document.to_writer(&mut encoded).map_err(|error| {
            ConnectorError::WriteError(format!("encode staged MongoDB write: {error}"))
        })?;
    }
    Ok(encoded)
}

/// The length of the BSON document that `bytes` starts with, which it states itself.
fn document_len(bytes: &[u8]) -> Result<usize, ConnectorError> {
    bytes
        .first_chunk()
        .and_then(|len| usize::try_from(i32::from_le_bytes(*len)).ok())
        .ok_or_else(|| FORMAT.invalid("malformed document length"))
}

#[derive(Debug)]
struct StagedWrite {
    kind: WriteKind,
    /// Index of the descriptor body that holds its documents.
    body: usize,
    documents: Range<usize>,
}

/// The writes of one checkpoint read back from its descriptors, in participant order.
#[derive(Debug)]
pub(super) struct StagedWrites {
    target: Namespace,
    bodies: Vec<Vec<u8>>,
    writes: Vec<StagedWrite>,
}

impl StagedWrites {
    pub(super) fn new(target: Namespace) -> Self {
        Self {
            target,
            bodies: Vec::new(),
            writes: Vec::new(),
        }
    }

    /// Append one participant's descriptor.
    pub(super) fn append(&mut self, descriptor: &[u8]) -> Result<(), ConnectorError> {
        let body = FORMAT.decode(descriptor)?;
        let mut reader = FORMAT.reader(&body);
        let staged_target = reader.text("target")?;
        if staged_target != self.target.to_string() {
            return Err(ConnectorError::TransactionError(format!(
                "staged MongoDB output targets '{staged_target}', but the sink writes '{}'",
                self.target
            )));
        }
        let count = u32::from_le_bytes(reader.array()?);
        for _ in 0..count {
            let kind = read_kind(&mut reader)?;
            let start = body.len() - reader.remaining().len();
            for _ in 0..kind.document_count() {
                reader.take(document_len(reader.remaining())?)?;
            }
            self.writes.push(StagedWrite {
                kind,
                body: self.bodies.len(),
                documents: start..body.len() - reader.remaining().len(),
            });
        }
        reader.finish()?;
        self.bodies.push(body);
        Ok(())
    }

    pub(super) fn len(&self) -> usize {
        self.writes.len()
    }

    /// The writes from `first` on that hold at most `max_bytes` of BSON, but at least one if any
    /// is left.
    pub(super) fn fitting(&self, first: usize, max_bytes: usize) -> Range<usize> {
        let mut bytes = 0;
        let fitting = self.writes[first..]
            .iter()
            .take_while(|write| {
                let is_first = bytes == 0;
                bytes += write.documents.len();
                is_first || bytes <= max_bytes
            })
            .count();
        first..first + fitting
    }

    pub(super) fn bytes(&self, writes: Range<usize>) -> usize {
        let writes = &self.writes[writes];
        writes.iter().map(|write| write.documents.len()).sum()
    }

    pub(super) fn counts(&self, writes: Range<usize>) -> BulkCounts {
        let mut counts = BulkCounts::default();
        for write in &self.writes[writes] {
            match write.kind {
                WriteKind::Insert => counts.inserts += 1,
                WriteKind::Replace | WriteKind::Update => counts.upserts += 1,
                WriteKind::Delete => counts.deletes += 1,
            }
        }
        counts
    }

    pub(super) fn models(&self, writes: Range<usize>) -> Result<Vec<WriteModel>, ConnectorError> {
        let writes = &self.writes[writes];
        writes.iter().map(|write| self.model(write)).collect()
    }

    fn model(&self, write: &StagedWrite) -> Result<WriteModel, ConnectorError> {
        let mut documents = &self.bodies[write.body][write.documents.clone()];
        let first = read_document(&mut documents)?;
        let namespace = self.target.clone();
        Ok(match write.kind {
            WriteKind::Insert => WriteModel::InsertOne(
                InsertOneModel::builder()
                    .namespace(namespace)
                    .document(first)
                    .build(),
            ),
            WriteKind::Replace => WriteModel::ReplaceOne(
                ReplaceOneModel::builder()
                    .namespace(namespace)
                    .filter(first)
                    .replacement(read_document(&mut documents)?)
                    .upsert(true)
                    .build(),
            ),
            WriteKind::Update => WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(namespace)
                    .filter(first)
                    .update(read_document(&mut documents)?)
                    .build(),
            ),
            WriteKind::Delete => WriteModel::DeleteOne(
                DeleteOneModel::builder()
                    .namespace(namespace)
                    .filter(first)
                    .build(),
            ),
        })
    }

    /// The key of one write, for an error that names it.
    pub(super) fn describe(&self, index: usize) -> String {
        let Some(write) = self.writes.get(index) else {
            return format!("write {index}");
        };
        let mut documents = &self.bodies[write.body][write.documents.clone()];
        let key = read_document(&mut documents).map(|mut first| match write.kind {
            WriteKind::Insert => {
                let id = first.remove("_id").unwrap_or(mongodb::bson::Bson::Null);
                mongodb::bson::doc! { "_id": id }
            }
            WriteKind::Replace | WriteKind::Update | WriteKind::Delete => first,
        });
        let shown: String = match key {
            Ok(key) => key.to_string().chars().take(MAX_SHOWN_KEY_CHARS).collect(),
            Err(_) => format!("write {index}"),
        };
        match write.kind {
            WriteKind::Insert => format!("insert of {shown}"),
            WriteKind::Replace => format!("upsert of {shown}"),
            WriteKind::Update => format!("update of {shown}"),
            WriteKind::Delete => format!("delete of {shown}"),
        }
    }
}

fn read_kind(reader: &mut StagedOutputReader<'_>) -> Result<WriteKind, ConnectorError> {
    let [kind] = reader.array()?;
    WriteKind::from_byte(kind).ok_or_else(|| FORMAT.invalid("unknown kind of write"))
}

fn read_document(bytes: &mut &[u8]) -> Result<Document, ConnectorError> {
    Document::from_reader(bytes)
        .map_err(|error| FORMAT.invalid(&format!("a document does not decode: {error}")))
}

#[cfg(test)]
mod tests {
    use mongodb::bson::doc;

    use super::*;

    fn target() -> Namespace {
        Namespace::new("app", "out")
    }

    fn insert(document: Document) -> WriteModel {
        let insert = InsertOneModel::builder().namespace(target());
        WriteModel::InsertOne(insert.document(document).build())
    }

    fn upsert(key: i64, version: i64) -> WriteModel {
        let replace = ReplaceOneModel::builder().namespace(target());
        let replace = replace.filter(doc! { "key": key });
        let replacement = doc! { "key": key, "version": version };
        WriteModel::ReplaceOne(replace.replacement(replacement).upsert(true).build())
    }

    fn update(key: i64, version: i64) -> WriteModel {
        let update = UpdateOneModel::builder().namespace(target());
        let update = update.filter(doc! { "key": key });
        WriteModel::UpdateOne(
            update
                .update(doc! { "$set": { "version": version } })
                .build(),
        )
    }

    fn delete(key: i64) -> WriteModel {
        let delete = DeleteOneModel::builder().namespace(target());
        WriteModel::DeleteOne(delete.filter(doc! { "key": key }).build())
    }

    fn stage(newest_per_key: bool, writes: Vec<WriteModel>) -> StagedEpoch {
        let mut epoch = StagedEpoch::new(target(), MAX_EPOCH_BYTES, newest_per_key);
        for write in writes {
            epoch.push(write).unwrap();
        }
        epoch
    }

    fn read_back(epoch: &StagedEpoch) -> StagedWrites {
        let mut writes = StagedWrites::new(target());
        writes.append(&epoch.encode().unwrap()).unwrap();
        writes
    }

    fn assert_writes(staged: &StagedWrites, expected: &[WriteModel]) {
        let models = staged.models(0..staged.len()).unwrap();
        assert_eq!(format!("{models:?}"), format!("{expected:?}"));
    }

    #[test]
    fn writes_of_every_kind_read_back_in_order() {
        let writes = || {
            vec![
                insert(doc! { "_id": 1, "tags": ["a", { "b": 2 }] }),
                upsert(1, 1),
                update(1, 2),
                delete(1),
                upsert(1, 3),
            ]
        };
        let epoch = stage(false, writes());
        let staged = read_back(&epoch);
        assert_writes(&staged, &writes());
        let counts = staged.counts(0..5);
        assert_eq!((counts.inserts, counts.upserts, counts.deletes), (1, 3, 1));
        assert_eq!(staged.describe(0), "insert of { \"_id\": 1 }");
        assert_eq!(staged.describe(3), "delete of { \"key\": 1 }");
    }

    #[test]
    fn an_insert_without_an_id_gets_one_that_every_attempt_repeats() {
        let epoch = stage(
            false,
            vec![insert(doc! { "n": 1 }), insert(doc! { "n": 1 })],
        );
        let ids = |staged: &StagedWrites| {
            let models = staged.models(0..2).unwrap();
            let id = |model: &WriteModel| match model {
                WriteModel::InsertOne(insert) => insert.document.get_object_id("_id").unwrap(),
                other => panic!("{other:?}"),
            };
            [id(&models[0]), id(&models[1])]
        };
        let descriptor = epoch.encode().unwrap();
        let attempt = || {
            let mut staged = StagedWrites::new(target());
            staged.append(&descriptor).unwrap();
            ids(&staged)
        };
        let [first, second] = attempt();
        assert_ne!(first, second);
        assert_eq!(attempt(), [first, second]);
    }

    #[test]
    fn an_upsert_epoch_keeps_the_last_write_of_each_key_where_it_came() {
        let mut epoch = stage(
            true,
            vec![
                upsert(1, 1),
                delete(2),
                upsert(3, 1),
                upsert(1, 2),
                upsert(2, 1),
                delete(3),
            ],
        );
        let kept = || vec![upsert(1, 2), upsert(2, 1), delete(3)];
        assert_writes(&read_back(&epoch), &kept());

        epoch.clear();
        assert!(epoch.is_empty());
        epoch.push(upsert(1, 3)).unwrap();
        assert_writes(&read_back(&epoch), &[upsert(1, 3)]);
    }

    #[test]
    fn the_bound_counts_only_the_writes_that_are_kept() {
        let mut epoch = StagedEpoch::new(target(), 1024, true);
        for version in 0..1_000 {
            epoch.push(upsert(1, version)).unwrap();
        }
        let error = (2..100).try_for_each(|key| epoch.push(upsert(key, 1)));
        let error = error.unwrap_err().to_string();
        assert!(error.contains("epoch.max.bytes (1024)"), "{error}");
    }

    #[test]
    fn a_transaction_takes_whole_writes_up_to_its_bound() {
        let writes = (0..10).map(|key| upsert(key, 1)).collect();
        let staged = read_back(&stage(false, writes));
        let one = staged.bytes(0..1);
        assert_eq!(staged.fitting(0, 3 * one), 0..3);
        assert_eq!(staged.fitting(3, 3 * one + 1), 3..6);
        assert_eq!(staged.fitting(9, usize::MAX), 9..10);
        assert_eq!(staged.fitting(4, 1), 4..5, "a larger write goes alone");
        assert_eq!(staged.fitting(10, 1), 10..10);
    }

    #[test]
    fn the_writes_of_several_participants_follow_each_other() {
        let mut staged = read_back(&stage(false, vec![delete(1)]));
        let other = stage(false, vec![update(2, 1), delete(3)]);
        staged.append(&other.encode().unwrap()).unwrap();
        assert_writes(&staged, &[delete(1), update(2, 1), delete(3)]);
    }

    #[test]
    fn a_descriptor_that_is_not_this_sinks_is_rejected() {
        let refusal = |descriptor: &[u8]| {
            let refused = StagedWrites::new(target()).append(descriptor);
            refused.unwrap_err().to_string()
        };
        let other = StagedEpoch::new(Namespace::new("app", "other"), 1024, false);
        let other = refusal(&other.encode().unwrap());
        assert!(other.contains("targets 'app.other'"), "{other}");

        let body = |count: u32, writes: &[u8]| {
            let mut body = 7_u16.to_le_bytes().to_vec();
            body.extend_from_slice(b"app.out");
            body.extend_from_slice(&count.to_le_bytes());
            body.extend_from_slice(writes);
            FORMAT.encode(&body).unwrap()
        };
        let whole = encode_write(delete(1)).unwrap();
        let mut negative_length = whole.clone();
        negative_length[1..5].copy_from_slice(&(-1_i32).to_le_bytes());
        let mut endless = whole.clone();
        endless[1..5].copy_from_slice(&i32::MAX.to_le_bytes());
        for (malformed, reason) in [
            (body(1, &[9]), "unknown kind"),
            (body(1, &[]), "truncated"),
            (body(1, &whole[..whole.len() - 1]), "truncated"),
            (body(1, &negative_length), "malformed document length"),
            (body(1, &endless), "truncated"),
            (body(2, &whole), "truncated"),
            (body(0, &whole), "trailing"),
        ] {
            let refused = refusal(&malformed);
            assert!(refused.contains(reason), "{reason}: {refused}");
        }
    }
}
