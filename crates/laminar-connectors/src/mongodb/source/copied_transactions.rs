//! The transactions that the initial copy of a sharded collection holds although the change stream
//! delivers their changes after it.

use std::collections::BTreeSet;

use mongodb::bson::{RawDocument, Timestamp};
use serde::{Deserialize, Serialize};

use super::super::change_event::canonical_document_extjson;
use super::decoding::{decode_change, DecodedChange};
use super::ConnectorError;

/// One multi-document transaction, named as every shard's change events name it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct TransactionId {
    /// Canonical Extended JSON of the logical session id.
    lsid: String,
    txn_number: i64,
}

impl TransactionId {
    /// The transaction that made `change`, if one did.
    pub(super) fn of(change: &DecodedChange<'_>) -> Result<Option<Self>, ConnectorError> {
        let (Some(lsid), Some(txn_number)) = (change.lsid, change.txn_number) else {
            return Ok(None);
        };
        Ok(Some(Self {
            lsid: canonical_document_extjson(lsid)?,
            txn_number,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CopiedTransactions {
    /// No change of them is later than this cluster time.
    until: Timestamp,
    transactions: BTreeSet<TransactionId>,
}

impl CopiedTransactions {
    pub(super) fn new(until: Timestamp, transactions: BTreeSet<TransactionId>) -> Self {
        Self {
            until,
            transactions,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.transactions.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.transactions.len()
    }

    /// Whether one of `copied` made `change`. Forgets `copied` at the first change after them all.
    pub(super) fn made(
        copied: &mut Option<Self>,
        change: &RawDocument,
    ) -> Result<bool, ConnectorError> {
        let Some(transactions) = copied else {
            return Ok(false);
        };
        let change = decode_change(change)?;
        if change.cluster_time > Some(transactions.until) {
            *copied = None;
            return Ok(false);
        }
        Ok(TransactionId::of(&change)?.is_some_and(|id| transactions.transactions.contains(&id)))
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.transactions
            .iter()
            .map(|id| size_of::<TransactionId>() + id.lsid.capacity())
            .sum()
    }

    pub(super) fn encode(&self) -> String {
        serde_json::to_string(self).expect("strings and integers are valid JSON")
    }

    pub(super) fn parse(encoded: &str) -> Result<Self, ConnectorError> {
        let copied: Self = serde_json::from_str(encoded).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB CDC copied transactions are invalid: {error}"
            ))
        })?;
        if copied.is_empty() || copied.encode() != encoded {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC copied transactions are not in canonical form".into(),
            ));
        }
        Ok(copied)
    }
}
