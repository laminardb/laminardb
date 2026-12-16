//! Borrowed archive validation.

use super::ipc::preflight_scalar_ipc_restore;
use super::{AggStateCheckpoint, ArchivedAggStateCheckpoint, MAX_ACCUMULATOR_STATE_COLUMNS};
use crate::error::DbError;

/// Query-plan limits for borrowed aggregate archive validation.
#[derive(Clone, Copy)]
pub(crate) struct AggStateArchiveRestoreProfile {
    fingerprint: u64,
    accumulator_states: usize,
    max_groups: usize,
    group_columns: usize,
    output_columns: usize,
    emit_changelog: bool,
}

/// A checked archive retained in borrowed form until the complete roster passes.
pub(crate) struct PreflightedAggStateArchive<'a> {
    archived: &'a ArchivedAggStateCheckpoint,
}

impl AggStateArchiveRestoreProfile {
    pub(in crate::aggregate_state) const fn new(
        fingerprint: u64,
        accumulator_states: usize,
        max_groups: usize,
        group_columns: usize,
        output_columns: usize,
        emit_changelog: bool,
    ) -> Self {
        Self {
            fingerprint,
            accumulator_states,
            max_groups,
            group_columns,
            output_columns,
            emit_changelog,
        }
    }

    pub(crate) fn preflight<'a>(
        self,
        bytes: &'a [u8],
        context: std::fmt::Arguments<'_>,
    ) -> Result<PreflightedAggStateArchive<'a>, DbError> {
        let archived = rkyv::access::<ArchivedAggStateCheckpoint, rkyv::rancor::Error>(bytes)
            .map_err(|error| {
                DbError::Pipeline(format!(
                    "{context} aggregate archive validation failed: {error}"
                ))
            })?;
        let group_count = self.validate_archive_shape(archived, context)?;
        if group_count != 0 {
            self.preflight_ipc(archived, group_count, context)?;
        }
        Ok(PreflightedAggStateArchive { archived })
    }

    fn validate_archive_shape(
        self,
        archived: &ArchivedAggStateCheckpoint,
        context: std::fmt::Arguments<'_>,
    ) -> Result<usize, DbError> {
        if archived.fingerprint != self.fingerprint {
            return Err(DbError::Pipeline(format!(
                "{context} fingerprint mismatch: saved={}, current={}",
                archived.fingerprint, self.fingerprint
            )));
        }
        let group_count = archived.last_updated_ms.len();
        if group_count > self.max_groups {
            return Err(DbError::Pipeline(format!(
                "aggregate group limit exceeded during {context} archive preflight: archive={group_count}, limit={}",
                self.max_groups
            )));
        }
        if group_count == 0 {
            self.validate_empty_archive(archived, context)?;
        } else {
            self.validate_nonempty_archive(archived, group_count, context)?;
        }
        Ok(group_count)
    }

    fn validate_empty_archive(
        self,
        archived: &ArchivedAggStateCheckpoint,
        context: std::fmt::Arguments<'_>,
    ) -> Result<(), DbError> {
        if !archived.keys_ipc.is_empty()
            || !archived.acc_state_ipc.is_empty()
            || !archived.input_weights.is_empty()
            || !archived.emitted_groups.is_empty()
            || !archived.emitted_values_ipc.is_empty()
        {
            return Err(DbError::Pipeline(format!(
                "{context} contains a non-canonical empty aggregate checkpoint"
            )));
        }
        Ok(())
    }

    fn validate_nonempty_archive(
        self,
        archived: &ArchivedAggStateCheckpoint,
        group_count: usize,
        context: std::fmt::Arguments<'_>,
    ) -> Result<(), DbError> {
        if archived.input_weights.len() != group_count {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint has {} input weights for {group_count} groups",
                archived.input_weights.len()
            )));
        }
        if archived.input_weights.iter().any(|weight| *weight < 0) {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint contains a negative input weight"
            )));
        }
        if archived.acc_state_ipc.len() != self.accumulator_states {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint has {} accumulator states; the query requires {}",
                archived.acc_state_ipc.len(),
                self.accumulator_states
            )));
        }
        if archived
            .acc_state_ipc
            .iter()
            .any(rkyv::vec::ArchivedVec::is_empty)
        {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint contains an empty accumulator state"
            )));
        }
        if self.group_columns != 0 && archived.keys_ipc.is_empty() {
            return Err(DbError::Pipeline(format!(
                "{context} grouped aggregate checkpoint has {group_count} groups but no key bytes"
            )));
        }
        if self.group_columns == 0 {
            if group_count != 1 {
                return Err(DbError::Pipeline(format!(
                    "{context} global aggregate checkpoint contains {group_count} groups"
                )));
            }
            if !archived.keys_ipc.is_empty() {
                return Err(DbError::Pipeline(format!(
                    "{context} global aggregate checkpoint contains key bytes"
                )));
            }
        }
        self.validate_emitted_groups(archived, group_count, context)
    }

    fn validate_emitted_groups(
        self,
        archived: &ArchivedAggStateCheckpoint,
        group_count: usize,
        context: std::fmt::Arguments<'_>,
    ) -> Result<(), DbError> {
        let emitted = archived.emitted_groups.as_slice();
        if !self.emit_changelog && !emitted.is_empty() {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint contains changelog state for a non-changelog query"
            )));
        }
        let values_expected = !emitted.is_empty() && self.output_columns != 0;
        if values_expected == archived.emitted_values_ipc.is_empty() {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint has {} changelog groups but {} changelog value bytes",
                emitted.len(),
                archived.emitted_values_ipc.len()
            )));
        }
        let ascending = emitted
            .windows(2)
            .all(|pair| pair[0].to_native() < pair[1].to_native());
        let in_range = emitted.last().is_none_or(|last| {
            usize::try_from(last.to_native()).is_ok_and(|last| last < group_count)
        });
        if !ascending || !in_range {
            return Err(DbError::Pipeline(format!(
                "{context} aggregate checkpoint changelog groups are not strictly ascending group rows"
            )));
        }
        Ok(())
    }

    fn preflight_ipc(
        self,
        archived: &ArchivedAggStateCheckpoint,
        group_count: usize,
        context: std::fmt::Arguments<'_>,
    ) -> Result<(), DbError> {
        if self.group_columns != 0 {
            let bytes = archived.keys_ipc.as_slice();
            preflight_scalar_ipc_restore(
                bytes,
                group_count,
                self.group_columns,
                self.group_columns,
                format_args!("{context} aggregate keys"),
            )?;
        }
        for (index, state) in archived.acc_state_ipc.iter().enumerate() {
            let bytes = state.as_slice();
            preflight_scalar_ipc_restore(
                bytes,
                group_count,
                1,
                MAX_ACCUMULATOR_STATE_COLUMNS,
                format_args!("{context} aggregate accumulator {index}"),
            )?;
        }
        let bytes = archived.emitted_values_ipc.as_slice();
        if !bytes.is_empty() {
            preflight_scalar_ipc_restore(
                bytes,
                archived.emitted_groups.len(),
                self.output_columns,
                self.output_columns,
                format_args!("{context} aggregate changelog values"),
            )?;
        }
        Ok(())
    }
}

impl PreflightedAggStateArchive<'_> {
    #[cfg(feature = "cluster")]
    pub(crate) fn group_count(&self) -> usize {
        self.archived.last_updated_ms.len()
    }

    pub(crate) fn deserialize(
        self,
        context: std::fmt::Arguments<'_>,
    ) -> Result<AggStateCheckpoint, DbError> {
        rkyv::deserialize::<AggStateCheckpoint, rkyv::rancor::Error>(self.archived).map_err(
            |error| {
                DbError::Pipeline(format!(
                    "{context} aggregate deserialization failed: {error}"
                ))
            },
        )
    }
}
