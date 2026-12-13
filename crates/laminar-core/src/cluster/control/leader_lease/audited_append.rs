//! Append an authority transition whose evidence takes longer to audit than a lease renewal.

use super::topology_admission::MAX_ADMISSION_ATTEMPTS;
use super::{AuthorityCreateOutcome, LeaderAuthorityRecord, LeaderLeaseStore, LeaseError};
use crate::cluster::control::{TopologyAdmissionStatus, TopologyError};

impl LeaderAuthorityRecord {
    /// Whether lease renewals are the only appends that separate this record from `audited`.
    fn only_renews(&self, audited: &Self) -> bool {
        self == audited
            || (self.lease.proof() == audited.lease.proof()
                && self.lease.catalog_manifest == audited.lease.catalog_manifest
                && *self == audited.preserve_with_lease(self.lease.clone()))
    }
}

impl LeaderLeaseStore {
    /// Append the transition that `apply` makes, given its authority sequence, to the audited
    /// record. The leader renews its lease more often than an audit completes, so the transition
    /// goes onto the current head while only renewals separate that head from the audited one.
    ///
    /// Returns the appended record, or `None` when the caller has to audit the new head.
    pub(super) async fn append_audited_transition<E: From<LeaseError>>(
        &self,
        audited: &LeaderAuthorityRecord,
        apply: impl Fn(&mut LeaderAuthorityRecord, u64) -> Result<(), E>,
    ) -> Result<Option<LeaderAuthorityRecord>, E> {
        for _ in 0..MAX_ADMISSION_ATTEMPTS {
            let Some(published) = self.load_published_authority_head().await? else {
                return Ok(None);
            };
            if !published.record.only_renews(audited) {
                return Ok(None);
            }
            let mut lease = published.record.lease.clone();
            lease.seq = lease
                .seq
                .checked_add(1)
                .ok_or_else(|| LeaseError::Invalid("authority sequence exhausted".into()))?;
            let sequence = lease.seq;
            let mut next = published.record.preserve_with_lease(lease);
            apply(&mut next, sequence)?;
            match self
                .create_authority_record(Some(&published), &next)
                .await?
            {
                AuthorityCreateOutcome::Created | AuthorityCreateOutcome::ExistingIdentical => {
                    return Ok(Some(next));
                }
                AuthorityCreateOutcome::Contended(_) => tokio::task::yield_now().await,
            }
        }
        Ok(None)
    }

    /// Append a transition of the journaled operation at `index`, and return that operation.
    pub(super) async fn append_topology_transition(
        &self,
        audited: &LeaderAuthorityRecord,
        index: usize,
        apply: impl Fn(&mut LeaderAuthorityRecord, u64) -> Result<(), TopologyError>,
    ) -> Result<Option<TopologyAdmissionStatus>, TopologyError> {
        let appended = self
            .append_audited_transition(audited, |next, sequence| {
                apply(next, sequence)?;
                next.topology_operations[index].status_sequence = sequence;
                Ok::<_, TopologyError>(())
            })
            .await?;
        Ok(appended.map(|mut record| record.topology_operations.swap_remove(index)))
    }
}
