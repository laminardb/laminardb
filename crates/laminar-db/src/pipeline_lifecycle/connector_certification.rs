//! What a topology migration certifies about each connector, and the digests under which restore
//! matches a certification made by an earlier release.

use laminar_connectors::config::ConnectorInfo;
use laminar_connectors::connector::{ConnectorCancellationPolicy, SinkContract, SourceContract};

use crate::error::DbError;
use crate::pipeline_identity::compatibility_digest;

/// Releases whose certifications also hashed the connector crate's release, newest first. Earlier
/// releases serialized connector contracts differently, so their certifications cannot match here.
const RELEASE_BOUND_CERTIFIERS: [&str; 4] = ["0.45.3", "0.45.2", "0.45.1", "0.45.0"];

/// How connector certifications are hashed into topology objects.
#[derive(Clone, Copy)]
pub(crate) enum ConnectorDigestScheme {
    /// Connector type, declared contract and cancellation policy. Restoring a checkpoint never
    /// binds the build that wrote it, so a certified migration does not either.
    ReleaseIndependent,
    /// Also the connector crate's release, as that release hashed it.
    ReleaseBound(&'static str),
}

impl ConnectorDigestScheme {
    /// Every scheme a migration this build restores may have been certified under, current first.
    pub(crate) fn restorable() -> impl Iterator<Item = Self> {
        std::iter::once(Self::ReleaseIndependent)
            .chain(RELEASE_BOUND_CERTIFIERS.into_iter().map(Self::ReleaseBound))
    }
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(untagged)]
pub(crate) enum CertifiedContract {
    Source(SourceContract),
    Sink(SinkContract),
}

impl From<SourceContract> for CertifiedContract {
    fn from(contract: SourceContract) -> Self {
        Self::Source(contract)
    }
}

impl From<SinkContract> for CertifiedContract {
    fn from(contract: SinkContract) -> Self {
        Self::Sink(contract)
    }
}

/// The connector evidence one topology object certifies.
pub(crate) struct ConnectorCertification {
    connector_type: String,
    connector_version: String,
    contract: CertifiedContract,
    cancellation: ConnectorCancellationPolicy,
}

impl ConnectorCertification {
    pub(crate) fn new(
        connector: ConnectorInfo,
        contract: impl Into<CertifiedContract>,
        cancellation: ConnectorCancellationPolicy,
    ) -> Self {
        Self {
            connector_type: connector.name,
            connector_version: connector.version,
            contract: contract.into(),
            cancellation,
        }
    }

    pub(crate) fn sha256(&self, scheme: ConnectorDigestScheme) -> Result<String, DbError> {
        let (release_independent, release_bound) = match self.contract {
            CertifiedContract::Source(_) => (
                "laminardb-topology-source-contract-v2",
                "laminardb-topology-source-contract-v1",
            ),
            CertifiedContract::Sink(_) => (
                "laminardb-topology-sink-contract-v2",
                "laminardb-topology-sink-contract-v1",
            ),
        };
        match scheme {
            ConnectorDigestScheme::ReleaseIndependent => compatibility_digest(&(
                release_independent,
                &self.connector_type,
                self.contract,
                self.cancellation,
            )),
            ConnectorDigestScheme::ReleaseBound(release) => {
                // Shipped connectors report the workspace release; any other version was hashed
                // as the connector reported it.
                let version = if self.connector_version == env!("CARGO_PKG_VERSION") {
                    release
                } else {
                    &self.connector_version
                };
                compatibility_digest(&(
                    release_bound,
                    (&self.connector_type, version),
                    self.contract,
                    self.cancellation,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use laminar_connectors::connector::{
        SinkConsistency, SinkInputMode, SinkTopology, SourceConsistency, SourceInputMode,
        SourceTopology,
    };
    use laminar_connectors::schema::resolution::SchemaCapabilities;

    use super::*;

    fn kafka(version: &str, contract: impl Into<CertifiedContract>) -> ConnectorCertification {
        ConnectorCertification::new(
            ConnectorInfo {
                schema_capabilities: SchemaCapabilities::declared(false),
                name: "kafka".into(),
                display_name: "Kafka".into(),
                version: version.into(),
                is_source: true,
                is_sink: true,
                config_keys: vec![],
            },
            contract,
            ConnectorCancellationPolicy::RetireConnector,
        )
    }

    fn replayable_source() -> SourceContract {
        SourceContract::new(
            SourceConsistency::Replayable,
            SourceTopology::Splittable,
            SourceInputMode::AppendOnly,
        )
    }

    #[test]
    fn the_current_digest_does_not_bind_the_connector_release() {
        let shipped = kafka(env!("CARGO_PKG_VERSION"), replayable_source());
        let other = kafka("9.9.9", replayable_source());
        let current = ConnectorDigestScheme::ReleaseIndependent;
        assert_eq!(
            shipped.sha256(current).unwrap(),
            other.sha256(current).unwrap()
        );
        assert_ne!(
            shipped.sha256(current).unwrap(),
            shipped
                .sha256(ConnectorDigestScheme::ReleaseBound("0.45.1"))
                .unwrap()
        );
    }

    #[test]
    fn a_release_bound_digest_reproduces_what_that_release_certified() {
        let source = replayable_source();
        let sink = SinkContract::default();
        let policy = ConnectorCancellationPolicy::RetireConnector;
        let release = ConnectorDigestScheme::ReleaseBound("0.45.1");
        assert_eq!(
            kafka(env!("CARGO_PKG_VERSION"), source)
                .sha256(release)
                .unwrap(),
            compatibility_digest(&(
                "laminardb-topology-source-contract-v1",
                ("kafka", "0.45.1"),
                source,
                policy,
            ))
            .unwrap()
        );
        assert_eq!(
            kafka(env!("CARGO_PKG_VERSION"), sink)
                .sha256(release)
                .unwrap(),
            compatibility_digest(&(
                "laminardb-topology-sink-contract-v1",
                ("kafka", "0.45.1"),
                sink,
                policy,
            ))
            .unwrap()
        );
        assert_eq!(
            kafka("0.1.0", source).sha256(release).unwrap(),
            compatibility_digest(&(
                "laminardb-topology-source-contract-v1",
                ("kafka", "0.1.0"),
                source,
                policy,
            ))
            .unwrap(),
            "a connector that reports its own version was hashed with it"
        );
    }

    #[test]
    fn digests_keep_the_bytes_certified_migrations_hold() {
        // A contract field that serializes changes these bytes, and a node then refuses every
        // migration certified before it.
        let committable_sink = SinkContract::new(
            SinkConsistency::CheckpointCommittable,
            SinkTopology::MultiWriter,
            SinkInputMode::AppendOnly,
        );
        let release = env!("CARGO_PKG_VERSION");
        for (connector, release_bound, release_independent) in [
            (
                kafka(release, replayable_source()),
                "992fa62a540d4e0146bdcaacd5360abedca6c7b3ca4eb3ff55cd02b4ac8bab61",
                "565a5acb74ef2d72ee77cc4a23b5289f9ded6bee7066eb5f76bbfb7ee90853b1",
            ),
            (
                kafka(release, committable_sink),
                "8237e1cf591b31e4e66016d4aadca5666d66cf67b414ddd385b4ef3f7700fdb9",
                "e752f7fbd744f4be234b344607973520d5c64c06b1be9fab70c9744d15e85d26",
            ),
        ] {
            assert_eq!(
                connector
                    .sha256(ConnectorDigestScheme::ReleaseBound("0.45.1"))
                    .unwrap(),
                release_bound
            );
            assert_eq!(
                connector
                    .sha256(ConnectorDigestScheme::ReleaseIndependent)
                    .unwrap(),
                release_independent
            );
        }
    }
}
