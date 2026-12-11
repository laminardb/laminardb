//! Feature-neutral catalog identity types.

mod entry;
mod local_topology;

pub use entry::CatalogManifestEntry;
#[cfg(feature = "cluster")]
pub(crate) use entry::MAX_CATALOG_ENTRIES;
pub(crate) use entry::{validate_catalog_entries, MAX_CATALOG_BYTES};
pub use local_topology::{
    LocalTopologyBootstrap, LocalTopologyCatalog, LocalTopologyError, LocalTopologyLog,
    LocalTopologyMigration, LocalTopologyObject, LocalTopologyTransition, LocalTopologyVersion,
};
use serde::{Deserialize, Serialize};

/// Exclusive owner of a user catalog identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogObjectKind {
    /// Ingest source.
    Source,
    /// Output sink.
    Sink,
    /// Reference table.
    Table,
    /// Lookup table.
    LookupTable,
    /// Streaming query output.
    Stream,
    /// Materialized streaming view.
    MaterializedView,
}

impl std::fmt::Display for CatalogObjectKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Source => "source",
            Self::Sink => "sink",
            Self::Table => "table",
            Self::LookupTable => "lookup table",
            Self::Stream => "stream",
            Self::MaterializedView => "materialized view",
        })
    }
}

/// Marker between an owner's name and a stage index in an internal stage's name.
pub const STAGE_MARKER: &str = "$stage";

/// The catalog object that owns `name` when `name` is an internal stage `<owner>$stage<n>`: a
/// hidden stream the planner splits out of the owner's query, whose state belongs to the owner.
#[must_use]
pub fn stage_owner(name: &str) -> Option<&str> {
    let (owner, index) = name.rsplit_once(STAGE_MARKER)?;
    (!owner.is_empty() && !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(owner)
}

/// The catalog object whose state the graph operator `operator` holds: a stream's or view's own
/// operator, a stage split out of its query, or a view's result operator.
#[must_use]
pub fn operator_owner(operator: &str) -> &str {
    stage_owner(operator)
        .or_else(|| operator.strip_suffix(crate::mv::VIEW_RESULT_OPERATOR_SUFFIX))
        .unwrap_or(operator)
}

#[cfg(test)]
mod tests {
    use super::stage_owner;

    #[test]
    fn stage_names_round_trip_to_their_owner() {
        assert_eq!(stage_owner("out$stage1"), Some("out"));
        assert_eq!(stage_owner("a$stage2$stage12"), Some("a$stage2"));
        for name in ["out", "$stage1", "out$stage", "out$stagex", "out$stage1a"] {
            assert_eq!(stage_owner(name), None, "{name}");
        }
    }
}
