//! One catalog object's durable definition and the rules every stored inventory obeys.

use ahash::AHashSet;
use serde::{Deserialize, Serialize};

use super::CatalogObjectKind;
use crate::schema_binding::SchemaDirection;

/// Most objects one catalog inventory holds.
pub(crate) const MAX_CATALOG_ENTRIES: usize = 4_096;
/// Largest encoded catalog inventory.
pub(crate) const MAX_CATALOG_BYTES: usize = 8 * 1024 * 1024;

/// One catalog object's defining DDL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogManifestEntry {
    /// Resolved connector contract. Absent only in legacy or non-connector entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_binding: Option<crate::schema_binding::SchemaBinding>,
    /// Canonical catalog identifier.
    pub canonical_name: String,
    /// Exact namespace owner.
    pub kind: CatalogObjectKind,
    /// Durable catalog-object incarnation. The initial sealed inventory uses generation one.
    #[serde(
        default = "initial_catalog_generation",
        skip_serializing_if = "is_initial_catalog_generation"
    )]
    pub catalog_generation: u64,
    /// Exact DDL text replayed on every start.
    pub ddl: String,
}

impl CatalogManifestEntry {
    /// Whether `other` is the same incarnation of the same object: name, kind and generation.
    #[must_use]
    pub fn is_same_object(&self, other: &Self) -> bool {
        self.canonical_name == other.canonical_name
            && self.kind == other.kind
            && self.catalog_generation == other.catalog_generation
    }
}

const fn initial_catalog_generation() -> u64 {
    1
}

const fn is_initial_catalog_generation(generation: &u64) -> bool {
    *generation == initial_catalog_generation()
}

/// Check an ordered inventory: bounded size, non-empty unique names, non-empty DDL, non-zero
/// generations, and schema bindings whose direction fits their object. The error names the first
/// rule the inventory breaks.
pub(crate) fn validate_catalog_entries(entries: &[CatalogManifestEntry]) -> Result<(), String> {
    if entries.len() > MAX_CATALOG_ENTRIES {
        return Err(format!(
            "catalog has {} entries; maximum is {MAX_CATALOG_ENTRIES}",
            entries.len()
        ));
    }
    let mut names = AHashSet::with_capacity(entries.len());
    for entry in entries {
        if entry.canonical_name.is_empty() {
            return Err("catalog has an entry without a name".into());
        }
        if entry.ddl.trim().is_empty() {
            return Err(format!(
                "catalog entry '{}' has empty DDL",
                entry.canonical_name
            ));
        }
        if entry.catalog_generation == 0 {
            return Err(format!(
                "catalog entry '{}' has a zero object generation",
                entry.canonical_name
            ));
        }
        if let Some(binding) = &entry.schema_binding {
            binding
                .canonical_bytes()
                .map_err(|error| error.to_string())?;
            let matches_direction = match binding.direction {
                SchemaDirection::Source => matches!(
                    entry.kind,
                    CatalogObjectKind::Source
                        | CatalogObjectKind::Table
                        | CatalogObjectKind::LookupTable
                ),
                SchemaDirection::Sink => entry.kind == CatalogObjectKind::Sink,
            };
            if !matches_direction {
                return Err("schema binding has the wrong catalog direction".into());
            }
        }
        if !names.insert(entry.canonical_name.as_str()) {
            return Err(format!(
                "catalog repeats canonical name '{}'",
                entry.canonical_name
            ));
        }
    }
    Ok(())
}
