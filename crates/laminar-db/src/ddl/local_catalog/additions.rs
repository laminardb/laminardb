//! What a topology migration may add at its cut. An added object starts empty there, except a
//! materialized view over a kept changelog that keeps its rows, which starts from those rows. An
//! addition that would apply changes to rows from before the cut without them is refused.

use std::collections::{BTreeMap, BTreeSet};

use laminar_connectors::connector::SourceInputMode;
use laminar_core::catalog::{
    stage_owner, CatalogObjectKind, LocalTopologyObject, LocalTopologyTransition,
};
use rustc_hash::FxHashSet;

use crate::db::LaminarDB;
use crate::error::DbError;
use crate::pipeline_lifecycle::CompiledLocalTopology;

/// An added object must not need rows from before the cut that it will not get: its operators
/// must be able to start empty, and an added stateful object or view must not read changes to
/// rows from before the cut unless the start seeds it with them. Only a view is seeded, from a
/// kept stream or view it reads directly whose changelog keeps its rows (see
/// `OperatorGraph::seed_added_views`). Both rules hold through other added objects and the
/// stages split out of them.
pub(super) async fn refuse_unseeded_additions(
    candidate: &LaminarDB,
    target: CompiledLocalTopology,
    objects: &[LocalTopologyObject],
) -> Result<(), DbError> {
    let added = objects
        .iter()
        .filter(|object| object.transition == LocalTopologyTransition::Add)
        .map(|object| (object.name.as_str(), object.kind))
        .collect::<BTreeMap<_, _>>();
    let added_names = added.keys().map(|name| (*name).to_owned()).collect();
    if let Some((operator, implementation)) =
        target.graph.operator_unable_to_start_empty(&added_names)
    {
        return Err(DbError::Unsupported(format!(
            "added operator '{operator}' ({implementation:?}) keeps state that cannot start empty \
             at the checkpoint"
        )));
    }
    let stateful = target.graph.objects_with_state(&added_names);
    let is_view = |object: &str| added.get(object) == Some(&CatalogObjectKind::MaterializedView);
    let added_streams = target
        .pipeline
        .streams
        .values()
        .filter(|stream| added.contains_key(object_of(&stream.name)))
        .map(|stream| (stream.name.as_str(), stream.input_names()))
        .collect::<Vec<_>>();
    let changelog_reads = kept_changelog_reads(candidate, &target, objects, &added_streams)?;

    let added_views = added
        .keys()
        .filter(|name| is_view(name))
        .map(|name| (*name).to_owned())
        .collect::<BTreeSet<_>>();
    let seeded = if added_views.is_empty() {
        BTreeMap::new()
    } else {
        target
            .graph
            .initialize_managed_state()
            .await?
            .seed_added_views(&added_views, &added_names)?
    };
    let mut reads_changes = BTreeSet::new();
    for (stream, input) in changelog_reads {
        let object = object_of(stream);
        if seeded
            .get(object)
            .is_some_and(|upstreams| upstreams.contains(input))
        {
            continue;
        }
        if is_view(object) {
            return Err(DbError::Unsupported(format!(
                "added materialized view '{object}' reads changelog '{input}', which keeps no rows \
                 to seed it from; read a kept aggregate or view over it, or a new source with its \
                 own snapshot"
            )));
        }
        reads_changes.insert(stream);
    }
    close_over_added_streams(&added_streams, &mut reads_changes);
    if let Some(object) = reads_changes
        .iter()
        .map(|stream| object_of(stream))
        .find(|object| stateful.contains(*object) || is_view(object))
    {
        return Err(DbError::Unsupported(format!(
            "added '{object}' keeps state over changes to rows from before the checkpoint; read \
             them from a new source with its own snapshot instead"
        )));
    }
    Ok(())
}

/// The catalog object a stream belongs to: itself, or the owner of a stage split out of it.
fn object_of(stream: &str) -> &str {
    stage_owner(stream).unwrap_or(stream)
}

/// Each added stream with the kept input it reads directly that updates or deletes rows it
/// delivered before the cut.
fn kept_changelog_reads<'a>(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    objects: &[LocalTopologyObject],
    added_streams: &'a [(&'a str, FxHashSet<String>)],
) -> Result<Vec<(&'a str, &'a str)>, DbError> {
    let kept = objects
        .iter()
        .filter(|object| object.transition == LocalTopologyTransition::Keep)
        .map(|object| object.name.as_str())
        .collect::<BTreeSet<_>>();
    let mut carries_changes = BTreeMap::new();
    let mut reads = Vec::new();
    for (stream, inputs) in added_streams {
        for input in inputs.iter().filter(|input| kept.contains(input.as_str())) {
            let changes = if let Some(changes) = carries_changes.get(input.as_str()) {
                *changes
            } else {
                let changes = kept_input_carries_changes(candidate, target, input)?;
                carries_changes.insert(input.as_str(), changes);
                changes
            };
            if changes {
                reads.push((*stream, input.as_str()));
            }
        }
    }
    Ok(reads)
}

/// Mark every added stream that reads a marked one. Each pass marks another stream or ends, so
/// the loop runs at most once per stream.
fn close_over_added_streams<'a>(
    added_streams: &[(&'a str, FxHashSet<String>)],
    marked: &mut BTreeSet<&'a str>,
) {
    let mut has_marked = true;
    while has_marked {
        has_marked = false;
        for (stream, inputs) in added_streams {
            if inputs.iter().any(|input| marked.contains(input.as_str())) {
                has_marked |= marked.insert(stream);
            }
        }
    }
}

/// Whether a kept input delivers updates and deletes of rows it delivered before the cut.
fn kept_input_carries_changes(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    name: &str,
) -> Result<bool, DbError> {
    if target.pipeline.streams.contains_key(name) {
        return Ok(target.outputs.changelog_carrying.contains(name));
    }
    if let Some((contract, _)) =
        candidate.resolve_registered_source_contract(name, &target.pipeline.sources)?
    {
        return Ok(contract.input_mode != SourceInputMode::AppendOnly);
    }
    Ok(candidate
        .catalog
        .get_source(name)
        .is_some_and(|source| !source.primary_key.is_empty()))
}
