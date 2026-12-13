//! What a topology migration may add at its cut. An added object starts empty there, except a
//! materialized view over a kept changelog that keeps its rows, which starts from those rows. An
//! addition that would apply changes to rows from before the cut without them, or a view over a
//! kept append-only view, whose log holds rows from before the cut that are not seeded, is
//! refused.

use std::collections::{BTreeMap, BTreeSet};

use laminar_connectors::connector::SourceInputMode;
use laminar_core::catalog::{
    operator_owner, CatalogObjectKind, LocalTopologyObject, LocalTopologyTransition,
};
use rustc_hash::FxHashSet;

use crate::config::{BackpressurePolicy, LaminarConfig};
use crate::db::LaminarDB;
use crate::error::DbError;
use crate::pipeline_lifecycle::CompiledLocalTopology;

/// An added object must not need rows from before the cut that it will not get: its operators
/// must be able to start empty, and an added stateful object or view must not read changes to
/// rows from before the cut unless the start seeds it with them. Only a view is seeded, from a
/// kept stream or view it reads directly whose changelog keeps its rows (see
/// `OperatorGraph::added_view_seeds`). An added view must not read a kept append-only view. These
/// rules hold through other added objects and the stages split out of them.
pub(super) async fn refuse_unseeded_additions(
    candidate: &LaminarDB,
    mut target: CompiledLocalTopology,
    objects: &[LocalTopologyObject],
) -> Result<(), DbError> {
    let added = objects
        .iter()
        .filter(|object| object.transition == LocalTopologyTransition::Add);
    let added_names = added
        .clone()
        .map(|object| object.name.clone())
        .collect::<BTreeSet<_>>();
    let added_views = added
        .filter(|object| object.kind == CatalogObjectKind::MaterializedView)
        .map(|object| object.name.clone())
        .collect::<BTreeSet<_>>();
    if added_names.is_empty() {
        return Ok(());
    }
    // Planning resolves what state each query keeps, which its text alone cannot tell.
    target.graph = target.graph.initialize_managed_state().await?;
    if let Some((operator, implementation)) =
        target.graph.operator_unable_to_start_empty(&added_names)
    {
        return Err(DbError::Unsupported(format!(
            "added operator '{operator}' ({implementation:?}) keeps state that cannot start empty \
             at the checkpoint"
        )));
    }
    let stateful = target.graph.objects_with_state(&added_names);
    let added_streams = target
        .pipeline
        .streams
        .values()
        .filter(|stream| added_names.contains(operator_owner(&stream.name)))
        .map(|stream| (stream.name.as_str(), stream.input_names()))
        .collect::<Vec<_>>();
    let kept_reads = kept_reads(candidate, &target, objects, &added_streams)?;
    let mut reads_logged_rows = kept_reads.append_views;
    close_over_added_streams(&added_streams, &mut reads_logged_rows);
    if let Some(view) = reads_logged_rows
        .iter()
        .map(|stream| operator_owner(stream))
        .find(|object| added_views.contains(*object))
    {
        return Err(DbError::Unsupported(format!(
            "added materialized view '{view}' reads a kept append-only view, whose logged rows \
             from before the checkpoint a migration does not seed"
        )));
    }

    let seeds = target.graph.added_view_seeds(&added_views, &added_names)?;
    if seed_can_fail_the_first_cycle(&candidate.config) {
        if let Some(seed) = seeds.first() {
            return Err(DbError::Unsupported(format!(
                "added materialized view '{}' starts from the rows of '{}' at the checkpoint, \
                 which can fill its input before the view first runs and stop every start under \
                 the fail backpressure policy; migrate under the backpressure policy, or without \
                 a byte limit and with more than one buffered batch",
                seed.view, seed.upstream
            )));
        }
    }
    let mut reads_changes = BTreeSet::new();
    for (stream, input) in kept_reads.changelogs {
        let object = operator_owner(stream);
        if seeds
            .iter()
            .any(|seed| seed.view == object && &*seed.upstream == input)
        {
            continue;
        }
        if added_views.contains(object) {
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
        .map(|stream| operator_owner(stream))
        .find(|object| stateful.contains(*object) || added_views.contains(*object))
    {
        return Err(DbError::Unsupported(format!(
            "added '{object}' keeps state over changes to rows from before the checkpoint; read \
             them from a new source with its own snapshot instead"
        )));
    }
    Ok(())
}

/// Whether a seed can stop the target's first cycle. Recovery queues each seed as one batch,
/// of any size, before the view first runs, and every producer upstream of the view checks and
/// fills the view's input before that. Under the `Fail` policy a byte limit, or a limit of one
/// batch, finds that input over its bound (a seeded view's producers emit one batch a run), and
/// every later start queues the same seed again. The `Backpressure` policy holds the producers
/// until the view drains its input, and `ShedOldest` never fails a cycle.
fn seed_can_fail_the_first_cycle(config: &LaminarConfig) -> bool {
    config.pipeline_backpressure_policy == BackpressurePolicy::Fail
        && (config.pipeline_max_input_buf_bytes.is_some()
            || config.pipeline_max_input_buf_batches == Some(1))
}

/// What the added streams read directly of kept objects whose rows from before the cut they do
/// not see.
struct KeptReads<'a> {
    /// Each added stream with a kept input that updates or deletes rows it delivered before the
    /// cut.
    changelogs: Vec<(&'a str, &'a str)>,
    /// The added streams that read a kept append-only view.
    append_views: BTreeSet<&'a str>,
}

fn kept_reads<'a>(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    objects: &[LocalTopologyObject],
    added_streams: &'a [(&'a str, FxHashSet<String>)],
) -> Result<KeptReads<'a>, DbError> {
    let kept = objects
        .iter()
        .filter(|object| object.transition == LocalTopologyTransition::Keep)
        .map(|object| (object.name.as_str(), object.kind))
        .collect::<BTreeMap<_, _>>();
    let mut carries_changes = BTreeMap::new();
    let mut reads = KeptReads {
        changelogs: Vec::new(),
        append_views: BTreeSet::new(),
    };
    for (stream, inputs) in added_streams {
        for input in inputs {
            let Some(kind) = kept.get(input.as_str()) else {
                continue;
            };
            let changes = if let Some(changes) = carries_changes.get(input.as_str()) {
                *changes
            } else {
                let changes = kept_input_carries_changes(candidate, target, input)?;
                carries_changes.insert(input.as_str(), changes);
                changes
            };
            if changes {
                reads.changelogs.push((*stream, input.as_str()));
            } else if *kind == CatalogObjectKind::MaterializedView {
                reads.append_views.insert(*stream);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_fail_policy_that_a_seed_can_fill_refuses_seeding() {
        let cases = [
            (BackpressurePolicy::Fail, None, Some(1024), true),
            (BackpressurePolicy::Fail, Some(1), None, true),
            (BackpressurePolicy::Fail, Some(2), None, false),
            (BackpressurePolicy::Fail, None, None, false),
            (BackpressurePolicy::Backpressure, Some(1), Some(1024), false),
            (BackpressurePolicy::ShedOldest, Some(1), Some(1024), false),
        ];
        for (policy, batches, bytes, refused) in cases {
            let config = LaminarConfig {
                pipeline_backpressure_policy: policy,
                pipeline_max_input_buf_batches: batches,
                pipeline_max_input_buf_bytes: bytes,
                ..LaminarConfig::default()
            };
            assert_eq!(
                seed_can_fail_the_first_cycle(&config),
                refused,
                "{policy:?} batches={batches:?} bytes={bytes:?}"
            );
        }
    }
}
