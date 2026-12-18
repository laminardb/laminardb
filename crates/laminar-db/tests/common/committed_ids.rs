//! The ids a killed exactly-once child pipeline forwards from its source `events` into a local
//! Delta append table, and how often the table committed each.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;

use super::killed_pipeline::{kill_after_progress, location, ChildPipeline};

/// How long the last generation may take to commit every id.
const CATCH_UP: Duration = Duration::from_secs(120);

/// How often the sink committed each id.
pub type Committed = BTreeMap<i64, u32>;

/// The output table of a child pipeline under `dir`.
pub fn output_table(dir: &Path) -> PathBuf {
    dir.join("output")
}

/// The statements after `CREATE SOURCE events`: forward its `id`s through a stream into the
/// output table under `dir`.
pub fn forward_ids_to_output(dir: &Path) -> [String; 2] {
    [
        "CREATE STREAM forwarded AS SELECT id FROM events".to_string(),
        format!(
            "CREATE SINK out FROM forwarded INTO \"delta-lake\" ('table.path' = '{}', \
             'write.mode' = 'append', 'auto.create' = 'true')",
            location(&output_table(dir))
        ),
    ]
}

/// The ids the sink committed; empty until it created the table.
// The Delta provider takes its storage options as a std `HashMap`.
#[allow(clippy::disallowed_types)]
pub async fn committed(output: &Path) -> Committed {
    let mut ids = Committed::new();
    let ctx = datafusion::prelude::SessionContext::new();
    if laminar_connectors::lakehouse::delta_table_provider::register_delta_table(
        &ctx,
        "t",
        &location(output),
        std::collections::HashMap::new(),
    )
    .await
    .is_err()
    {
        return ids;
    }
    for batch in ctx
        .sql("SELECT id FROM t")
        .await
        .expect("plan the output scan")
        .collect()
        .await
        .expect("read the output table")
    {
        for id in batch.column(0).as_primitive::<Int64Type>().values() {
            *ids.entry(*id).or_default() += 1;
        }
    }
    ids
}

fn total(ids: &Committed) -> u64 {
    ids.values().map(|count| u64::from(*count)).sum()
}

fn assert_committed_once(ids: &Committed) {
    let twice: Vec<_> = ids
        .iter()
        .filter(|(_, count)| **count > 1)
        .take(8)
        .collect();
    assert!(
        twice.is_empty(),
        "ids committed more than once (id, count): {twice:?}"
    );
}

/// [`kill_after_progress`] over the ids the table under `output` committed.
pub async fn kill_generations(
    output: &Path,
    kills: u64,
    spawn: impl Fn() -> ChildPipeline,
) -> ChildPipeline {
    kill_after_progress(
        kills,
        spawn,
        async || total(&committed(output).await),
        async || assert_committed_once(&committed(output).await),
    )
    .await
}

/// Wait until the table holds every id of `0..written` once and no other id, then read it again
/// once `child` is gone, since it may commit until then.
pub async fn assert_every_id_once(mut child: ChildPipeline, output: &Path, written: i64) {
    let deadline = Instant::now() + CATCH_UP;
    loop {
        child.assert_running();
        let got = committed(output).await;
        assert_committed_once(&got);
        if got.len() as i64 == written {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{} of the {written} written ids were committed",
            got.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    drop(child);
    let got = committed(output).await;
    assert_committed_once(&got);
    assert_eq!(got.len() as i64, written, "the final table lost ids");
    let outside: Vec<_> = got
        .keys()
        .filter(|id| !(0..written).contains(*id))
        .collect();
    assert!(outside.is_empty(), "ids never written: {outside:?}");
}
