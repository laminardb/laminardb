//! A cluster where some nodes' source partitions are silent.

use rustc_hash::FxHashMap;

use super::*;

fn silent(watermark: Option<i64>) -> InputFrontier {
    InputFrontier {
        watermark,
        idle: true,
    }
}

fn active(watermark: i64) -> InputFrontier {
    frontier(watermark)[0]
}

async fn cycle(
    graph: &mut OperatorGraph,
    rows: &[(&str, i64, i64)],
    source: InputFrontier,
    committed: i64,
) -> Vec<RecordBatch> {
    let input = if rows.is_empty() {
        FxHashMap::default()
    } else {
        FxHashMap::from_iter([(Arc::from("events"), vec![input_batch(rows)])])
    };
    let mut output = run_cycle_from(graph, &input, source, committed)
        .await
        .unwrap();
    output.remove("activity").unwrap_or_default()
}

/// Runs both nodes until they emitted `expected` rows and have nothing left to do.
async fn run_until_emitted(
    graphs: &mut [OperatorGraph; 2],
    sources: [InputFrontier; 2],
    committed: i64,
    expected: usize,
) -> Vec<(String, String, i64, bool, i64)> {
    tokio::time::timeout(DEADLINE, async {
        let mut emitted = Vec::new();
        loop {
            for (graph, source) in graphs.iter_mut().zip(sources) {
                emitted.extend(activity_rows(&cycle(graph, &[], source, committed).await));
            }
            if emitted.len() >= expected
                && graphs.iter().all(OperatorGraph::checkpoint_is_quiescent)
            {
                emitted.sort();
                return emitted;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both nodes emit the expected rows")
}

#[tokio::test]
async fn a_silent_node_neither_holds_timers_back_nor_loses_its_rows_when_it_revives() {
    let pair = Pair::new().await;
    let mut graphs = [pair.graph(0), pair.graph(1)];
    let keys = [key_for(0), key_for(1)];
    let first = [
        (keys[0].as_str(), 3, 100_000),
        (keys[1].as_str(), 5, 101_000),
    ];
    cycle(&mut graphs[0], &first, active(101), 90).await;
    let totals = run_until_emitted(&mut graphs, [active(101), silent(None)], 90, 2).await;
    assert_eq!(totals.iter().map(|row| row.2).sum::<i64>(), 8);

    // The committed cut trails, so only the active node's own progress can fire the timers.
    let timers = run_until_emitted(&mut graphs, [active(120), silent(None)], 101, 2).await;
    assert!(timers.iter().all(|row| row.1 == "inactive"), "{timers:?}");

    let revived = [
        (keys[0].as_str(), 7, 121_000),
        (keys[1].as_str(), 11, 121_000),
    ];
    cycle(&mut graphs[1], &revived, active(121), 101).await;
    let totals = run_until_emitted(&mut graphs, [active(121), active(121)], 101, 2).await;
    assert_eq!(
        totals.iter().map(|row| row.2).sum::<i64>(),
        3 + 5 + 7 + 11,
        "{totals:?}"
    );
}

#[tokio::test]
async fn silent_nodes_close_only_to_the_committed_cut() {
    let pair = Pair::new().await;
    let mut graphs = [pair.graph(0), pair.graph(1)];
    let key = key_for(0);
    cycle(&mut graphs[0], &[(&key, 3, 100_000)], active(100), 90).await;
    run_until_emitted(&mut graphs, [active(100), active(100)], 90, 1).await;

    // Both stop at 120, but the cluster has decided no further than 105: a source revives there.
    let both_silent = [silent(Some(120)), silent(Some(120))];
    let nothing = run_until_emitted(&mut graphs, both_silent, 105, 0).await;
    assert_eq!(nothing, []);
    cycle(&mut graphs[1], &[(&key, 4, 106_000)], active(106), 105).await;
    let update = run_until_emitted(&mut graphs, [silent(Some(120)), active(106)], 105, 1).await;
    assert_eq!(update[0].2, 7, "a row at the committed cut is on time");
}
