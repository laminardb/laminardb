use super::transfer::{reach_different_watermarks, LiveTransfer};
use super::*;
use arrow::array::{AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, TimeUnit};
use laminar_core::checkpoint::CheckpointAttempt;
use laminar_sql::parser::EmitClause;
use laminar_sql::translator::WindowOperatorConfig;

fn add_stream(graph: &mut OperatorGraph, name: &str, sql: &str) {
    graph.add_query(name.into(), sql.into(), None, None, None, None, false);
}

/// The rows that the function writes for its input rows, not those of its timers, for one `desk`.
fn add_projection(graph: &mut OperatorGraph, name: &str, desk: &str) {
    let columns = [
        Field::new("desk", DataType::Utf8, false),
        Field::new("account", DataType::Utf8, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ];
    graph.register_intermediate_schema(name, &Arc::new(Schema::new(columns.to_vec())));
    let sql = format!("SELECT '{desk}' AS desk, account, ts FROM activity WHERE kind = 'running'");
    add_stream(graph, name, &sql);
}

fn add_window(graph: &mut OperatorGraph, input: &str) {
    let sql =
        format!("SELECT COUNT(*) AS n FROM {input} GROUP BY TUMBLE(ts, INTERVAL '10' MILLISECOND)");
    let window = WindowOperatorConfig::tumbling("ts".into(), Duration::from_millis(10));
    let emit = Some(EmitClause::OnWindowClose);
    graph.add_query("totals".into(), sql, emit, Some(window), None, None, false);
}

async fn graphs_with_readers(pair: &Pair, add: impl Fn(&mut OperatorGraph)) -> Vec<OperatorGraph> {
    let mut graphs = Vec::new();
    for node in &pair.nodes {
        let handler = ProcessHandler::Native(Arc::new(AccountActivity));
        let mut graph = node.graph(descriptor(), handler);
        graph.register_intermediate_schema("activity", &descriptor().output_schema);
        add(&mut graph);
        graph.take_build_errors().unwrap();
        let graph = graph.initialize_managed_state().await.unwrap();
        graphs.push(
            graph
                .bind_startup_assignment(&node.binding, &node.controller)
                .unwrap(),
        );
    }
    graphs
}

/// Drain in waves, as a checkpoint does, until no node has sent anything since the last one.
async fn drain_exchanges(pair: &Pair, graphs: &mut [OperatorGraph]) {
    let fence = pair.nodes[0].binding.assignment();
    let attempt = CheckpointAttempt::canonical(1);
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let drains = graphs.iter_mut().map(|graph| async move {
        for wave in 0.. {
            let mut had_work = false;
            while !graph.handoff_is_quiescent() {
                let pass = GraphExecutionMode::CheckpointDrain;
                graph
                    .execute_checkpoint_pass(pass, 105, None)
                    .await
                    .unwrap();
                tokio::task::yield_now().await;
                had_work = true;
            }
            let settled = graph
                .align_shuffle_flush_wave(attempt, wave, had_work, 105, fence, deadline, None)
                .await
                .unwrap();
            if wave != 0 && !had_work && !settled.peer_activity {
                break;
            }
        }
    });
    futures::future::join_all(drains).await;
}

/// The nodes are at 105 and 112 ms when each hands one of its keys to the other. Then node 7 reads a
/// row at 107 ms of a key of node 8, and hears that the source of node 8 is at 119 ms. Its readers
/// must not go on to 119 ms before the function on node 8 has taken that row.
async fn read_a_row_after_a_move(add: impl Fn(&mut OperatorGraph)) -> Vec<RecordBatch> {
    let pair = Pair::new().await;
    let mut graphs = graphs_with_readers(&pair, add).await;
    take_a_row_of_each_key(&mut graphs).await;
    reach_different_watermarks(&mut graphs).await;
    drain_exchanges(&pair, &mut graphs).await;
    let cut = SharedCut::write(&pair, &mut graphs).await;
    let owners = [7, 7, 8, 8];
    let target = target_fence(8, owners);
    cut.publish_target([7, 8, 7, 8], &target, owners).await;
    let transfer = LiveTransfer::new(&cut, &target, owners);
    for ((node, graph), acquired) in pair.nodes.iter().zip(&mut graphs).zip([[1], [2]]) {
        let frames = cut.handoff(node, &acquired).await;
        transfer.stage(node, graph, Some(node.binding.clone()), frames);
    }
    transfer.rotate(&pair.nodes).await;

    let none = rustc_hash::FxHashMap::default();
    let mut rows = Vec::new();
    let mut cycle = async |graph: &mut OperatorGraph, input: &_, watermark| {
        let mut output = run_cycle(graph, input, watermark).await.unwrap();
        rows.extend(output.remove("totals").unwrap_or_default());
        tokio::task::yield_now().await;
    };
    for _ in 0..10 {
        cycle(&mut graphs[1], &none, 119).await;
    }
    let row = source_batch(&[(&key_for(2), 1, 107_000)]);
    cycle(&mut graphs[0], &row, 119).await;
    while graphs[0].stream_frontier("activity").unwrap().watermark != Some(119) {
        cycle(&mut graphs[0], &none, 119).await;
    }
    for _ in 0..10 {
        cycle(&mut graphs[0], &none, 119).await;
    }
    while graphs
        .iter()
        .any(|graph| graph.stream_frontier("totals").unwrap().watermark < Some(109))
    {
        for graph in &mut graphs {
            cycle(graph, &none, 119).await;
        }
    }
    rows
}

fn window_totals(rows: &[RecordBatch]) -> Vec<i64> {
    let batches = rows.iter();
    batches
        .flat_map(|batch| batch["n"].as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

#[tokio::test]
async fn a_window_over_a_function_counts_each_row_once_across_a_move() {
    let rows = read_a_row_after_a_move(|graph| add_window(graph, "activity"));
    let rows = tokio::time::timeout(DEADLINE, rows).await.unwrap();
    assert_eq!(window_totals(&rows), [5]);
}

#[tokio::test]
async fn a_window_over_a_projection_of_a_function_counts_each_row_once_across_a_move() {
    let rows = read_a_row_after_a_move(|graph| {
        add_projection(graph, "taken", "any");
        add_window(graph, "taken");
    });
    let rows = tokio::time::timeout(DEADLINE, rows).await.unwrap();
    assert_eq!(window_totals(&rows), [5]);
}

/// Every row has the same `desk`, whose rows node 7 joins.
#[tokio::test]
async fn a_join_over_a_function_matches_each_row_across_a_move() {
    let desk = key_for(0);
    let rows = read_a_row_after_a_move(|graph| {
        add_projection(graph, "earlier", &desk);
        add_projection(graph, "later", &desk);
        add_stream(
            graph,
            "totals",
            "SELECT e.account AS account, e.ts AS ts FROM earlier e JOIN later l \
             ON e.desk = l.desk AND l.ts BETWEEN e.ts AND e.ts + INTERVAL '1' MILLISECOND",
        );
    });
    let rows = tokio::time::timeout(DEADLINE, rows).await.unwrap();
    let matched = rows.iter().flat_map(|batch| {
        let accounts = batch["account"].as_any().downcast_ref::<StringArray>();
        accounts.unwrap().iter().flatten().collect::<Vec<_>>()
    });
    assert_eq!(matched.collect::<Vec<_>>(), [key_for(2)]);
}
