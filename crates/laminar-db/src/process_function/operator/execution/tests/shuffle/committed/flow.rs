//! A node that falls behind its peers holds them back instead of failing.

use arrow::array::{ArrayRef, StringArray};
use arrow::compute::concat_batches;
use arrow_schema::{DataType, Field, Schema};

use super::*;

const MEMO_BYTES: usize = 1024 * 1024;

fn with_memo(batch: &RecordBatch, memo_bytes: usize) -> RecordBatch {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("memo", DataType::Utf8, false)));
    let mut columns = batch.columns().to_vec();
    let memos = vec!["m".repeat(memo_bytes); batch.num_rows()];
    let memos: ArrayRef = Arc::new(StringArray::from(memos));
    columns.push(memos);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Whether the node finishes its step without help from the peer.
async fn finishes_alone(graph: &mut OperatorGraph, watermark: i64) -> bool {
    tokio::time::timeout(Duration::from_millis(500), async {
        while !graph.checkpoint_is_quiescent() {
            run_cycle(graph, &rustc_hash::FxHashMap::default(), watermark)
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok()
}

/// Send `row` to the peer until it takes no more. Returns how often it was sent.
async fn fill_the_peer(graph: &mut OperatorGraph, row: RecordBatch, watermark: i64) -> usize {
    let input = source_rows(row);
    for sent in 1..256 {
        run_cycle(graph, &input, watermark).await.unwrap();
        if !finishes_alone(graph, watermark).await {
            return sent;
        }
    }
    panic!("the peer never pushed back");
}

fn graphs_with_memo(pair: &Pair, mut binding: ProcessFunctionDescriptor) -> Vec<OperatorGraph> {
    binding.input_schema = with_memo(&input_batch(&[]), 0).schema();
    let handler = ProcessHandler::Native(Arc::new(AccountActivity));
    bound_graphs(pair, &binding, &handler)
}

#[tokio::test]
async fn a_checkpoint_completes_from_a_send_blocked_on_a_full_peer() {
    let pair = Pair::new().await;
    let mut graphs = graphs_with_memo(&pair, descriptor());
    let row = with_memo(&input_batch(&[(&key_for(1), 1, 100_000)]), MEMO_BYTES);
    let sent = fill_the_peer(&mut graphs[0], row, 100).await;

    // The new watermark follows the rows, so a peer that has it has them all.
    let output = progress(&mut graphs, 101).await;
    let totals = activity_rows(&output[1]);
    assert_eq!(totals.len(), sent);
    assert_eq!(totals.last().unwrap().2, i64::try_from(sent).unwrap());
}

#[tokio::test]
async fn a_checkpoint_takes_rows_of_a_blocked_send_from_behind_due_timers() {
    let pair = Pair::new().await;
    let mut graphs = graphs_with_memo(&pair, one_timer_per_step());
    let last_due = key_for(1);
    let rows = [
        row_of_each_account(100_000),
        input_batch(&[(&last_due, 1, 104_000)]),
    ];
    let rows = concat_batches(&rows[0].schema(), &rows).unwrap();
    leave_timers_due(&mut graphs, with_memo(&rows, 1)).await;

    let row = with_memo(&input_batch(&[(&last_due, 1, 116_000)]), MEMO_BYTES);
    let sent = fill_the_peer(&mut graphs[0], row, 116).await;
    let drained = drain(&mut graphs, 116).await;
    assert!(activity_rows(&drained).iter().all(|row| row.0 != last_due));

    // The new watermark follows the rows, so a peer that has it has them all.
    let output = progress(&mut graphs, 117).await;
    let mut rows = activity_rows(&output[1]);
    rows.retain(|row| row.0 == last_due);
    assert_eq!((rows[0].1.as_str(), rows[0].2), ("inactive", 1));
    let total = i64::try_from(sent).unwrap() + 1;
    let totals = rows[1..].iter().map(|row| row.2).collect::<Vec<_>>();
    assert_eq!(totals, (2..=total).collect::<Vec<_>>());
}
