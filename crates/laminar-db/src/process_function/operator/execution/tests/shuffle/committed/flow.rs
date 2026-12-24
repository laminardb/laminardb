//! A node that falls behind its peers holds them back instead of failing.

use arrow::array::{ArrayRef, StringArray};
use arrow_schema::{DataType, Field, Schema};

use super::*;

const MEMO_BYTES: usize = 1024 * 1024;

fn with_memo(batch: &RecordBatch) -> RecordBatch {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("memo", DataType::Utf8, false)));
    let mut columns = batch.columns().to_vec();
    let memo: ArrayRef = Arc::new(StringArray::from(vec!["m".repeat(MEMO_BYTES)]));
    columns.push(memo);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Whether the node finishes its step without help from the peer.
async fn finishes_alone(graph: &mut OperatorGraph) -> bool {
    tokio::time::timeout(Duration::from_millis(500), async {
        while !graph.checkpoint_is_quiescent() {
            run_cycle(graph, &rustc_hash::FxHashMap::default(), 100)
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok()
}

#[tokio::test]
async fn a_checkpoint_completes_from_a_send_blocked_on_a_full_peer() {
    let pair = Pair::new().await;
    let row = with_memo(&input_batch(&[(&key_for(1), 1, 100_000)]));
    let mut binding = descriptor();
    binding.input_schema = row.schema();
    let mut graphs = Vec::new();
    for node in &pair.nodes {
        let handler = ProcessHandler::Native(Arc::new(AccountActivity));
        let graph = node.graph(binding.clone(), handler);
        graphs.push(
            graph
                .bind_startup_assignment(&node.binding, &node.controller)
                .unwrap(),
        );
    }

    let mut sent = 0;
    loop {
        assert!(sent < 256, "the peer never pushed back");
        let input = rustc_hash::FxHashMap::from_iter([(Arc::from("events"), vec![row.clone()])]);
        run_cycle(&mut graphs[0], &input, 100).await.unwrap();
        sent += 1;
        if !finishes_alone(&mut graphs[0]).await {
            break;
        }
    }

    // The new watermark follows the rows, so a peer that has it has them all.
    let output = progress(&mut graphs, 101).await;
    let totals = activity_rows(&output[1]);
    assert_eq!(totals.len(), sent);
    assert_eq!(totals.last().unwrap().2, i64::try_from(sent).unwrap());
}
