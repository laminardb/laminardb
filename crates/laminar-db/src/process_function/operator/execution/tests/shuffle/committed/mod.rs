use super::*;
use crate::recovery_manager::{ClusterRecoveryTarget, RecoveredState};

mod flow;
mod node_loss;
mod ordering;
#[cfg(not(target_arch = "wasm32"))]
mod peers;
mod readers;
#[cfg(feature = "process-remote")]
mod remote;
mod replay;
mod store;
mod transfer;

use store::SharedCut;

fn source_batch(rows: &[(&str, i64, i64)]) -> rustc_hash::FxHashMap<Arc<str>, Vec<RecordBatch>> {
    source_rows(input_batch(rows))
}

fn source_rows(rows: RecordBatch) -> rustc_hash::FxHashMap<Arc<str>, Vec<RecordBatch>> {
    rustc_hash::FxHashMap::from_iter([(Arc::from("events"), vec![rows])])
}

async fn progress(graphs: &mut [OperatorGraph], watermark: i64) -> Vec<Vec<RecordBatch>> {
    tokio::time::timeout(DEADLINE, async {
        let mut output = vec![Vec::new(); graphs.len()];
        // A graph may be locally quiescent before its peer's send is scheduled. Require the
        // effective output cut as well as drained work before capturing any participant.
        loop {
            for (index, graph) in graphs.iter_mut().enumerate() {
                let emitted = run_cycle(graph, &rustc_hash::FxHashMap::default(), watermark)
                    .await
                    .unwrap();
                if let Some(batches) = emitted.get("activity") {
                    output[index].extend(batches.iter().cloned());
                }
            }
            if graphs.iter_mut().all(|graph| {
                graph.checkpoint_is_quiescent()
                    && !graph.has_deferred_work()
                    && captured_watermark_us(graph) == watermark.saturating_mul(1_000)
            }) {
                return output;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

fn captured_metadata(graph: &mut OperatorGraph) -> serde_json::Value {
    let (whole, _) = materialize(graph.capture_state(u64::MAX).unwrap());
    let (_, metadata) = whole.iter().find(|(name, _)| name == "activity").unwrap();
    serde_json::from_slice(metadata).unwrap()
}

fn captured_watermark_us(graph: &mut OperatorGraph) -> i64 {
    captured_metadata(graph)["watermark_us"].as_i64().unwrap()
}

/// Run each node only until it has taken the watermark, so timers that it made due may be left.
async fn reach(graphs: &mut [OperatorGraph], watermark: i64) -> Vec<RecordBatch> {
    tokio::time::timeout(DEADLINE, async {
        let mut output = Vec::new();
        let mut behind = graphs.iter_mut().collect::<Vec<_>>();
        while !behind.is_empty() {
            for graph in &mut behind {
                let mut emitted = run_cycle(graph, &rustc_hash::FxHashMap::default(), watermark)
                    .await
                    .unwrap();
                output.extend(emitted.remove("activity").unwrap_or_default());
            }
            behind.retain_mut(|graph| {
                !graph.checkpoint_is_quiescent()
                    || captured_watermark_us(graph) != watermark.saturating_mul(1_000)
            });
            tokio::task::yield_now().await;
        }
        output
    })
    .await
    .unwrap()
}

/// Drain two nodes as a checkpoint does, until the second has the watermark of the first, and so the
/// rows that were sent before it.
async fn drain(graphs: &mut [OperatorGraph], watermark: i64) -> Vec<RecordBatch> {
    tokio::time::timeout(DEADLINE, async {
        let mut output = Vec::new();
        loop {
            for graph in graphs.iter_mut() {
                let mut emitted = graph
                    .execute_checkpoint_pass(GraphExecutionMode::CheckpointDrain, watermark, None)
                    .await
                    .unwrap();
                output.extend(emitted.remove("activity").unwrap_or_default());
            }
            if graphs.iter().all(OperatorGraph::checkpoint_is_quiescent) {
                let metadata = captured_metadata(&mut graphs[1]);
                if metadata["shuffle"]["peers"][0][1]["watermark"] == watermark {
                    return output;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

fn bound_graphs(
    pair: &Pair,
    binding: &ProcessFunctionDescriptor,
    handler: &ProcessHandler,
) -> Vec<OperatorGraph> {
    pair.nodes
        .iter()
        .map(|fixture| {
            fixture
                .graph(binding.clone(), handler.clone())
                .bind_startup_assignment(&fixture.binding, &fixture.controller)
                .unwrap()
        })
        .collect()
}

async fn populated(
    pair: &Pair,
    binding: ProcessFunctionDescriptor,
    handler: ProcessHandler,
) -> Vec<OperatorGraph> {
    let mut graphs = bound_graphs(pair, &binding, &handler);
    take_a_row_of_each_key(&mut graphs).await;
    graphs
}

/// Each of two nodes reads the rows of two keys, by 105 ms. The keys have timers at 110 to 113 ms.
async fn take_a_row_of_each_key(graphs: &mut [OperatorGraph]) {
    let keys = [key_for(0), key_for(1), key_for(2), key_for(3)];
    run_cycle(
        &mut graphs[0],
        &source_batch(&[(&keys[0], 7, 100_000), (&keys[1], 11, 101_000)]),
        105,
    )
    .await
    .unwrap();
    run_cycle(
        &mut graphs[1],
        &source_batch(&[(&keys[2], 13, 102_000), (&keys[3], 17, 103_000)]),
        105,
    )
    .await
    .unwrap();
    let emitted = progress(graphs, 105).await;
    assert_eq!(
        emitted
            .iter()
            .flatten()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        4
    );
}

const ACCOUNTS: usize = 40;

/// The `amount` 1 for every account. The first timer of an account is due at 110 ms.
fn row_of_each_account(at_us: i64) -> RecordBatch {
    let accounts = (0..ACCOUNTS).map(|account| format!("account-{account}"));
    let accounts = accounts.collect::<Vec<_>>();
    let rows = accounts.iter().map(|account| (account.as_str(), 1, at_us));
    input_batch(&rows.collect::<Vec<_>>())
}

fn one_timer_per_step() -> ProcessFunctionDescriptor {
    let mut binding = descriptor();
    binding.limits.max_timer_callbacks_per_step = 1;
    binding
}

/// Give every row's account a timer, and stop as soon as those are due. A node that fires one timer
/// in a step leaves most of them. Returns what the nodes published for due timers.
async fn leave_timers_due(graphs: &mut [OperatorGraph], rows: RecordBatch) -> Vec<RecordBatch> {
    let expected = rows.num_rows();
    run_cycle(&mut graphs[0], &source_rows(rows), 105)
        .await
        .unwrap();
    assert_eq!(
        totals(&progress(graphs, 105).await.concat()).len(),
        expected
    );
    reach(graphs, 115).await
}

fn target_fence(version: u64, owners: [u64; 4]) -> CheckpointAssignmentFence {
    let participants = owners
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|node| CheckpointParticipant {
            node_id: node,
            boot_incarnation: Uuid::from_u128(u128::from(node)),
        })
        .collect();
    CheckpointAssignmentFence::from_owner_map(version, &owners, participants).unwrap()
}

async fn target_nodes(
    pair: &Pair,
    fence: &CheckpointAssignmentFence,
    owners: [u64; 4],
) -> Vec<Fixture> {
    let mut nodes = Vec::new();
    for participant in &fence.participants {
        nodes.push(
            Fixture::for_assignment(
                Arc::clone(&pair.nodes[0].authority),
                NodeId(participant.node_id),
                fence.clone(),
                owners,
                4,
                Duration::from_secs(60),
            )
            .await,
        );
    }
    for sender in &nodes {
        for receiver in &nodes {
            if sender.scope.self_id != receiver.scope.self_id {
                sender.scope.sender.register_peer(
                    receiver.scope.self_id.0,
                    receiver.scope.receiver.local_addr(),
                );
            }
        }
    }
    nodes
}

/// Lose the nodes of `graphs`, and restore their cut on the owners 7, 9, 8 and 9. The graphs use the
/// nodes.
async fn restore_on_new_owners(
    pair: &Pair,
    cut: &SharedCut,
    graphs: Vec<OperatorGraph>,
    binding: &ProcessFunctionDescriptor,
    handler: &ProcessHandler,
) -> (Vec<Fixture>, Vec<OperatorGraph>) {
    for node in &pair.nodes {
        node.controller.fence_process_lease();
    }
    drop(graphs);

    let owners = [7, 9, 8, 9];
    let fence = target_fence(8, owners);
    let nodes = target_nodes(pair, &fence, owners).await;
    cut.publish_target([7, 8, 7, 8], &fence, owners).await;
    let mut restored = Vec::new();
    for node in &nodes {
        let recovered = cut.recover(node).await.unwrap();
        restored.push(restore_graph(node, &recovered, binding.clone(), handler.clone()).unwrap());
    }
    (nodes, restored)
}

fn restore_graph(
    fixture: &Fixture,
    recovered: &RecoveredState,
    binding: ProcessFunctionDescriptor,
    handler: ProcessHandler,
) -> Result<OperatorGraph, DbError> {
    let graph = fixture.graph(binding, handler);
    let graph = if recovered.reassigned {
        graph
            .restore_reassigned_vnode_state(
                recovered.committed.assignment_fence.as_ref().unwrap(),
                &recovered.predecessor_owners,
                fixture.binding.assignment(),
                &recovered.state_frames,
            )?
            .0
    } else {
        let mut whole = Vec::new();
        let mut vnodes = Vec::new();
        for frame in &recovered.state_frames {
            match &frame.key {
                laminar_core::checkpoint::StateFrameKey::OperatorWhole { operator_id } => {
                    whole.push((
                        operator_id.strip_prefix("graph:").unwrap().to_owned(),
                        frame.payload.clone(),
                    ));
                }
                laminar_core::checkpoint::StateFrameKey::Vnode { operator_id, vnode } => {
                    vnodes.push((
                        operator_id.strip_prefix("graph:").unwrap().to_owned(),
                        u32::from(*vnode),
                        frame.payload.clone(),
                    ));
                }
            }
        }
        graph.restore_state_frames(&whole, &vnodes, 4)?.0
    };
    graph.bind_startup_assignment(&fixture.binding, &fixture.controller)
}
