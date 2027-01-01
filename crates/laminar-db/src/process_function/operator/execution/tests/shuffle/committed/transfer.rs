use super::*;
use crate::recovery_manager::RecoveredStateFrame;
use crate::vnode_transition_staging::{
    InstalledVnodeStateHandle, PendingVnodeTransition, PendingVnodeTransitionHandle,
};
use laminar_core::checkpoint::StateFrameKey;

/// Moves vnodes between running graphs from a committed cut.
pub(super) struct LiveTransfer<'a> {
    cut: &'a SharedCut,
    target: &'a CheckpointAssignmentFence,
    owners: [u64; 4],
    rotation: Arc<tokio::sync::RwLock<()>>,
}

pub(super) struct StagedTransfer {
    installed: InstalledVnodeStateHandle,
    pending: PendingVnodeTransitionHandle,
}

impl<'a> LiveTransfer<'a> {
    pub(super) fn new(
        cut: &'a SharedCut,
        target: &'a CheckpointAssignmentFence,
        owners: [u64; 4],
    ) -> Self {
        Self {
            cut,
            target,
            owners,
            rotation: Arc::default(),
        }
    }

    /// Move vnodes between both nodes of `pair`, where each graph acquires those of `acquired`.
    pub(super) async fn between_running_nodes<const N: usize>(
        cut: &SharedCut,
        pair: &Pair,
        graphs: &mut [OperatorGraph],
        owners: [u64; 4],
        acquired: [[u32; N]; 2],
    ) -> Vec<StagedTransfer> {
        let target = target_fence(8, owners);
        cut.publish_target([7, 8, 7, 8], &target, owners).await;
        let transfer = LiveTransfer::new(cut, &target, owners);
        let mut staged = Vec::new();
        for ((node, graph), acquired) in pair.nodes.iter().zip(graphs).zip(acquired) {
            let frames = cut.handoff(node, &acquired).await;
            staged.push(transfer.stage(node, graph, Some(node.binding.clone()), frames));
        }
        transfer.rotate(&pair.nodes).await;
        staged
    }

    /// `installed` is what the node held at the cut: nothing for a node that joins.
    pub(super) fn stage(
        &self,
        node: &Fixture,
        graph: &mut OperatorGraph,
        installed: Option<InstalledVnodeStateBinding>,
        frames: Vec<RecoveredStateFrame>,
    ) -> StagedTransfer {
        let pending = PendingVnodeTransition::assignment_change(
            self.cut.fence.clone(),
            &[NodeId(7), NodeId(8), NodeId(7), NodeId(8)],
            self.target.clone(),
            &self.owners.map(NodeId),
            CheckpointParticipant {
                node_id: node.scope.self_id.0,
                boot_incarnation: node.scope.sender.incarnation(),
            },
            PipelineIdentity::empty(),
            frames,
            Vec::new(),
            None,
        )
        .unwrap();
        let staged = StagedTransfer {
            installed: Arc::new(parking_lot::Mutex::new(installed)),
            pending: Arc::new(parking_lot::Mutex::new(Some(Arc::new(pending)))),
        };
        graph.set_installed_vnode_state_handle(Arc::clone(&staged.installed));
        graph.set_pending_vnode_transition_handle(Arc::clone(&staged.pending));
        graph.set_rotation_execution_fence(Arc::clone(&self.rotation));
        staged
    }

    /// Give every node that held vnodes at the cut the target assignment.
    pub(super) async fn rotate(&self, nodes: &[Fixture]) {
        let _rotation = self.rotation.write().await;
        for node in nodes {
            node.scope
                .registry
                .set_assignment_and_version(Arc::from(self.owners.map(NodeId)), 8);
            node.scope
                .sender
                .install_assignment_fence(self.target, &self.owners)
                .unwrap();
            node.scope
                .receiver
                .install_assignment_fence(self.target, &self.owners)
                .unwrap();
            node.scope.sender.set_recovery_gen(4);
            node.scope.receiver.set_recovery_gen(4);
        }
    }
}

#[tokio::test]
async fn committed_shared_cut_restores_rescaled_owners_with_state_timers_and_source_positions() {
    let pair = Pair::new().await;
    let mut original = populated(
        &pair,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .await;
    let cut = SharedCut::persist(&pair, &mut original).await;
    for node in &pair.nodes {
        node.controller.fence_process_lease();
    }
    drop(original);
    let owners = [7, 9, 8, 9];
    let fence = target_fence(8, owners);
    let nodes = target_nodes(&pair, &fence, owners).await;
    cut.publish_target([7, 8, 7, 8], &fence, owners).await;
    let mut graphs = Vec::new();
    for node in &nodes {
        let recovered = cut.recover(node).await.unwrap();
        assert!(recovered.reassigned);
        assert_eq!(recovered.checkpoint_watermark(), Some(105));
        assert_eq!(
            recovered.source_offsets()["events"].offsets,
            std::collections::HashMap::from([
                ("partition-7".into(), "2".into()),
                ("partition-8".into(), "2".into())
            ])
        );
        for frame in &recovered.state_frames {
            if let StateFrameKey::Vnode { vnode, .. } = frame.key {
                assert_eq!(frame.participant_id, [7, 8, 7, 8][usize::from(vnode)]);
                assert_eq!(owners[usize::from(vnode)], node.scope.self_id.0);
            }
        }
        graphs.push(
            restore_graph(
                node,
                &recovered,
                descriptor(),
                ProcessHandler::Native(Arc::new(AccountActivity)),
            )
            .unwrap(),
        );
    }
    assert!(progress(&mut graphs, 105).await.iter().all(Vec::is_empty));
    let timers = progress(&mut graphs, 115).await;
    let mut rows = timers
        .iter()
        .flat_map(|output| activity_rows(output))
        .collect::<Vec<_>>();
    rows.sort();
    let mut expected = (0..4)
        .map(|vnode| {
            (
                key_for(vnode),
                "inactive".into(),
                [7, 11, 13, 17][vnode as usize],
                false,
                110_000 + i64::from(vnode) * 1_000,
            )
        })
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(rows, expected);
    for (node, output) in nodes.iter().zip(&timers) {
        for row in activity_rows(output) {
            let vnode =
                laminar_core::shuffle::row_vnodes(&input_batch(&[(&row.0, 1, 120_000)]), &[0], 4)
                    .unwrap()[0];
            assert_eq!(owners[vnode as usize], node.scope.self_id.0);
        }
    }
    assert!(progress(&mut graphs, 115).await.iter().all(Vec::is_empty));
}

#[tokio::test]
async fn live_graph_transfer_publishes_committed_donor_state_and_replaces_execution_authority() {
    let pair = Pair::new().await;
    let mut graphs = populated(
        &pair,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .await;
    let cut = SharedCut::persist(&pair, &mut graphs).await;
    let owners = [8, 7, 8, 7];
    let acquired = [[1, 3], [0, 2]];
    let staged =
        LiveTransfer::between_running_nodes(&cut, &pair, &mut graphs, owners, acquired).await;
    assert!(progress(&mut graphs, 105).await.iter().all(Vec::is_empty));
    for (index, graph) in graphs.iter_mut().enumerate() {
        assert!(staged[index].pending.lock().is_none());
        assert!(staged[index]
            .installed
            .lock()
            .as_ref()
            .unwrap()
            .matches(&target_fence(8, owners), &PipelineIdentity::empty()));
        let (whole, vnodes) = materialize(graph.capture_state(1024 * 1024).unwrap());
        assert!(vnodes
            .iter()
            .all(|(_, vnode, _)| owners[*vnode as usize] == pair.nodes[index].scope.self_id.0));
        let metadata: serde_json::Value = serde_json::from_slice(&whole[0].1).unwrap();
        assert_eq!(metadata["shuffle"]["assignment_version"], 8);
    }
    let timers = progress(&mut graphs, 115).await;
    let mut totals = timers
        .iter()
        .flat_map(|output| activity_rows(output))
        .map(|row| row.2)
        .collect::<Vec<_>>();
    totals.sort_unstable();
    assert_eq!(totals, [7, 11, 13, 17]);
    let keys = [key_for(0), key_for(1), key_for(2), key_for(3)];
    run_cycle(
        &mut graphs[0],
        &source_batch(
            &keys
                .iter()
                .map(|key| (key.as_str(), 1, 120_000))
                .collect::<Vec<_>>(),
        ),
        120,
    )
    .await
    .unwrap();
    let output = progress(&mut graphs, 120).await;
    let mut totals = output
        .iter()
        .flat_map(|output| activity_rows(output))
        .map(|row| row.2)
        .collect::<Vec<_>>();
    totals.sort_unstable();
    assert_eq!(totals, [8, 12, 14, 18]);
}

#[tokio::test]
async fn a_node_that_joins_takes_over_keys_without_a_restart() {
    let native = || ProcessHandler::Native(Arc::new(AccountActivity));
    let pair = Pair::new().await;
    let mut graphs = populated(&pair, descriptor(), native()).await;
    let cut = SharedCut::persist(&pair, &mut graphs).await;
    let owners = [9, 8, 7, 8];
    let target = target_fence(8, owners);
    cut.publish_target([7, 8, 7, 8], &target, owners).await;
    let joining = Fixture::for_assignment(
        Arc::clone(&pair.nodes[0].authority),
        NodeId(9),
        target.clone(),
        owners,
        4,
        Duration::from_secs(60),
    )
    .await;
    for node in &pair.nodes {
        let peer = &node.scope;
        peer.sender
            .register_peer(9, joining.scope.receiver.local_addr());
        joining
            .scope
            .sender
            .register_peer(peer.self_id.0, peer.receiver.local_addr());
    }

    let transfer = LiveTransfer::new(&cut, &target, owners);
    for (node, graph) in pair.nodes.iter().zip(&mut graphs) {
        let installed = Some(node.binding.clone());
        transfer.stage(node, graph, installed, Vec::new());
    }
    let mut graph = joining.graph(descriptor(), native());
    let frames = cut.handoff(&joining, &[0]).await;
    transfer.stage(&joining, &mut graph, None, frames);
    graphs.push(graph);
    transfer.rotate(&pair.nodes).await;

    assert!(progress(&mut graphs, 105).await.iter().all(Vec::is_empty));
    let row = source_batch(&[(&key_for(0), 1, 106_000)]);
    run_cycle(&mut graphs[1], &row, 106).await.unwrap();
    let updates = progress(&mut graphs, 106).await;
    let updates = updates.iter().map(|output| totals(output));
    assert_eq!(updates.collect::<Vec<_>>(), [vec![], vec![], vec![8]]);
}

#[tokio::test]
async fn committed_restore_rejects_missing_wrong_and_inconsistent_donor_metadata() {
    let pair = Pair::new().await;
    let mut original = populated(
        &pair,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .await;
    let cut = SharedCut::persist(&pair, &mut original).await;
    for node in &pair.nodes {
        node.controller.fence_process_lease();
    }
    let owners = [9; 4];
    let target = target_fence(8, owners);
    let nodes = target_nodes(&pair, &target, owners).await;
    cut.publish_target([7, 8, 7, 8], &target, owners).await;
    for case in 0..5 {
        let mut recovered = cut.recover(&nodes[0]).await.unwrap();
        let position = recovered
            .state_frames
            .iter()
            .position(|frame| {
                frame.participant_id == 8
                    && matches!(frame.key, StateFrameKey::OperatorWhole { .. })
            })
            .unwrap();
        if case == 0 {
            recovered.state_frames.remove(position);
        } else {
            let frame = &mut recovered.state_frames[position];
            let mut metadata: serde_json::Value = serde_json::from_slice(&frame.payload).unwrap();
            match case {
                1 => metadata["shuffle"]["assignment_version"] = serde_json::json!(8),
                2 => metadata["shuffle"]["self_id"] = serde_json::json!(7),
                3 => metadata["shuffle"]["peers"][0][0] = serde_json::json!(9),
                4 => metadata["shuffle"] = serde_json::Value::Null,
                _ => unreachable!(),
            }
            frame.payload = bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap());
        }
        assert!(
            restore_graph(
                &nodes[0],
                &recovered,
                descriptor(),
                ProcessHandler::Native(Arc::new(AccountActivity))
            )
            .is_err(),
            "case {case}"
        );
    }
    let recovered = cut.recover(&nodes[0]).await.unwrap();
    let mut graph = restore_graph(
        &nodes[0],
        &recovered,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .unwrap();
    let output = run_cycle(&mut graph, &rustc_hash::FxHashMap::default(), 115)
        .await
        .unwrap();
    let mut totals = activity_rows(&output["activity"])
        .into_iter()
        .map(|row| row.2)
        .collect::<Vec<_>>();
    totals.sort_unstable();
    assert_eq!(totals, [7, 11, 13, 17]);
}

#[tokio::test]
async fn a_rescale_leaves_each_key_at_the_watermark_of_its_donor() {
    let pair = Pair::new().await;
    let mut original = populated(
        &pair,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .await;
    let cut = SharedCut::persist(&pair, &mut original).await;
    for node in &pair.nodes {
        node.controller.fence_process_lease();
    }
    let owners = [9; 4];
    let target = target_fence(8, owners);
    let nodes = target_nodes(&pair, &target, owners).await;
    cut.publish_target([7, 8, 7, 8], &target, owners).await;
    let mut recovered = cut.recover(&nodes[0]).await.unwrap();
    let trailing_donor = recovered
        .state_frames
        .iter_mut()
        .find(|frame| {
            frame.participant_id == 8 && matches!(frame.key, StateFrameKey::OperatorWhole { .. })
        })
        .unwrap();
    let mut metadata: serde_json::Value = serde_json::from_slice(&trailing_donor.payload).unwrap();
    metadata["watermark_us"] = serde_json::json!(103_000);
    metadata["shuffle"]["local"]["watermark"] = serde_json::json!(103);
    metadata["shuffle"]["effective"]["watermark"] = serde_json::json!(103);
    trailing_donor.payload = bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap());

    let mut graph = restore_graph(
        &nodes[0],
        &recovered,
        descriptor(),
        ProcessHandler::Native(Arc::new(AccountActivity)),
    )
    .unwrap();
    let keys = [key_for(0), key_for(1)];
    let rows = keys.each_ref().map(|key| (key.as_str(), 1, 103_500));
    let output = run_cycle(&mut graph, &source_batch(&rows), 104)
        .await
        .unwrap();
    assert_eq!(
        totals(&output["activity"]),
        [12],
        "on time only for the key of the donor that was behind"
    );
}

#[tokio::test]
async fn timers_due_at_a_committed_cut_fire_once_on_their_new_owners() {
    let binding = one_timer_per_step();
    let handler = ProcessHandler::Native(Arc::new(AccountActivity));
    let pair = Pair::new().await;
    let mut original = populated(&pair, binding.clone(), handler.clone()).await;
    let mut fired = totals(&reach(&mut original, 115).await);
    assert_eq!(fired.len(), 2, "each node still has a due timer");
    let cut = SharedCut::persist(&pair, &mut original).await;
    let (_nodes, mut graphs) =
        restore_on_new_owners(&pair, &cut, original, &binding, &handler).await;
    for output in progress(&mut graphs, 115).await {
        fired.extend(totals(&output));
    }
    fired.sort_unstable();
    assert_eq!(fired, [7, 11, 13, 17]);
    assert!(progress(&mut graphs, 120).await.iter().all(Vec::is_empty));
}

/// Two running nodes whose drain keeps a row of most accounts behind a due timer, and what they
/// published before.
async fn rows_behind_due_timers(pair: &Pair) -> (Vec<OperatorGraph>, Vec<RecordBatch>) {
    let handler = ProcessHandler::Native(Arc::new(AccountActivity));
    let mut graphs = bound_graphs(pair, &one_timer_per_step(), &handler);
    let mut published = leave_timers_due(&mut graphs, row_of_each_account(100_000)).await;
    let rows = source_rows(row_of_each_account(116_000));
    let mut taken = run_cycle(&mut graphs[0], &rows, 116).await.unwrap();
    published.extend(taken.remove("activity").unwrap_or_default());
    published.extend(drain(&mut graphs, 116).await);
    let applied = activity_rows(&published);
    let applied = applied.iter().filter(|row| row.1 == "running").count();
    assert!(applied < ACCOUNTS / 2, "{applied}");
    (graphs, published)
}

/// Every account fired its timer and then took the row behind it, each once.
fn assert_rows_followed_their_timers(published: &[RecordBatch]) {
    let mut accounts = std::collections::BTreeMap::<String, Vec<(String, i64)>>::new();
    for (account, kind, total, ..) in activity_rows(published) {
        accounts.entry(account).or_default().push((kind, total));
    }
    assert_eq!(accounts.len(), ACCOUNTS);
    let expected = [("inactive".to_owned(), 1), ("running".to_owned(), 2)];
    for (account, rows) in accounts {
        assert_eq!(rows, expected, "{account}");
    }
}

#[tokio::test]
async fn rows_behind_due_timers_are_restored_to_the_new_owners_of_their_keys() {
    let pair = Pair::new().await;
    let (mut original, mut published) = rows_behind_due_timers(&pair).await;
    let cut = SharedCut::persist(&pair, &mut original).await;
    let handler = ProcessHandler::Native(Arc::new(AccountActivity));
    let (_nodes, mut graphs) =
        restore_on_new_owners(&pair, &cut, original, &one_timer_per_step(), &handler).await;
    published.extend(progress(&mut graphs, 116).await.concat());
    assert_rows_followed_their_timers(&published);
}

#[tokio::test]
async fn rows_behind_due_timers_move_between_running_nodes() {
    let pair = Pair::new().await;
    let (mut graphs, mut published) = rows_behind_due_timers(&pair).await;
    let cut = SharedCut::persist(&pair, &mut graphs).await;
    let owners = [8, 7, 8, 7];
    let acquired = [[1, 3], [0, 2]];
    LiveTransfer::between_running_nodes(&cut, &pair, &mut graphs, owners, acquired).await;
    published.extend(progress(&mut graphs, 116).await.concat());
    assert_rows_followed_their_timers(&published);
    // Rows that left a node no longer hold back its output.
    for graph in &graphs {
        let output = graph.stream_frontier("activity").unwrap();
        assert_eq!(output.watermark, Some(116));
    }
}

/// The sources of both nodes go silent, and the nodes hear of different committed cuts: node 7, with
/// the keys 0 and 2, stays at 105 ms, and node 8, with the keys 1 and 3, gets to 112 ms.
pub(super) async fn reach_different_watermarks(graphs: &mut [OperatorGraph]) -> Vec<RecordBatch> {
    let mut output = Vec::new();
    tokio::time::timeout(DEADLINE, async {
        loop {
            let mut have_arrived = true;
            for (graph, [committed, of_peer]) in graphs.iter_mut().zip([[105, 112], [112, 105]]) {
                let silent = InputFrontier {
                    watermark: Some(120),
                    idle: true,
                };
                let input = rustc_hash::FxHashMap::default();
                let mut emitted = run_cycle_from(graph, &input, silent, committed)
                    .await
                    .unwrap();
                output.extend(emitted.remove("activity").unwrap_or_default());
                have_arrived &= graph.checkpoint_is_quiescent() && !graph.has_deferred_work();
                if have_arrived {
                    let metadata = captured_metadata(graph);
                    let peer = &metadata["shuffle"]["peers"][0][1];
                    have_arrived = metadata["watermark_us"] == committed * 1_000
                        && peer["watermark"] == of_peer
                        && peer["idle"] == true;
                }
            }
            if have_arrived {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("each node reaches its own watermark");
    output
}

/// Key 1 fired its timer at 111 ms, before the move. A node that went back to 105 ms with it would
/// take this row, which was late already.
#[tokio::test]
async fn a_late_row_stays_late_after_its_key_moved_to_a_node_behind() {
    let pair = Pair::new().await;
    let handler = ProcessHandler::Native(Arc::new(AccountActivity));
    let mut graphs = populated(&pair, descriptor(), handler).await;
    let fired = reach_different_watermarks(&mut graphs).await;
    assert_eq!(totals(&fired), [11]);
    let cut = SharedCut::persist(&pair, &mut graphs).await;
    // Each node keeps one of its keys and takes over one of the other's.
    let owners = [7, 7, 8, 8];
    LiveTransfer::between_running_nodes(&cut, &pair, &mut graphs, owners, [[1], [2]]).await;

    let keys = [key_for(0), key_for(1), key_for(2), key_for(3)];
    let at_108 = keys.iter().map(|key| (key.as_str(), 1, 108_000));
    let rows = source_batch(&at_108.collect::<Vec<_>>());
    run_cycle(&mut graphs[0], &rows, 106).await.unwrap();
    let mut taken = totals(&progress(&mut graphs, 106).await.concat());
    taken.sort_unstable();
    assert_eq!(taken, [8, 14], "only the keys of the node that was behind");

    // The next checkpoint saves how far both keys of the node ahead were, moved or kept.
    for (graph, ahead) in graphs.iter_mut().zip([1, 3]) {
        let (_, vnodes) = materialize(graph.capture_state(4 * 1024 * 1024).unwrap());
        let saves_112_ms = |frame: &[u8]| frame.windows(6).any(|text| text == b"112000");
        let ahead_vnodes = vnodes.iter().filter(|(_, _, frame)| saves_112_ms(frame));
        let ahead_vnodes = ahead_vnodes.map(|(_, vnode, _)| *vnode).collect::<Vec<_>>();
        assert_eq!(ahead_vnodes, [ahead]);
    }
}
