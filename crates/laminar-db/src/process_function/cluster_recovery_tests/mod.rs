//! Public process bindings owned by database startup, checkpoint and recovery rounds.
//! Test control and shared storage are in memory; owner-local output observation is private.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use futures::FutureExt as _;
use laminar_core::checkpoint::{CommittedCheckpointIndex, CommittedCheckpointRef};
use laminar_core::cluster::control::{
    AssignmentSnapshot, AssignmentSnapshotStore, ClusterController, RecoverPhase,
    RecoveryAnnouncement,
};
use laminar_core::cluster::discovery::NodeId;
use laminar_core::state::{NodeId as StateNodeId, VnodeRegistry};

use super::each_activation::{Activation, EachActivation, Proposal};
use super::named_output_tests::{letters, triage_descriptor, Triage};
use super::tests::{
    activity_rows, descriptor, input_batch, output_row, received_rows, wait_until, AccountActivity,
    SlowTicks, TICK_US,
};
#[cfg(feature = "process-remote")]
use super::ProcessRuntime;
use super::{NativeProcessFunction, ProcessFunctionDescriptor, ProcessHandler, TimerOperation};
use crate::{DbError, LaminarDB};

mod runtime;
pub(crate) mod source;

const DEADLINE: Duration = Duration::from_secs(40);
type ActivityRow = (String, String, i64, bool, i64);

struct ObservedActivity {
    callbacks: Arc<parking_lot::Mutex<Vec<Activation>>>,
    fail: Arc<AtomicBool>,
}

impl EachActivation for ObservedActivity {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let mut observed = self.callbacks.lock();
        assert!(observed.len() < 64);
        observed.push(activation.clone());
        drop(observed);
        if activation.amount == Some(1) && self.fail.swap(false, Ordering::AcqRel) {
            return Err(DbError::StatefulOperatorPartialApply(
                "cluster process qualification fault".into(),
            ));
        }
        AccountActivity.activate(activation)
    }
}

fn key_for(vnode: u32, label: &str) -> String {
    (0..1_000)
        .map(|index| format!("{label}-{index}"))
        .find(|key| {
            laminar_core::shuffle::row_vnodes(&input_batch(&[(key, 0, 100_000)]), &[0], 2).unwrap()
                [0]
                == vnode
        })
        .unwrap()
}

fn script() -> Arc<[RecordBatch]> {
    let threshold_account = key_for(0, "a");
    let peer_account = key_for(1, "b");
    let fault_account = key_for(0, "c");
    let later_account = key_for(1, "d");
    let watermark_account = key_for(0, "e");
    Arc::from(vec![
        input_batch(&[(&threshold_account, 60, 100_000)]),
        input_batch(&[(&peer_account, 7, 105_000)]),
        input_batch(&[(&threshold_account, 50, 108_000)]),
        input_batch(&[(&peer_account, 13, 107_000)]),
        input_batch(&[(&fault_account, 1, 125_000)]),
        input_batch(&[(&later_account, 2, 145_000)]),
        input_batch(&[(&watermark_account, 0, 165_000)]),
    ])
}

impl runtime::Rig {
    fn available(&self, prefix: u64) {
        for peer in &self.peers {
            peer.probe.available.store(prefix, Ordering::Release);
        }
    }

    async fn commit_prefix(&mut self) -> (CommittedCheckpointRef, CommittedCheckpointIndex) {
        self.available(2);
        wait_until(|| self.output_ready(2)).await;
        let committed = self.commit_source_cut("2", 104).await;
        assert_eq!(committed.1.checkpoint_id, 1);
        self.callbacks.lock().clear();
        self.output.clear();
        committed
    }

    async fn commit_source_cut(
        &self,
        cursor: &str,
        watermark: i64,
    ) -> (CommittedCheckpointRef, CommittedCheckpointIndex) {
        let result = self.peers[0]
            .db
            .as_ref()
            .unwrap()
            .checkpoint_with_timeout(DEADLINE)
            .await
            .unwrap();
        assert!(result.success, "{result:?}");
        let authority = self.peers[0].controller.checkpoint_authority().unwrap();
        let (outcome, index) = authority
            .cluster_outcome_with_committed_checkpoint(result.epoch)
            .await
            .unwrap()
            .unwrap();
        let index = index.unwrap();
        let reference = outcome.committed_checkpoint.unwrap();
        assert_eq!(index.source_offsets["events"].offsets["cursor"], cursor);
        assert_eq!(
            index.source_offsets["events"].input_channels.as_deref(),
            Some([source::CHANNEL.to_vec()].as_slice())
        );
        let physical = index
            .channel_progress
            .iter()
            .filter(|progress| {
                progress.input_channel != laminar_core::checkpoint::SINGLETON_WATERMARK_CHANNEL
            })
            .collect::<Vec<_>>();
        assert_eq!(physical.len(), 1);
        assert_eq!(physical[0].source_name, "events");
        assert_eq!(physical[0].participant_id, 7);
        assert_eq!(physical[0].input_channel, source::CHANNEL);
        assert_eq!(physical[0].watermark, Some(watermark));
        assert!(!physical[0].idle);
        assert_eq!(index.channel_progress.len(), self.peers.len());
        for marker in index
            .channel_progress
            .iter()
            .filter(|progress| progress.participant_id != 7)
        {
            assert_eq!(marker.source_name, "events");
            assert_eq!(
                marker.input_channel,
                laminar_core::checkpoint::SINGLETON_WATERMARK_CHANNEL
            );
            assert!(marker.idle);
        }
        assert_eq!(index.participants.len(), self.peers.len());
        assert_eq!(
            index.assignment_fence.as_ref(),
            Some(&self.assignment.assignment_fence().unwrap())
        );
        (reference, index)
    }

    async fn finish_suffix(&mut self) {
        self.available(5);
        wait_until(|| self.output_ready(5) || self.output.len() >= 3).await;
        // A recovered node that owns no source channel holds timers back until a checkpoint's
        // barrier reports its empty inventory.
        let (_, index) = self.commit_source_cut("5", 124).await;
        assert_eq!(index.checkpoint_id, 2);
        wait_until(|| self.output_ready(5)).await;
        for (prefix, outputs) in [(6, 7), (7, 9)] {
            self.available(prefix);
            wait_until(|| self.output_ready(outputs)).await;
        }
        let (_, index) = self.commit_source_cut("7", 164).await;
        assert_eq!(index.checkpoint_id, 3);
        assert!(self.output_ready(9));
    }

    async fn replay_after_fault(
        &mut self,
        reference: &CommittedCheckpointRef,
        index: &CommittedCheckpointIndex,
    ) {
        for peer in &self.peers {
            peer.db
                .as_ref()
                .unwrap()
                .enable_coordinated_recovery()
                .unwrap();
        }
        self.available(4);
        wait_until(|| self.output_ready(2)).await;
        for peer in &self.peers {
            peer.probe.hold.store(true, Ordering::Release);
        }
        self.fail.store(true, Ordering::Release);
        self.available(5);
        wait_until(|| {
            self.peers
                .iter()
                .all(|peer| peer.probe.starts.lock().len() == 2)
        })
        .await;
        let start = self.validate_held_restore(reference, index).await;
        for peer in &self.peers {
            peer.probe.hold.store(false, Ordering::Release);
        }
        wait_until(|| {
            self.peers
                .iter()
                .all(|peer| !peer.db.as_ref().unwrap().cluster_intake_fenced())
        })
        .await;
        let release = self.peers[0]
            .controller
            .latest_committed_recover_release()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            release,
            RecoveryAnnouncement {
                round: start.round,
                phase: RecoverPhase::ReleaseCommitted { epoch: index.epoch }
            }
        );
        for peer in &self.peers {
            let installed = peer
                .db
                .as_ref()
                .unwrap()
                .installed_vnode_state
                .lock()
                .clone()
                .unwrap();
            assert_eq!(
                installed.assignment(),
                index.assignment_fence.as_ref().unwrap()
            );
            assert!(installed.matches(
                index.assignment_fence.as_ref().unwrap(),
                &index.pipeline_identity
            ));
        }
        self.finish_suffix().await;
    }

    async fn validate_held_restore(
        &mut self,
        reference: &CommittedCheckpointRef,
        index: &CommittedCheckpointIndex,
    ) -> RecoveryAnnouncement {
        let start = self.peers[0]
            .controller
            .observe_recover_control()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(start.phase, RecoverPhase::Start { epoch: index.epoch });
        assert_eq!(
            start.round.assignment_fence,
            self.assignment.assignment_fence().unwrap()
        );
        assert!(start
            .round
            .faults
            .iter()
            .any(|fault| fault.reporter == NodeId(7)));
        for peer in &self.peers {
            let resume = peer.probe.starts.lock()[1].clone();
            assert_eq!(resume.cursor, 2);
            assert_eq!(resume.assignment, self.assignment.version);
            assert_eq!(resume.channels, vec![source::CHANNEL.to_vec()]);
            assert!(peer.db.as_ref().unwrap().cluster_intake_fenced());
            assert!(peer.controller.is_recovering());
        }
        let authority = self.peers[0].controller.checkpoint_authority().unwrap();
        let selected = authority
            .highest_cluster_committed_outcome()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(selected.committed_checkpoint.as_ref(), Some(reference));
        let polls = self
            .peers
            .iter()
            .map(|peer| peer.probe.polls.load(Ordering::Acquire))
            .collect::<Vec<_>>();
        self.callbacks.lock().clear();
        self.output.clear();
        self.open_observers();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(self.callbacks.lock().is_empty());
        assert!(self.output_ready(0));
        assert_eq!(
            self.peers
                .iter()
                .map(|peer| peer.probe.polls.load(Ordering::Acquire))
                .collect::<Vec<_>>(),
            polls
        );
        assert!(self.peers[0]
            .controller
            .latest_committed_recover_release()
            .await
            .unwrap()
            .is_none());
        start
    }
}

async fn capture(remote: bool, owners: &[u64], fault: bool) -> (Vec<Activation>, Vec<ActivityRow>) {
    let mut rig = runtime::Rig::new(owners);
    let result = std::panic::AssertUnwindSafe(async {
        rig.setup(remote).await;
        let (reference, index) = rig.commit_prefix().await;
        if fault {
            rig.replay_after_fault(&reference, &index).await;
        } else {
            rig.finish_suffix().await;
        }
        let mut callbacks = rig.callbacks.lock().clone();
        let mut output = rig.output.clone();
        // The two owners run at the same time, so only the order within a key is fixed.
        callbacks.sort_by(|left, right| left.key.cmp(&right.key));
        output.sort_by(|left, right| left.0.cmp(&right.0));
        (callbacks, output)
    })
    .catch_unwind()
    .await;
    if result.is_err() {
        eprintln!(
            "callbacks={:?}, output={:?}",
            rig.callbacks.lock(),
            rig.output
        );
        for peer in &rig.peers {
            eprintln!(
                "owner {}: fault={:?}, starts={:?}, polls={}",
                peer.controller.instance_id().0,
                peer.db.as_ref().and_then(|db| db.last_fault()),
                peer.probe.starts.lock(),
                peer.probe.polls.load(Ordering::Relaxed)
            );
        }
    }
    let cleanup = rig.close().await;
    match result {
        Ok(captured) => {
            assert!(cleanup.is_empty(), "{cleanup:?}");
            captured
        }
        Err(primary) => {
            if !cleanup.is_empty() {
                eprintln!("cluster recovery cleanup also failed: {cleanup:?}");
            }
            std::panic::resume_unwind(primary)
        }
    }
}

async fn qualify(remote: bool, owners: &[u64]) {
    let reference = capture(remote, owners, false).await;
    let mut expected = vec![
        (key_for(0, "a"), "running".into(), 110, true, 108_000),
        (key_for(0, "a"), "inactive".into(), 110, false, 118_000),
        (key_for(1, "b"), "running".into(), 20, false, 107_000),
        (key_for(1, "b"), "inactive".into(), 20, false, 117_000),
        (key_for(0, "c"), "running".into(), 1, false, 125_000),
        (key_for(0, "c"), "inactive".into(), 1, false, 135_000),
        (key_for(1, "d"), "running".into(), 2, false, 145_000),
        (key_for(1, "d"), "inactive".into(), 2, false, 155_000),
        (key_for(0, "e"), "running".into(), 0, false, 165_000),
    ];
    expected.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(reference.1, expected);
    assert_eq!(reference.0.len(), 9);
    assert_eq!(
        reference
            .0
            .iter()
            .filter(|callback| callback.amount.is_none())
            .count(),
        4
    );
    assert!(reference
        .0
        .iter()
        .any(|callback| callback.key == key_for(0, "a")
            && callback.amount.is_none()
            && callback.event_time_us == 118_000
            && callback.state == Some(110)));
    assert!(!reference
        .0
        .iter()
        .any(|callback| callback.amount.is_none() && callback.event_time_us == 110_000));
    let recovered = capture(remote, owners, true).await;
    assert_eq!(recovered, reference);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_owner_database_round_restores_process_state_and_timer_cuts() {
    qualify(false, &[7, 7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_database_round_restores_process_state_and_timer_cuts() {
    qualify(false, &[7, 8]).await;
}

#[cfg(feature = "process-remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_single_owner_database_round_restores_process_state_and_timer_cuts() {
    qualify(true, &[7, 7]).await;
}

#[cfg(feature = "process-remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_distributed_database_round_restores_process_state_and_timer_cuts() {
    qualify(true, &[7, 8]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_node_publishes_to_every_output_of_the_keys_that_it_owns() {
    for remote in [false, true] {
        if remote && !cfg!(feature = "process-remote") {
            continue;
        }
        let mut rig = runtime::Rig::new(&[7, 8]);
        let accounts = [key_for(0, "a"), key_for(1, "b")];
        let [first, second] = accounts.each_ref().map(String::as_str);
        rig.batches = Arc::from(vec![
            input_batch(&[(first, 100, 100_000), (second, 250, 100_000)]),
            input_batch(&[(first, -1, 101_000), (second, -2, 101_000)]),
            input_batch(&[(first, 5, 50_000), (second, 6, 50_000)]),
        ]);
        rig.setup_handler(triage_descriptor(), Arc::new(Triage), remote)
            .await;
        let mut portals = triage_descriptor()
            .side_outputs("activity")
            .map(|output| rig.observe(&output.name, &output.schema))
            .collect::<Vec<_>>();
        rig.available(2);
        wait_until(|| rig.output_ready(2)).await;
        rig.commit_source_cut("2", 100).await;

        // The node that reads the source finds these rows late, whoever owns their keys.
        rig.available(3);
        for (owner, account) in accounts.iter().enumerate() {
            let alerts = received_rows(&mut portals[0][owner], 1).await;
            let amount = if owner == 0 { 100 } else { 250 };
            assert_eq!(alerts, [input_batch(&[(account, amount, 100_000)])]);
            let refused = received_rows(&mut portals[1][owner], 1).await;
            let refused = &letters(&refused)[0];
            assert_eq!((&refused.account, refused.at_us), (account, 101_000));
            assert_eq!(refused.error.as_deref(), Some("negative amount"));
        }
        let late = letters(&received_rows(&mut portals[1][0], 2).await);
        let late = late.iter().map(|letter| (&letter.account, &*letter.reason));
        assert!(late.eq(accounts.iter().map(|account| (account, "late_row"))));
        assert_eq!(rig.close().await, Vec::<String>::new());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_checkpoint_does_not_wait_for_a_timer_catch_up() {
    const TICKS: usize = 1_000;
    let start_us = 100_000;
    let after_the_gap_us = start_us + i64::try_from(TICKS).unwrap() * TICK_US;
    let last_us = after_the_gap_us + 2 * TICK_US;
    let ticking = [key_for(0, "a"), key_for(1, "b")];
    let waiting = [key_for(0, "c"), key_for(1, "d")];
    let mut rig = runtime::Rig::new(&[7, 8]);
    rig.batches = Arc::from(vec![
        input_batch(&[(&ticking[0], 0, start_us), (&ticking[1], 0, start_us)]),
        input_batch(&[(&waiting[0], 0, after_the_gap_us + TICK_US)]),
        input_batch(&[
            (&ticking[0], 0, last_us),
            (&ticking[1], 0, last_us),
            (&waiting[0], 0, last_us),
            (&waiting[1], 0, last_us),
        ]),
    ]);
    let handler = Arc::new(SlowTicks::default());
    rig.setup_process(
        SlowTicks::descriptor(),
        ProcessHandler::Native(Arc::clone(&handler) as _),
    )
    .await;
    rig.available(1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    rig.commit_source_cut("1", 99).await;

    rig.available(2);
    wait_until(|| ticking.iter().all(|key| !handler.times_of(key).is_empty())).await;
    // Both nodes keep these rows behind their catch-up.
    rig.available(3);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let after_the_gap_ms = after_the_gap_us / 1_000;
    rig.commit_source_cut("3", after_the_gap_ms + 1).await;
    for key in &ticking {
        assert!(handler.times_of(key).len() < TICKS, "the cut waited");
        assert_eq!(handler.rows_of(key), [start_us]);
    }

    wait_until(|| ticking.iter().all(|key| handler.rows_of(key).len() == 2)).await;
    for key in &ticking {
        // The row replaces the timer of the tick after the watermark that it arrived behind.
        let expected = (1..=TICKS).map(|tick| start_us + i64::try_from(tick).unwrap() * TICK_US);
        assert!(handler.times_of(key).into_iter().eq(expected), "{key}");
    }
    assert_eq!(rig.close().await, Vec::<String>::new());
}

/// Counts the rows of a key, and publishes the count once the wall clock is 300 ms past each.
struct Reporting;

impl EachActivation for Reporting {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let count = activation.state.unwrap_or(0);
        if activation.amount.is_some() {
            let at_us = activation.processing_time_us.unwrap() + 300_000;
            return Ok(Proposal {
                state: Some(Some(count + 1)),
                timers: vec![("report", TimerOperation::Set { at_us })],
                ..Proposal::default()
            });
        }
        let (key, at_us) = (&activation.key, activation.event_time_us);
        Ok(Proposal {
            output: vec![output_row(key, "report", count, false, at_us)],
            ..Proposal::default()
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_owner_fires_timers_of_the_wall_clock_while_the_source_is_silent() {
    for remote in [false, true] {
        if remote && !cfg!(feature = "process-remote") {
            continue;
        }
        let mut rig = runtime::Rig::new(&[7, 8]);
        let accounts = [key_for(0, "a"), key_for(1, "b")];
        let [first, second] = accounts.each_ref().map(String::as_str);
        rig.batches = Arc::from(vec![
            input_batch(&[(first, 1, 100_000), (second, 1, 100_000)]),
            // Both keys have expired by the time of these rows.
            input_batch(&[(first, 1, 150_000), (second, 1, 150_000)]),
        ]);
        let binding = ProcessFunctionDescriptor {
            processing_time_timer_names: vec!["report".into()],
            state_ttl: Some(Duration::from_millis(20)),
            ..descriptor()
        };
        rig.setup_handler(binding, Arc::new(Reporting), remote)
            .await;
        for (batch, watermark) in [(1, 99), (2, 149)] {
            rig.available(batch);
            tokio::time::sleep(Duration::from_millis(200)).await;
            // A cluster moves event time on with a checkpoint.
            rig.commit_source_cut(&batch.to_string(), watermark).await;
            wait_until(|| rig.output_ready(2)).await;
            let mut reports = std::mem::take(&mut rig.output);
            reports.sort();
            let report = |account: &str| {
                let at_us = watermark * 1_000;
                (account.to_owned(), "report".to_owned(), 1, false, at_us)
            };
            assert_eq!(reports, [report(first), report(second)], "remote: {remote}");
        }
        assert_eq!(rig.close().await, Vec::<String>::new());
    }
}
