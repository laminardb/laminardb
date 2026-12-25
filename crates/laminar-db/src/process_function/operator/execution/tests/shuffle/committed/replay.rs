use super::*;
use crate::process_function::each_activation::{Activation, EachActivation, Proposal};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Callback {
    pub(super) key: String,
    pub(super) event_time_us: i64,
    pub(super) timer: bool,
}

impl Callback {
    pub(super) fn of(activation: &Activation) -> Self {
        Self {
            key: activation.key.clone(),
            event_time_us: activation.event_time_us,
            timer: activation.amount.is_none(),
        }
    }

    /// The callbacks by key. Only the order within a key is fixed, because owners run at once.
    pub(super) fn by_key(mut callbacks: Vec<Self>) -> Vec<Self> {
        callbacks.sort_by(|left, right| left.key.cmp(&right.key));
        callbacks
    }
}

#[derive(Default)]
pub(super) struct RecordingActivity {
    pub(super) callbacks: parking_lot::Mutex<Vec<Callback>>,
}

impl EachActivation for RecordingActivity {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let mut callbacks = self.callbacks.lock();
        assert!(callbacks.len() < 64);
        callbacks.push(Callback::of(activation));
        AccountActivity.activate(activation)
    }
}

pub(super) async fn replay_input(
    graphs: &mut [OperatorGraph],
    batch_rows: usize,
) -> Vec<RecordBatch> {
    let keys = [key_for(0), key_for(1), key_for(2), key_for(3)];
    let rows = (0..8)
        .map(|index| {
            let key = &keys[index % keys.len()];
            let index = i64::try_from(index).unwrap();
            (key.as_str(), index + 1, 106_000 + index * 1_000)
        })
        .collect::<Vec<_>>();
    let mut output = Vec::new();
    for chunk in rows.chunks(batch_rows) {
        let emitted = run_cycle(&mut graphs[0], &source_batch(chunk), 105)
            .await
            .unwrap();
        output.extend(emitted.get("activity").into_iter().flatten().cloned());
        output.extend(progress(graphs, 105).await.into_iter().flatten());
    }
    output.extend(progress(graphs, 125).await.into_iter().flatten());
    output
}

async fn qualify_committed_replay(
    binding: ProcessFunctionDescriptor,
    handler: ProcessHandler,
    observed: &RecordingActivity,
) {
    let pair = Pair::new().await;
    let mut original = populated(&pair, binding.clone(), handler.clone()).await;
    let cut = SharedCut::persist(&pair, &mut original).await;
    observed.callbacks.lock().clear();
    let reference_output = replay_input(&mut original, 4).await;
    let expected = Callback::by_key(observed.callbacks.lock().clone());
    assert_eq!(expected.len(), 12);
    observed.callbacks.lock().clear();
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
        graphs.push(restore_graph(node, &recovered, binding.clone(), handler.clone()).unwrap());
    }
    progress(&mut graphs, 105).await;
    let recovered_output = replay_input(&mut graphs, 1).await;
    let mut expected_rows = activity_rows(&reference_output);
    let mut recovered_rows = activity_rows(&recovered_output);
    expected_rows.sort();
    recovered_rows.sort();
    assert_eq!(recovered_rows, expected_rows);
    let actual = Callback::by_key(observed.callbacks.lock().clone());
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn committed_replay_keeps_the_callbacks_of_each_key_after_rescale_and_batch_splitting() {
    let observed = Arc::new(RecordingActivity::default());
    qualify_committed_replay(
        descriptor(),
        ProcessHandler::Native(observed.clone()),
        &observed,
    )
    .await;
}

#[cfg(feature = "process-remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_committed_replay_keeps_the_callbacks_of_each_key_after_rescale_and_batch_splitting()
{
    use super::super::super::remote::Worker;
    use crate::process_function::ProcessRuntime;

    let observed = Arc::new(RecordingActivity::default());
    let mut binding = descriptor();
    binding.runtime = ProcessRuntime::RemoteRust;
    let worker = Worker::new(binding.clone(), observed.clone()).await;
    qualify_committed_replay(
        binding,
        ProcessHandler::Remote(Arc::clone(&worker.client)),
        &observed,
    )
    .await;
    worker.stop().await;
}
