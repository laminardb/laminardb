//! Ordered cluster shutdown: trigger selection, graceful drain, and the
//! terminal-biased teardown.
//!
//! Responsibility: select the shutdown trigger with a fixed biased priority
//! (process lease loss first, operating-system signal last), fence serving on
//! entry, drain owned vnodes when authority is retained, and tear tasks and
//! the database down in the fixed order - advertisement, rebalance, leader
//! lease, database, discovery - with the process terminal token re-checked
//! between every stage. A runtime-task failure fences everything
//! synchronously before any cleanup I/O.
//!
//! INVARIANT: the biased `tokio::select!` in trigger selection and in every
//! shutdown race must not be reordered - the priority is the contract.

use std::sync::Arc;
use std::time::Duration;

use tracing::{info, warn};

use laminar_core::cluster::discovery::{NodeId, NodeInfo, NodeState};

use super::discovery::{announce_node_state_with_bound, stop_discovery_with_bound, DiscoveryImpl};

use super::leases::LeaderLeaseRuntime;
use super::{ClusterHandle, ClusterStartupError, CLUSTER_TASK_SHUTDOWN_TIMEOUT};
#[cfg(feature = "process-remote")]
use crate::process_functions::ProcessWorkers;

/// How long a draining node sees no peer to take its vnodes before it stops waiting. A peer that
/// only missed heartbeats is back within it.
const NO_SUCCESSOR_GRACE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ClusterShutdownTrigger {
    Signal,
    ProcessLeaseLost,
    LeaderLeaseExited,
    HttpApiExited,
    RebalanceTaskExited,
    ProcessWorkerGivenUp,
}

pub(super) async fn wait_for_cluster_shutdown_trigger(
    terminal: &tokio_util::sync::CancellationToken,
    leader_lease: &LeaderLeaseRuntime,
    api_handle: &tokio::task::JoinHandle<()>,
    rebalance_tasks: &[tokio::task::JoinHandle<()>],
    #[cfg(feature = "process-remote")] workers: Option<&ProcessWorkers>,
) -> Result<ClusterShutdownTrigger, ClusterStartupError> {
    #[cfg(feature = "process-remote")]
    let worker_given_up = async {
        match workers {
            Some(workers) => workers.wait_until_given_up().await,
            None => std::future::pending().await,
        }
    };
    #[cfg(not(feature = "process-remote"))]
    let worker_given_up = std::future::pending::<String>();
    tokio::select! {
        biased;
        () = terminal.cancelled() => Ok(ClusterShutdownTrigger::ProcessLeaseLost),
        () = leader_lease.wait_for_exit() => {
            Ok(ClusterShutdownTrigger::LeaderLeaseExited)
        }
        () = wait_for_cluster_task_exit(api_handle) => {
            Ok(ClusterShutdownTrigger::HttpApiExited)
        }
        () = wait_for_rebalance_task_exit(rebalance_tasks), if !rebalance_tasks.is_empty() => {
            Ok(ClusterShutdownTrigger::RebalanceTaskExited)
        }
        function = worker_given_up => {
            tracing::error!(%function, "gave up on the worker of a process function");
            Ok(ClusterShutdownTrigger::ProcessWorkerGivenUp)
        }
        signal = crate::server::wait_for_termination_signal() => {
            signal.map_err(|e| {
                ClusterStartupError::Discovery(format!("signal handler: {e}"))
            })?;
            Ok(ClusterShutdownTrigger::Signal)
        }
    }
}

pub(super) async fn abort_and_join_cluster_task(
    task: &mut tokio::task::JoinHandle<()>,
    task_name: &'static str,
) -> bool {
    task.abort();
    match tokio::time::timeout(CLUSTER_TASK_SHUTDOWN_TIMEOUT, task).await {
        Ok(Ok(())) => true,
        Ok(Err(error)) if error.is_cancelled() => true,
        Ok(Err(error)) => {
            warn!(task = task_name, %error, "Cluster task failed during shutdown");
            false
        }
        Err(_) => {
            warn!(
                task = task_name,
                timeout = ?CLUSTER_TASK_SHUTDOWN_TIMEOUT,
                "Cluster task did not stop within the shutdown bound"
            );
            false
        }
    }
}

pub(super) fn log_rebalance_task_result(result: Result<(), tokio::task::JoinError>) -> bool {
    if let Err(error) = result {
        if !error.is_cancelled() {
            warn!(%error, "Rebalance task failed during shutdown");
            return false;
        }
    }
    true
}

pub(super) async fn stop_rebalance_tasks(
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
    shutdown: &tokio_util::sync::CancellationToken,
) -> bool {
    shutdown.cancel();
    let mut stopped_cleanly = true;
    let graceful_deadline = tokio::time::Instant::now() + CLUSTER_TASK_SHUTDOWN_TIMEOUT;
    while !tasks.is_empty() {
        match tokio::time::timeout_at(graceful_deadline, &mut tasks[0]).await {
            Ok(result) => {
                stopped_cleanly &= log_rebalance_task_result(result);
                tasks.swap_remove(0);
            }
            Err(_) => break,
        }
    }

    if tasks.is_empty() {
        return stopped_cleanly;
    }

    for task in tasks.iter() {
        task.abort();
    }
    let abort_deadline = tokio::time::Instant::now() + CLUSTER_TASK_SHUTDOWN_TIMEOUT;
    while !tasks.is_empty() {
        match tokio::time::timeout_at(abort_deadline, &mut tasks[0]).await {
            Ok(result) => {
                stopped_cleanly &= log_rebalance_task_result(result);
                tasks.swap_remove(0);
            }
            Err(_) => {
                warn!(
                    remaining = tasks.len(),
                    timeout = ?CLUSTER_TASK_SHUTDOWN_TIMEOUT,
                    "Rebalance tasks did not stop within the shutdown bound"
                );
                stopped_cleanly = false;
                break;
            }
        }
    }
    stopped_cleanly && tasks.is_empty()
}

pub(super) async fn stop_bootstrap_rebalance_tasks(
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
    shutdown: &tokio_util::sync::CancellationToken,
    operation_timeout: Duration,
) -> bool {
    shutdown.cancel();
    let graceful_timeout = operation_timeout
        .checked_add(CLUSTER_TASK_SHUTDOWN_TIMEOUT)
        .unwrap_or(operation_timeout);
    let graceful_deadline = tokio::time::Instant::now() + graceful_timeout;
    while !tasks.is_empty() {
        match tokio::time::timeout_at(graceful_deadline, &mut tasks[0]).await {
            Ok(Ok(())) => {
                tasks.swap_remove(0);
            }
            Ok(Err(error)) => {
                warn!(%error, "Bootstrap rebalance task failed before quiescence");
                tasks.swap_remove(0);
                for task in tasks.iter() {
                    task.abort();
                }
                while let Some(task) = tasks.pop() {
                    let _ = log_rebalance_task_result(task.await);
                }
                return false;
            }
            Err(_) => {
                warn!(
                    remaining = tasks.len(),
                    timeout = ?graceful_timeout,
                    "Bootstrap rebalance tasks did not quiesce before pipeline initialization"
                );
                for task in tasks.iter() {
                    task.abort();
                }
                while let Some(task) = tasks.pop() {
                    let _ = log_rebalance_task_result(task.await);
                }
                return false;
            }
        }
    }
    true
}

pub(super) async fn wait_for_rebalance_task_exit(tasks: &[tokio::task::JoinHandle<()>]) {
    loop {
        if tasks.iter().any(tokio::task::JoinHandle::is_finished) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn wait_for_cluster_task_exit(task: &tokio::task::JoinHandle<()>) {
    while !task.is_finished() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn stop_cluster_advertisement_and_admission(
    discovery: &mut DiscoveryImpl,
    membership_handle: &mut tokio::task::JoinHandle<()>,
    mut watcher_handle: Option<&mut tokio::task::JoinHandle<()>>,
    api_handle: &mut tokio::task::JoinHandle<()>,
) -> bool {
    membership_handle.abort();
    if let Some(watcher) = watcher_handle.as_ref() {
        watcher.abort();
    }
    api_handle.abort();

    let (discovery_stopped, membership_stopped, watcher_stopped, api_stopped) = tokio::join!(
        stop_discovery_with_bound(discovery),
        abort_and_join_cluster_task(membership_handle, "membership watcher"),
        async {
            if let Some(watcher) = watcher_handle.take() {
                abort_and_join_cluster_task(watcher, "configuration watcher").await
            } else {
                true
            }
        },
        abort_and_join_cluster_task(api_handle, "HTTP API server"),
    );
    discovery_stopped && membership_stopped && watcher_stopped && api_stopped
}

impl ClusterHandle {
    pub async fn wait_for_shutdown(mut self) -> Result<(), ClusterStartupError> {
        let terminal = self.process_lease.terminal_token();
        let shutdown_trigger = wait_for_cluster_shutdown_trigger(
            &terminal,
            &self.leader_lease,
            &self.api_handle,
            &self.rebalance_tasks,
            #[cfg(feature = "process-remote")]
            self.process_workers.as_ref(),
        )
        .await?;
        let runtime_failure = match shutdown_trigger {
            ClusterShutdownTrigger::LeaderLeaseExited => {
                Some("leader lease manager exited unexpectedly")
            }
            ClusterShutdownTrigger::HttpApiExited => Some("HTTP API server exited unexpectedly"),
            ClusterShutdownTrigger::RebalanceTaskExited => {
                Some("rebalance control task exited unexpectedly")
            }
            ClusterShutdownTrigger::ProcessWorkerGivenUp => {
                Some("the worker of a process function does not stay up")
            }
            ClusterShutdownTrigger::Signal | ClusterShutdownTrigger::ProcessLeaseLost => None,
        };
        let mut authority_lost = shutdown_trigger != ClusterShutdownTrigger::Signal;
        self.serving_gate.fence();
        if let Some(pgwire) = &self.pgwire_handle {
            pgwire.abort();
        }

        if let Some(error) = runtime_failure {
            self.rebalance_shutdown.cancel();
            self.cluster_controller.set_active(false);
            self.db.fence_cluster_startup();
            self.db.revoke_cluster_authority();
            self.leader_lease.cancel();
            self.process_lease.fence_authority();
            self.api_handle.abort();
            warn!(
                reason = error,
                "Cluster runtime task stopped; fencing and shutting down node"
            );
        } else if authority_lost {
            warn!("Stable node identity lease lost; stopping cluster node");
        } else {
            info!("Received shutdown signal, shutting down cluster node...");
        }

        let mut drain_incomplete = None;
        if !authority_lost {
            let outcome = drain_local_vnodes(&mut self, &terminal).await;
            authority_lost = outcome == DrainOutcome::AuthorityLost;
            drain_incomplete = outcome.incomplete_reason(self.drain_timeout);
            if drain_incomplete.is_some() {
                // Still-owned vnodes must not publish from a node that is leaving. Exit
                // fenced; the expiring process lease drives failed-owner recovery.
                self.db.revoke_cluster_authority();
            }
        }
        authority_lost |= terminal.is_cancelled();
        self.leader_lease.cancel();

        let (shutdown_result, runtime_tasks_clean) = teardown_runtime_and_database(
            &mut self,
            &terminal,
            authority_lost || drain_incomplete.is_some(),
        )
        .await;

        authority_lost |= terminal.is_cancelled();
        authority_lost |= !self.process_lease.disarm_for_shutdown();
        if authority_lost {
            self.db.revoke_cluster_authority();
        }

        if let Some(runtime_failure) = runtime_failure {
            if let Err(error) = &shutdown_result {
                warn!(%error, "Database shutdown after runtime task failure failed");
            }
            if !runtime_tasks_clean {
                warn!("Cluster runtime cleanup was incomplete after a runtime task failure");
            }
            let message = match shutdown_result {
                Ok(()) => runtime_failure.into(),
                Err(cleanup) => format!("{runtime_failure}; cleanup: {cleanup}"),
            };
            Err(ClusterStartupError::EngineShutdown(message))
        } else if let Some(reason) = drain_incomplete {
            // Revoking authority for the incomplete drain fenced the process lease, which reads
            // as lease loss from then on; the lease was still held when the drain ended.
            if let Err(error) = &shutdown_result {
                warn!(%error, "Database shutdown after an incomplete drain failed");
            }
            Err(ClusterStartupError::DrainIncomplete(format!(
                "{reason}; exited fenced for failed-owner recovery"
            )))
        } else if authority_lost {
            if let Err(error) = &shutdown_result {
                warn!(%error, "Database shutdown after authority loss failed");
            }
            if !runtime_tasks_clean {
                warn!("Cluster runtime cleanup was incomplete after authority loss");
            }
            Err(ClusterStartupError::AuthorityLost(
                "stable node identity lease expired or was superseded".into(),
            ))
        } else {
            shutdown_result
                .map_err(|error| ClusterStartupError::EngineShutdown(error.to_string()))?;
            if !runtime_tasks_clean {
                return Err(ClusterStartupError::EngineShutdown(
                    "one or more cluster runtime tasks did not terminate cleanly".into(),
                ));
            }
            info!("Cluster node shutdown complete");
            Ok(())
        }
    }
}

/// Result of waiting for the leader to move this node's vnodes away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DrainOutcome {
    /// The certified assignment no longer names this node.
    Drained,
    /// The allowance expired with vnodes still owned; ownership moves by failed-owner recovery.
    Incomplete,
    /// No peer is left to take the vnodes; the next start recovers them.
    NoSuccessor,
    /// Process authority ended first and takes precedence.
    AuthorityLost,
}

impl DrainOutcome {
    /// Why a drain that ended this way leaves this node's vnodes owned, if it does.
    fn incomplete_reason(self, drain_timeout: Duration) -> Option<String> {
        match self {
            Self::Drained | Self::AuthorityLost => None,
            Self::Incomplete => Some(format!(
                "owned vnodes were not reassigned within {drain_timeout:?}"
            )),
            Self::NoSuccessor => Some("no other node is left to take the owned vnodes".to_owned()),
        }
    }
}

/// Completes once no peer could have taken vnodes for [`NO_SUCCESSOR_GRACE`], as when every node
/// stops at once. A drain already in flight cannot finish without one; the next start rolls it back.
/// Never completes when membership is no longer observed.
pub(super) async fn wait_until_no_successor(
    mut members: tokio::sync::watch::Receiver<Vec<NodeInfo>>,
    me: NodeId,
) {
    let has_successor = |members: &[NodeInfo]| {
        members.iter().any(|peer| {
            peer.id != me
                && !peer.id.is_unassigned()
                && matches!(peer.state, NodeState::Active | NodeState::Joining)
        })
    };
    while members
        .wait_for(|members| !has_successor(members))
        .await
        .is_ok()
    {
        let returned = members.wait_for(|members| has_successor(members));
        match tokio::time::timeout(NO_SUCCESSOR_GRACE, returned).await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) => break,
            Err(_) => return,
        }
    }
    std::future::pending().await
}

/// Announce Draining, flip the local drain flag, and block until the leader has reassigned every
/// vnode we own or no peer is left to take them, bounded by the configured drain allowance. Leases
/// keep renewing meanwhile.
pub(super) async fn drain_local_vnodes(
    handle: &mut ClusterHandle,
    terminal: &tokio_util::sync::CancellationToken,
) -> DrainOutcome {
    let drain = async {
        // The leader refuses a drain while a topology change is in flight, and a draining node
        // stops driving the change, so announcing Draining first stalls the drain.
        while handle.db.topology_change_blocks_drain().await {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        // Discovery and the rebalance control plane stay alive: peers must observe Draining and
        // the leader must checkpoint and rotate our vnodes away before teardown.
        let mut draining = handle.local_node.clone();
        draining.state = NodeState::Draining;
        if announce_node_state_with_bound(
            &handle.discovery,
            draining,
            terminal,
            "announce draining state",
        )
        .await
        {
            return DrainOutcome::AuthorityLost;
        }
        // A non-leader yields immediately. The certified current leader must keep renewing until
        // it checkpoints its own predecessor cut; the target roster excludes it and transfers
        // candidacy after the committed assignment is adopted.
        if !handle.cluster_controller.begin_drain() {
            handle.leader_lease.cancel();
        }
        let me = laminar_core::state::NodeId(handle.local_node.id.0);
        let drained = match handle.cluster_controller.checkpoint_authority() {
            Ok(authority) => {
                laminar_db::rebalance::wait_until_drained(
                    &handle.snapshot_store,
                    Some(&authority),
                    me,
                    handle.vnode_count,
                    Duration::from_secs(1),
                    handle.drain_timeout,
                )
                .await
            }
            Err(error) => {
                warn!(%error, "Drain cannot certify assignment authority");
                false
            }
        };
        if drained {
            DrainOutcome::Drained
        } else {
            DrainOutcome::Incomplete
        }
    };
    let outcome = tokio::select! {
        biased;
        () = terminal.cancelled() => DrainOutcome::AuthorityLost,
        outcome = drain => outcome,
        () = tokio::time::sleep(handle.drain_timeout) => DrainOutcome::Incomplete,
        () = wait_until_no_successor(
            handle.cluster_controller.members_watch(),
            handle.local_node.id,
        ) => DrainOutcome::NoSuccessor,
    };
    match outcome {
        DrainOutcome::Drained => info!("Drain complete: all owned vnodes reassigned"),
        DrainOutcome::Incomplete => warn!(
            drain_timeout = ?handle.drain_timeout,
            "Drain allowance exhausted with vnodes still owned; exiting fenced"
        ),
        DrainOutcome::NoSuccessor => {
            info!("No other node is left to take the owned vnodes; exiting fenced");
        }
        DrainOutcome::AuthorityLost => {
            warn!("Process lease lost while draining; switching to terminal shutdown");
        }
    }
    outcome
}

/// Tear down advertisement, rebalance, leader lease, and the database in the
/// fixed order, re-checking the process terminal token between every stage.
/// A graceful stop lets checkpoint tails settle before withdrawing discovery;
/// a fenced one, after lease loss or an incomplete drain, stops external
/// admission and advertisement first. Returns the database shutdown result and
/// whether every runtime task stopped cleanly.
async fn teardown_runtime_and_database(
    handle: &mut ClusterHandle,
    terminal: &tokio_util::sync::CancellationToken,
    mut fenced: bool,
) -> (Result<(), laminar_db::DbError>, bool) {
    let mut external_runtime_stopped = false;
    let mut runtime_tasks_clean = true;
    if fenced {
        runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
            &mut handle.discovery,
            &mut handle.membership_handle,
            handle.watcher_handle.as_mut(),
            &mut handle.api_handle,
        )
        .await;
        external_runtime_stopped = true;
    }

    runtime_tasks_clean &=
        stop_rebalance_tasks(&mut handle.rebalance_tasks, &handle.rebalance_shutdown).await;

    fenced |= terminal.is_cancelled();
    if fenced && !external_runtime_stopped {
        runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
            &mut handle.discovery,
            &mut handle.membership_handle,
            handle.watcher_handle.as_mut(),
            &mut handle.api_handle,
        )
        .await;
        external_runtime_stopped = true;
    }

    let stop = handle.leader_lease.stop();
    tokio::pin!(stop);
    if fenced {
        stop.await;
    } else {
        let mut leader_stopped = false;
        tokio::select! {
            biased;
            () = terminal.cancelled() => fenced = true,
            () = &mut stop => leader_stopped = true,
        }
        if fenced {
            runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
                &mut handle.discovery,
                &mut handle.membership_handle,
                handle.watcher_handle.as_mut(),
                &mut handle.api_handle,
            )
            .await;
            external_runtime_stopped = true;
        }
        if !leader_stopped {
            stop.await;
        }
    }

    fenced |= terminal.is_cancelled();

    if fenced && !external_runtime_stopped {
        runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
            &mut handle.discovery,
            &mut handle.membership_handle,
            handle.watcher_handle.as_mut(),
            &mut handle.api_handle,
        )
        .await;
        external_runtime_stopped = true;
    }

    let shutdown = handle.db.shutdown();
    tokio::pin!(shutdown);
    let mut shutdown_result = None;
    if !fenced {
        tokio::select! {
            biased;
            () = terminal.cancelled() => fenced = true,
            result = &mut shutdown => shutdown_result = Some(result),
        }
    }

    if fenced && !external_runtime_stopped {
        runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
            &mut handle.discovery,
            &mut handle.membership_handle,
            handle.watcher_handle.as_mut(),
            &mut handle.api_handle,
        )
        .await;
        external_runtime_stopped = true;
    }

    let shutdown_result = match shutdown_result {
        Some(result) => result,
        None => shutdown.await,
    };
    handle.db_shutdown_complete = shutdown_result.is_ok();
    #[cfg(feature = "process-remote")]
    let worker_shutdown = match &handle.process_workers {
        Some(workers) => workers.shutdown().await,
        None => Ok(()),
    };
    #[cfg(feature = "process-remote")]
    let shutdown_result = match worker_shutdown {
        Ok(()) => shutdown_result,
        Err(cleanup) => {
            let message = match shutdown_result {
                Ok(()) => format!("process worker cleanup: {cleanup}"),
                Err(primary) => format!("{primary}; process worker cleanup: {cleanup}"),
            };
            Err(laminar_db::DbError::Pipeline(message))
        }
    };

    // A graceful stop lets checkpoint tails settle before withdrawing discovery. Terminal
    // lease loss does the reverse: stop all external admission and advertisement first.
    if !external_runtime_stopped {
        runtime_tasks_clean &= stop_cluster_advertisement_and_admission(
            &mut handle.discovery,
            &mut handle.membership_handle,
            handle.watcher_handle.as_mut(),
            &mut handle.api_handle,
        )
        .await;
    }
    (shutdown_result, runtime_tasks_clean)
}

impl Drop for ClusterHandle {
    fn drop(&mut self) {
        self.leader_lease.cancel();
        let _ = self.process_lease.disarm_for_shutdown();
        self.serving_gate.fence();
        self.db.revoke_cluster_authority();
        if !self.db_shutdown_complete {
            self.db.close();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let db = Arc::clone(&self.db);
                std::mem::drop(runtime.spawn(async move {
                    if let Err(error) = db.shutdown().await {
                        warn!(%error, "Database cleanup after cluster handle drop failed");
                    }
                }));
            }
        }
        for task in &self.rebalance_tasks {
            task.abort();
        }
        self.membership_handle.abort();
        if let Some(watcher) = &self.watcher_handle {
            watcher.abort();
        }
        if let Some(pgwire) = &self.pgwire_handle {
            pgwire.abort();
        }
        self.api_handle.abort();
    }
}
