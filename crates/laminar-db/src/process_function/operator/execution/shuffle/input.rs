use super::{
    PeerEvent, PeerInput, ProcessExecution, ProcessFunctionOperator, ProcessShuffle, ShuffleState,
};
use crate::error::DbError;
use crate::operator::RetainedBatch;
use crate::operator_graph::InputFrontier;

pub(super) fn validate_frontier(
    previous: InputFrontier,
    next: InputFrontier,
) -> Result<(), DbError> {
    if next.watermark == Some(i64::MIN)
        || (previous.watermark.is_some() && next.watermark.is_none())
        || matches!((previous.watermark, next.watermark), (Some(before), Some(after)) if after < before)
    {
        return Err(DbError::ShuffleTerminal(format!(
            "process shuffle frontier regressed or became uninitialized: {previous:?} -> {next:?}"
        )));
    }
    Ok(())
}

impl ProcessShuffle {
    fn require_peer(&self, stage: &str, peer: u64) -> Result<InputFrontier, DbError> {
        if stage != self.stage {
            return Err(DbError::ShuffleTerminal(
                "process shuffle stage differs from its operator".into(),
            ));
        }
        self.peers
            .get(&peer)
            .map(|channel| channel.accepted)
            .ok_or_else(|| {
                DbError::ShuffleTerminal(
                    "process shuffle came from a peer outside its assignment".into(),
                )
            })
    }

    /// Queue peer input behind the step in progress. A slow function must not fail for what its
    /// peers send: rows keep their transport credits until they are applied, which bounds them, and
    /// a frontier replaces the one queued just before it.
    fn retain(&mut self, event: PeerEvent) -> Result<(), DbError> {
        let channel = self.peers.get_mut(&event.peer).ok_or_else(|| {
            DbError::ShuffleTerminal("process shuffle retention lost its peer".into())
        })?;
        if let PeerInput::Frontier(frontier) = event.input {
            channel.accepted = frontier;
            let last = self
                .events
                .iter_mut()
                .rev()
                .find(|queued| queued.peer == event.peer);
            if let Some(PeerEvent {
                input: PeerInput::Frontier(queued),
                ..
            }) = last
            {
                *queued = frontier;
                return Ok(());
            }
        }
        channel.queued += 1;
        self.events.push_back(event);
        Ok(())
    }
}

impl ProcessFunctionOperator {
    pub(in super::super::super::super) fn retain_shuffle_data(
        &mut self,
        stage: &str,
        batch: RetainedBatch,
    ) -> Result<(), DbError> {
        self.require_execution_current()?;
        let ProcessExecution::Distributed(authority) = &self.execution else {
            return Err(DbError::ShuffleTerminal(
                "process operator has no cross-node shuffle authority".into(),
            ));
        };
        let peer = batch
            .peer()
            .ok_or_else(|| DbError::ShuffleTerminal("process shuffle data is unscoped".into()))?;
        if batch.assignment_version() != Some(authority.assignment.version())
            || batch.recovery_gen() != Some(authority.recovery_generation)
        {
            return Err(DbError::ShuffleTerminal(
                "process shuffle data belongs to a stale assignment or recovery".into(),
            ));
        }
        let ShuffleState::Active(shuffle) = &self.shuffle else {
            return Err(DbError::ShuffleTerminal(
                "process shuffle state is not bound".into(),
            ));
        };
        let accepted = shuffle.require_peer(stage, peer)?;
        self.validate_peer_batch(&batch, accepted)?;
        let ShuffleState::Active(shuffle) = &mut self.shuffle else {
            unreachable!("validated active process shuffle");
        };
        shuffle.retain(PeerEvent {
            peer,
            input: PeerInput::Data(batch),
        })?;
        self.require_execution_current()
    }

    fn validate_peer_batch(
        &self,
        batch: &RetainedBatch,
        frontier: InputFrontier,
    ) -> Result<(), DbError> {
        if frontier.idle
            || batch.routed_vnodes().is_empty()
            || batch
                .routed_vnodes()
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
        {
            return Err(DbError::ShuffleTerminal(
                "process shuffle data has an idle channel or invalid route set".into(),
            ));
        }
        let input = self.key_input(batch.batch())?;
        let ProcessExecution::Distributed(authority) = &self.execution else {
            unreachable!("peer validation requires distributed authority");
        };
        if batch.routed_vnodes().iter().any(|&vnode| {
            authority.assignment.owners().get(vnode as usize) != Some(&authority.config.self_id)
        }) {
            return Err(DbError::ShuffleTerminal(
                "process shuffle names a vnode outside local ownership".into(),
            ));
        }
        let mut seen = vec![false; batch.routed_vnodes().len()];
        for vnode in input.vnodes(self.vnode_count) {
            let slot = batch.routed_vnodes().binary_search(&vnode).map_err(|_| {
                DbError::ShuffleTerminal(
                    "process shuffle route set omits a row's canonical vnode".into(),
                )
            })?;
            seen[slot] = true;
        }
        if seen.iter().any(|seen| !seen) {
            return Err(DbError::ShuffleTerminal(
                "process shuffle route set names an absent vnode".into(),
            ));
        }
        Ok(())
    }

    pub(in super::super::super::super) fn retain_shuffle_frontier(
        &mut self,
        stage: &str,
        peer: u64,
        frontier: InputFrontier,
        assignment_version: u64,
        recovery_gen: u64,
    ) -> Result<(), DbError> {
        self.require_execution_current()?;
        let ProcessExecution::Distributed(authority) = &self.execution else {
            return Err(DbError::ShuffleTerminal(
                "process operator has no cross-node shuffle authority".into(),
            ));
        };
        if assignment_version != authority.assignment.version()
            || recovery_gen != authority.recovery_generation
        {
            return Err(DbError::ShuffleTerminal(
                "process shuffle frontier belongs to a stale assignment or recovery".into(),
            ));
        }
        let ShuffleState::Active(shuffle) = &mut self.shuffle else {
            return Err(DbError::ShuffleTerminal(
                "process shuffle state is not bound".into(),
            ));
        };
        let previous = shuffle.require_peer(stage, peer)?;
        if frontier.watermark == Some(i64::MIN)
            || (previous.watermark.is_some() && frontier.watermark.is_none())
        {
            validate_frontier(previous, frontier)?;
        }
        let watermark = match (frontier.watermark, shuffle.effective.watermark) {
            (Some(observed), Some(floor)) => Some(observed.max(floor)),
            (observed, None) => observed,
            (None, floor) => floor,
        };
        let frontier = InputFrontier {
            watermark,
            ..frontier
        };
        validate_frontier(previous, frontier)?;
        shuffle.retain(PeerEvent {
            peer,
            input: PeerInput::Frontier(frontier),
        })?;
        self.require_execution_current()
    }
}

pub(super) fn budget_error() -> DbError {
    DbError::BackpressureFail("process shuffle input or retained-state budget exceeded".into())
}
