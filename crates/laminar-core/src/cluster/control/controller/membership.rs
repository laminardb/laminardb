//! Live membership, responsiveness, draining, and recovery mode.

use super::*;

impl ClusterController {
    /// Live instance IDs: `Active` peers plus self.
    #[must_use]
    pub fn live_instances(&self) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self
            .members_rx
            .borrow()
            .iter()
            .filter(|m| m.id != self.instance_id && matches!(m.state, NodeState::Active))
            .map(|m| m.id)
            .collect();
        if self.active.load(Ordering::SeqCst) && self.process_lease_is_live() {
            ids.push(self.instance_id);
        }
        ids
    }

    /// Discovered peers still `Joining`: they become assignable once their startup announces
    /// `Active`.
    #[must_use]
    pub fn joining_instances(&self) -> Vec<NodeId> {
        self.members_rx
            .borrow()
            .iter()
            .filter(|m| {
                m.id != self.instance_id
                    && !m.id.is_unassigned()
                    && matches!(m.state, NodeState::Joining)
            })
            .map(|m| m.id)
            .collect()
    }

    /// Nodes that must participate in a checkpoint for the current assignment.
    ///
    /// Draining owners remain responsible for their old vnodes through the handoff checkpoint,
    /// while joining, suspected, left, and missing nodes cannot contribute to a restorable cut.
    /// This is deliberately distinct from [`Self::assignable_instances`], which excludes draining
    /// nodes so they never receive new ownership.
    #[must_use]
    pub fn checkpoint_instances(&self) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self
            .members_rx
            .borrow()
            .iter()
            .filter(|member| {
                member.id != self.instance_id
                    && matches!(member.state, NodeState::Active | NodeState::Draining)
            })
            .map(|member| member.id)
            .collect();
        if self.active.load(Ordering::SeqCst) && self.process_lease_is_live() {
            ids.push(self.instance_id);
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Quarantine the exact processes that failed to ack a capture quorum in time.
    pub fn note_unresponsive(&self, participants: &[CheckpointParticipant]) {
        let mut map = self.unresponsive.lock();
        let mut changed = false;
        for participant in participants {
            changed |= map.insert(participant.node_id, participant.boot_incarnation)
                != Some(participant.boot_incarnation);
        }
        drop(map);
        if changed {
            self.notify_leader_eligibility_change();
        }
    }

    /// Clear peers that acked (they are demonstrably alive).
    pub fn note_responsive(&self, peers: &[NodeId]) {
        let mut map = self.unresponsive.lock();
        let mut changed = false;
        for p in peers {
            changed |= map.remove(&p.0).is_some();
        }
        drop(map);
        if changed {
            self.notify_leader_eligibility_change();
        }
    }

    /// Clear capture-quorum quarantine only for exact process boots that acknowledged a validated
    /// recovery stop round. Entries for a different boot remain quarantined. The caller must supply
    /// publishers from one complete, exact stopped quorum.
    pub fn note_recovery_responsive(&self, participants: &[CheckpointParticipant]) {
        let mut map = self.unresponsive.lock();
        let mut changed = false;
        for participant in participants {
            if map.get(&participant.node_id) == Some(&participant.boot_incarnation) {
                changed |= map.remove(&participant.node_id).is_some();
            }
        }
        drop(map);
        if changed {
            self.notify_leader_eligibility_change();
        }
    }

    /// Whether this exact process has an unresolved capture-quorum failure.
    #[must_use]
    pub fn is_unresponsive(&self, participant: CheckpointParticipant) -> bool {
        self.unresponsive.lock().get(&participant.node_id) == Some(&participant.boot_incarnation)
    }

    /// Admit a placement candidate only when it was never quarantined or it is a different boot
    /// incarnation. Callers must obtain `participant` from the lease-validated durable control KV.
    pub fn admit_successor_process(&self, participant: CheckpointParticipant) -> bool {
        let mut unresponsive = self.unresponsive.lock();
        match unresponsive.get(&participant.node_id) {
            None => true,
            Some(failed_boot) if *failed_boot == participant.boot_incarnation => false,
            Some(_) => {
                unresponsive.remove(&participant.node_id);
                drop(unresponsive);
                self.notify_leader_eligibility_change();
                true
            }
        }
    }

    /// Mark this node as draining. Returns whether this exact certified leader must retain its
    /// lease long enough to coordinate the predecessor cut. A recovery ends that duty: peers follow
    /// no recovery driven by a draining node. Idempotent.
    pub fn begin_drain(&self) -> bool {
        self.draining.store(true, Ordering::SeqCst);
        #[cfg(feature = "cluster")]
        let has_durable_leadership = self.has_leader_lease_fencing();
        #[cfg(not(feature = "cluster"))]
        let has_durable_leadership = false;
        let retain_leadership = has_durable_leadership
            && !self.is_recovering()
            && self.is_leader()
            && self
                .checkpoint_assignment_fence
                .borrow()
                .as_ref()
                .is_some_and(|fence| {
                    fence.is_canonical()
                        && fence.participant_incarnation(self.instance_id.0)
                            == Some(self.recovery_incarnation)
                });
        if !retain_leadership {
            self.yield_leadership();
        }
        retain_leadership
    }

    /// Whether this node is draining.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Set or clear the coordinated-recovery fence.
    pub fn set_recovering(&self, recovering: bool) {
        let _transition = self.process_authority_transition.lock();
        let recovering = recovering || !self.process_lease_is_live();
        self.recovering.store(recovering, Ordering::SeqCst);
        if recovering && self.is_draining() {
            self.yield_leadership();
        }
    }

    fn yield_leadership(&self) {
        if self.leader_eligible.swap(false, Ordering::SeqCst) {
            self.notify_leader_eligibility_change();
        }
    }

    /// Whether a coordinated restart is in flight on this node.
    #[must_use]
    pub fn is_recovering(&self) -> bool {
        self.recovering.load(Ordering::SeqCst)
    }
}
