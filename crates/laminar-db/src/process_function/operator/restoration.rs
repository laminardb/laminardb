use std::collections::BTreeSet;

use laminar_core::state::PARTITIONING_ABI_VERSION;
use rustc_hash::FxHashMap;

use super::vnode_frame::{self, VnodeImage};
use super::{charged_key, DueTimer, KeyState, OperatorFrame, ProcessFunctionOperator};
use crate::error::DbError;
use crate::process_function::STATE_CODEC_VERSION;

// Distributed metadata adds a bounded participant/frontier roster. Pending input drains first.
#[cfg(feature = "cluster")]
pub(super) const MAX_OPERATOR_FRAME_BYTES: usize = 256 * 1_024;
pub(super) const MAX_LOCAL_METADATA_FRAME_BYTES: usize = 512;
#[cfg(not(feature = "cluster"))]
pub(super) const MAX_OPERATOR_FRAME_BYTES: usize = MAX_LOCAL_METADATA_FRAME_BYTES;

pub(super) struct RestoredVnode {
    pub(super) state: FxHashMap<Vec<u8>, KeyState>,
    #[cfg(feature = "cluster")]
    pub(super) activation_sequence: Option<u64>,
    pub(super) due: BTreeSet<DueTimer>,
    pub(super) live_bytes: usize,
}

impl ProcessFunctionOperator {
    pub(super) fn checkpoint_frame(&self) -> OperatorFrame {
        OperatorFrame {
            codec: STATE_CODEC_VERSION,
            state_contract_sha256: self.state_contract_sha256.clone(),
            implementation_digest: self.descriptor.implementation_digest.clone(),
            partitioning_abi: PARTITIONING_ABI_VERSION,
            vnode_count: self.vnode_count.get(),
            next_activation_id: self.next_activation_id,
            next_timer_generation: self.next_timer_generation,
            watermark_us: self.watermark_us,
            #[cfg(feature = "cluster")]
            activation_id_abi: self
                .execution
                .local_id()
                .map(|_| super::sequencing::CLUSTER_ACTIVATION_ID_ABI),
            #[cfg(feature = "cluster")]
            shuffle: self.shuffle.checkpoint(),
        }
    }

    pub(super) fn decode_metadata(&self, bytes: &[u8]) -> Result<OperatorFrame, DbError> {
        if bytes.len() > MAX_OPERATOR_FRAME_BYTES {
            return Err(DbError::Checkpoint(
                "process metadata frame exceeds its size bound".into(),
            ));
        }
        let frame: OperatorFrame = serde_json::from_slice(bytes)
            .map_err(|error| DbError::Checkpoint(format!("decode process checkpoint: {error}")))?;
        #[cfg(feature = "cluster")]
        if frame.shuffle.is_none() && bytes.len() > MAX_LOCAL_METADATA_FRAME_BYTES {
            return Err(DbError::Checkpoint(
                "process metadata frame exceeds its local size bound".into(),
            ));
        }
        if frame.codec != STATE_CODEC_VERSION
            || frame.state_contract_sha256 != self.state_contract_sha256
            || frame.partitioning_abi != PARTITIONING_ABI_VERSION
            || frame.vnode_count != self.vnode_count.get()
        {
            return Err(DbError::Checkpoint(
                "process function checkpoint has another state contract, codec or vnode count"
                    .into(),
            ));
        }
        if frame.implementation_digest != self.descriptor.implementation_digest {
            tracing::info!(
                function = %self.descriptor.function_id,
                "process function continues the state of another handler version"
            );
        }
        #[cfg(feature = "cluster")]
        if frame.activation_id_abi
            != self
                .execution
                .local_id()
                .map(|_| super::sequencing::CLUSTER_ACTIVATION_ID_ABI)
        {
            return Err(DbError::Checkpoint(
                if self.execution.local_id().is_some() {
                    "process cluster activation sequencing ABI mismatch"
                } else {
                    "distributed process restore requires cluster execution selection"
                }
                .into(),
            ));
        }
        #[cfg(feature = "cluster")]
        if let Some(shuffle) = &frame.shuffle {
            shuffle.validate(self.vnode_count.get(), frame.watermark_us)?;
            if shuffle
                .retained_bytes()
                .saturating_add(self.live_bytes)
                .saturating_add(self.cluster_retained_bytes())
                > self.graph_budget
            {
                return Err(DbError::Checkpoint(
                    "process shuffle restore exceeds its retained-state budget".into(),
                ));
            }
        }
        Ok(frame)
    }

    pub(super) fn decode_vnode(
        &self,
        vnode: u32,
        bytes: &[u8],
        timer_generation: u64,
        available_bytes: usize,
    ) -> Result<RestoredVnode, DbError> {
        let VnodeImage {
            activation_sequence,
            keys,
        } = vnode_frame::decode(vnode, &self.key_codec, bytes, available_bytes)?;
        self.check_activation_sequence(vnode, activation_sequence)?;
        if !keys.is_sorted_by(|left, right| left.0 < right.0) {
            return Err(DbError::Checkpoint(
                "process vnode keys are repeated or out of order".into(),
            ));
        }
        let mut restored = RestoredVnode {
            state: FxHashMap::with_capacity_and_hasher(keys.len(), rustc_hash::FxBuildHasher),
            #[cfg(feature = "cluster")]
            activation_sequence,
            due: BTreeSet::new(),
            live_bytes: 0,
        };
        for (key, state) in keys {
            if self.vnode_for(&key) != vnode as usize || state.is_empty() {
                return Err(DbError::Checkpoint(
                    "process vnode holds an empty key or a key of another vnode".into(),
                ));
            }
            for (name, timer) in &state.timers {
                if !self.descriptor.timer_names.contains(name) {
                    return Err(DbError::Checkpoint(format!(
                        "process function '{}' no longer declares timer '{name}', which the \
                         checkpoint still holds; declare it until it has fired",
                        self.descriptor.function_id
                    )));
                }
                if timer.generation > timer_generation {
                    return Err(DbError::Checkpoint(
                        "process timer is newer than its checkpoint".into(),
                    ));
                }
            }
            restored.live_bytes = restored
                .live_bytes
                .checked_add(charged_key(&key, &state)?)
                .ok_or_else(|| {
                    DbError::Checkpoint("process restored state byte accounting overflow".into())
                })?;
            if restored.live_bytes > available_bytes
                || restored.state.len() >= self.descriptor.limits.max_keys
                || restored.due.len().saturating_add(state.timers.len())
                    > self.descriptor.limits.max_timers
            {
                return Err(DbError::Checkpoint(
                    "process restored state or timer budget exceeded".into(),
                ));
            }
            for (name, timer) in &state.timers {
                restored.due.insert(timer.due(key.clone(), name.clone()));
            }
            restored.state.insert(key, state);
        }
        Ok(restored)
    }

    fn check_activation_sequence(&self, vnode: u32, sequence: Option<u64>) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        let is_clustered = self.execution.local_id().is_some();
        #[cfg(not(feature = "cluster"))]
        let is_clustered = false;
        let is_exhausted = sequence.is_some_and(|sequence| {
            sequence != 0
                && (sequence - 1)
                    .checked_mul(u64::from(self.vnode_count.get()))
                    .and_then(|base| base.checked_add(u64::from(vnode)))
                    .is_none()
        });
        if sequence.is_some() != is_clustered || is_exhausted {
            return Err(DbError::Checkpoint(
                "process vnode activation sequence is missing, incompatible, or exhausted".into(),
            ));
        }
        Ok(())
    }
}
