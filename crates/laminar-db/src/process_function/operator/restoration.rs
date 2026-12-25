use std::collections::BTreeSet;

use laminar_core::state::PARTITIONING_ABI_VERSION;
use rustc_hash::FxHashMap;

use super::keyed_state::{charged_bytes, KeyState};
use super::timers::due_timers;
use super::{DueTimer, OperatorFrame, ProcessFunctionOperator};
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
            watermark_us: self.watermark_us,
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
        available_bytes: usize,
    ) -> Result<RestoredVnode, DbError> {
        let keys = self.frame_codec().decode(vnode, bytes, available_bytes)?;
        if !keys.is_sorted_by(|left, right| left.0 < right.0) {
            return Err(DbError::Checkpoint(
                "process vnode keys are repeated or out of order".into(),
            ));
        }
        let mut restored = RestoredVnode {
            state: FxHashMap::with_capacity_and_hasher(keys.len(), rustc_hash::FxBuildHasher),
            due: BTreeSet::new(),
            live_bytes: 0,
        };
        for (key, state) in keys {
            if self.vnode_for(&key) != vnode as usize || state.is_empty() {
                return Err(DbError::Checkpoint(
                    "process vnode holds an empty key or a key of another vnode".into(),
                ));
            }
            for name in state.timers.keys() {
                if !self.descriptor.timer_names.contains(name) {
                    return Err(DbError::Checkpoint(format!(
                        "process function '{}' no longer declares timer '{name}', which the \
                         checkpoint still holds; declare it until it has fired",
                        self.descriptor.function_id
                    )));
                }
            }
            restored.live_bytes += charged_bytes(&key, &state.value, &state.timers);
            if restored.live_bytes > available_bytes
                || restored.state.len() >= self.descriptor.limits.max_keys
                || restored.due.len().saturating_add(state.timers.len())
                    > self.descriptor.limits.max_timers
            {
                return Err(DbError::Checkpoint(
                    "process restored state or timer budget exceeded".into(),
                ));
            }
            restored.due.extend(due_timers(&key, &state.timers));
            restored.state.insert(key, state);
        }
        Ok(restored)
    }
}
