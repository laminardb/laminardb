use std::collections::BTreeSet;

use laminar_core::state::PARTITIONING_ABI_VERSION;
use rustc_hash::FxHashMap;

use super::expiry::{ExpiryCheck, KeyExpiry};
use super::key_watermark::known_watermark;
use super::keyed_state::VnodeKeys;
use super::timers::{due_timers, DueTimer, KeyTimers};
use super::vnode_frame::{DecodedKey, DecodedKeys};
use super::waiting_rows::{ready_key, ArrivalWatermarks, ReadyKey};
use super::{OperatorFrame, ProcessFunctionOperator};
use crate::error::DbError;
use crate::process_function::STATE_CODEC_VERSION;

// Distributed metadata adds a bounded participant/frontier roster. Pending input drains first.
#[cfg(feature = "cluster")]
pub(super) const MAX_OPERATOR_FRAME_BYTES: usize = 256 * 1_024;
pub(super) const MAX_LOCAL_METADATA_FRAME_BYTES: usize = 512;
#[cfg(not(feature = "cluster"))]
pub(super) const MAX_OPERATOR_FRAME_BYTES: usize = MAX_LOCAL_METADATA_FRAME_BYTES;

pub(super) struct RestoredVnode {
    pub(super) keys: VnodeKeys,
    pub(super) timers: BTreeSet<DueTimer>,
    pub(super) expiry_checks: BTreeSet<ExpiryCheck>,
    pub(super) ready_keys: BTreeSet<ReadyKey>,
    pub(super) arrivals: ArrivalWatermarks,
    pub(super) timer_count: usize,
    pub(super) state_bytes: usize,
    pub(super) waiting_bytes: usize,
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
                .saturating_add(self.keyed_bytes())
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

    pub(super) fn check_restored_limits(
        &self,
        state_bytes: usize,
        key_count: usize,
        timer_count: usize,
    ) -> Result<(), DbError> {
        let limits = &self.descriptor.limits;
        if state_bytes > limits.max_state_bytes
            || key_count > limits.max_keys
            || timer_count > limits.max_timers
        {
            return Err(DbError::Checkpoint(
                "process restored state, key or timer budget exceeded".into(),
            ));
        }
        Ok(())
    }

    /// Refuse a timer that this version declares for the other clock, or no longer.
    fn check_restored_timers(&self, timers: &KeyTimers) -> Result<(), DbError> {
        for (name, timer) in timers {
            let change = match self.timer_clock(name) {
                Some(clock) if clock == timer.clock => continue,
                Some(_) => "changed the clock of",
                None => "no longer declares",
            };
            return Err(DbError::Checkpoint(format!(
                "process function '{}' {change} timer '{name}', which the checkpoint still holds; \
                 declare it as before until it has fired",
                self.descriptor.function_id
            )));
        }
        Ok(())
    }

    /// `operator_watermark_us` is that of the node that saved the frame.
    pub(super) fn decode_vnode(
        &self,
        vnode: u32,
        bytes: &[u8],
        available_bytes: usize,
        operator_watermark_us: i64,
    ) -> Result<RestoredVnode, DbError> {
        let DecodedKeys {
            keys,
            waiting,
            watermark_us,
        } = self.frame_codec().decode(vnode, bytes, available_bytes)?;
        let watermark_us = watermark_us.max(known_watermark(operator_watermark_us));
        if !keys.is_sorted_by(|left, right| left.key < right.key) {
            return Err(DbError::Checkpoint(
                "process vnode keys are repeated or out of order".into(),
            ));
        }
        let mut restored = RestoredVnode {
            arrivals: ArrivalWatermarks::of(&waiting),
            waiting_bytes: self.waiting_charge(&waiting),
            ready_keys: BTreeSet::new(),
            keys: VnodeKeys {
                state: FxHashMap::with_capacity_and_hasher(keys.len(), rustc_hash::FxBuildHasher),
                waiting,
                watermark_us,
            },
            timers: BTreeSet::new(),
            expiry_checks: BTreeSet::new(),
            timer_count: 0,
            state_bytes: 0,
        };
        for DecodedKey {
            key,
            mut state,
            latest_row_us,
        } in keys
        {
            let has_state = !state.is_empty();
            let rows = restored.keys.waiting.get(&key);
            if self.vnode_for(&key) != vnode as usize || !(has_state || rows.is_some()) {
                return Err(DbError::Checkpoint(
                    "process vnode holds an empty key or a key of another vnode".into(),
                ));
            }
            self.check_restored_timers(&state.timers)?;
            restored.state_bytes += self.charged_bytes(&key, &state.value, &state.timers);
            restored.timer_count += state.timers.len();
            restored.timers.extend(due_timers(&key, &state.timers));
            let ready = rows.and_then(|rows| ready_key(&key, rows, &state.timers));
            restored.ready_keys.extend(ready);
            if !has_state {
                continue;
            }
            // Without a time in the checkpoint, the function had no TTL. Its keys then start one at the
            // watermark, or at the first one that comes.
            let latest_row_us = latest_row_us.or(watermark_us);
            if let (Some(ttl_us), Some(latest_row_us)) = (self.state_ttl_us, latest_row_us) {
                let expiry = KeyExpiry::new(latest_row_us, ttl_us);
                state.expiry = Some(expiry);
                restored.expiry_checks.insert(expiry.check(key.clone()));
            }
            restored.keys.state.insert(key, state);
        }
        if restored.state_bytes.saturating_add(restored.waiting_bytes) > available_bytes {
            return Err(DbError::Checkpoint(
                "process restored state and rows exceed the state budget".into(),
            ));
        }
        Ok(restored)
    }
}
