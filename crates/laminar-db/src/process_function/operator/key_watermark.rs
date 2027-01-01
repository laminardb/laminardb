//! The watermark of a key.
//!
//! When keys move between nodes, a node continues from the lowest watermark of its own and of the
//! nodes that hand keys over. The watermark of a key does not go back with it: rows behind it were
//! late, and the state that they would need may have expired.

use super::ProcessFunctionOperator;

/// An operator's watermark, unless none has come yet.
pub(super) fn known_watermark(watermark_us: i64) -> Option<i64> {
    (watermark_us != i64::MIN).then_some(watermark_us)
}

impl ProcessFunctionOperator {
    /// Whether some keys can be ahead of the operator's watermark.
    pub(super) fn has_keys_ahead(&self) -> bool {
        self.highest_key_watermark_us() > self.watermark_us
    }

    /// No key has reached more than this.
    pub(super) fn highest_key_watermark_us(&self) -> i64 {
        let reached_us = self.highest_vnode_watermark_us;
        reached_us.map_or(self.watermark_us, |us| us.max(self.watermark_us))
    }

    /// Let every vnode remember the operator's watermark, before that goes back.
    #[cfg(feature = "cluster")]
    pub(super) fn keep_key_watermarks(&mut self) {
        let reached_us = known_watermark(self.watermark_us);
        for keys in &mut self.vnodes {
            keys.watermark_us = keys.watermark_us.max(reached_us);
        }
        self.highest_vnode_watermark_us = self.highest_vnode_watermark_us.max(reached_us);
    }

    /// Go back to `watermark_us` as a move does, with every key ahead of it and one further than all
    /// rows, so that each row needs the watermark of its key.
    #[cfg(feature = "benchmark-internals")]
    pub(in crate::process_function) fn leave_keys_ahead_of(&mut self, watermark_us: i64) {
        self.keep_key_watermarks();
        self.highest_vnode_watermark_us = Some(i64::MAX);
        self.watermark_us = watermark_us;
    }

    pub(super) fn note_vnode_watermark(&mut self, vnode: usize) {
        let reached_us = self.vnodes[vnode].watermark_us;
        self.highest_vnode_watermark_us = self.highest_vnode_watermark_us.max(reached_us);
    }

    /// The watermark that the keys of a vnode have reached.
    pub(super) fn key_watermark_us(&self, vnode: usize) -> i64 {
        let reached_us = self.vnodes[vnode].watermark_us;
        reached_us.map_or(self.watermark_us, |us| us.max(self.watermark_us))
    }
}
