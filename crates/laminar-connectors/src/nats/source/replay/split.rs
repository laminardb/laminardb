//! `splits = n` over the stream's subject partitions: channel `c` reads the messages whose
//! partition token is `c` through its own consumer and keeps its own scanned-through position. In
//! a cluster each channel is read by the owner of the vnode the engine's channel route gives it.

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::Arc;

use laminar_core::checkpoint::AssignmentDrainId;

use super::cursor::{ReplayPosition, StreamIncarnation};
use super::history::StreamState;
use super::partitions::StreamPartitions;
use super::reader::{ChannelReader, ReaderSettings, Taken};
use super::StartFrom;
use crate::checkpoint::SourceCheckpoint;
use crate::connector::split_ownership::{
    split_input_channels, OwnershipChange, SplitAssignment, SplitOwnership,
};
use crate::connector::{ConnectorTaskOwner, SourceDrainSettlement};
use crate::error::ConnectorError;

/// The channels this node reads, where each has read to, and a reader per channel.
pub(super) struct SplitInput {
    ownership: SplitOwnership<ReplayPosition>,
    stream: StreamIncarnation,
    partitions: Arc<StreamPartitions>,
    readers: BTreeMap<u32, ChannelReader>,
    /// The channel the next poll tries first.
    next_channel: u32,
}

impl SplitInput {
    /// Start every channel of the stream `state` describes, refusing a start that retention has
    /// passed. Without a cluster assignment this node reads every channel.
    pub(super) fn restore(
        source_name: &str,
        state: &StreamState,
        partitions: Arc<StreamPartitions>,
        from: StartFrom<'_>,
        assignment: Option<SplitAssignment>,
    ) -> Result<Self, ConnectorError> {
        let splits = partitions.splits();
        let positions = match from {
            StartFrom::Configured(position) => vec![position; splits.get() as usize],
            StartFrom::Cursor(checkpoint) => partitions
                .layout(&state.incarnation)
                .positions(checkpoint, &split_input_channels(source_name, splits)?)?,
        };
        for position in &positions {
            state.require_retained(*position)?;
        }
        Ok(Self {
            ownership: SplitOwnership::new(source_name, positions, assignment)?,
            stream: state.incarnation.clone(),
            partitions,
            readers: BTreeMap::new(),
            next_channel: 0,
        })
    }

    pub(super) fn is_cluster(&self) -> bool {
        self.ownership.is_cluster()
    }

    pub(super) fn ready(&self) -> Result<bool, ConnectorError> {
        self.ownership.ready()
    }

    pub(super) fn channel(&self, channel: u32) -> &[u8] {
        self.ownership.channel(channel)
    }

    /// Up to `max_records` messages from the next owned channel that has any. Every channel
    /// visited without messages moves past what its reader scanned through.
    pub(super) fn take(
        &mut self,
        max_records: usize,
    ) -> Result<Option<(u32, Taken)>, ConnectorError> {
        if self.ownership.is_draining() || !self.ownership.ready()? {
            return Ok(None);
        }
        let order = self
            .readers
            .range(self.next_channel..)
            .chain(self.readers.range(..self.next_channel));
        for (&channel, reader) in order {
            let position = *self.ownership.position_mut(channel)?;
            let taken = reader.take(position, max_records)?;
            if taken.payloads.is_empty() {
                self.ownership.advance(channel, taken.position)?;
                continue;
            }
            self.next_channel = channel.saturating_add(1);
            return Ok(Some((channel, taken)));
        }
        Ok(None)
    }

    pub(super) fn advance(
        &mut self,
        channel: u32,
        position: ReplayPosition,
    ) -> Result<(), ConnectorError> {
        self.ownership.advance(channel, position)
    }

    /// The owned channels' cursor, bound to their channels and assignment.
    pub(super) fn checkpoint(&self) -> SourceCheckpoint {
        let mut checkpoint = self
            .partitions
            .layout(&self.stream)
            .checkpoint(self.ownership.owned());
        self.ownership.bind_checkpoint(&mut checkpoint);
        checkpoint
    }

    /// Stop the readers of channels this node no longer owns and start one for every owned
    /// channel without one, at the channel's position.
    pub(super) fn sync_readers(
        &mut self,
        settings: &Arc<ReaderSettings>,
        owner: &ConnectorTaskOwner,
    ) -> Result<(), ConnectorError> {
        let owned_channels = self.ownership.owned();
        self.readers
            .retain(|channel, _| owned_channels.contains_key(channel));
        for (&channel, &position) in owned_channels {
            if let Entry::Vacant(slot) = self.readers.entry(channel) {
                let filter = self.partitions.channel_filter(channel);
                slot.insert(settings.spawn(vec![filter], position, owner)?);
            }
        }
        Ok(())
    }

    /// Follow a new assignment publication.
    pub(super) fn drive(&mut self, settings: &Arc<ReaderSettings>, owner: &ConnectorTaskOwner) {
        let layout = self.partitions.layout(&self.stream);
        let change = self
            .ownership
            .drive(|checkpoint, channels| layout.positions(checkpoint, channels));
        self.follow(change, settings, owner);
    }

    pub(super) fn begin_drain(&mut self, round: AssignmentDrainId) -> Result<(), ConnectorError> {
        self.ownership.begin_drain(round)
    }

    // A poll moves a channel's position only past the messages it hands over, so a paused source
    // holds nothing past its cursor.
    pub(super) fn drain_ready(&self, round: AssignmentDrainId) -> Result<bool, ConnectorError> {
        self.ownership.ensure_active_drain(round).map(|()| true)
    }

    /// Resolve the drain. A commit moves acquired channels to the committed handoff cursor once
    /// the target assignment is published.
    pub(super) fn finish_drain(
        &mut self,
        settlement: &SourceDrainSettlement,
        settings: &Arc<ReaderSettings>,
        owner: &ConnectorTaskOwner,
    ) -> Result<(), ConnectorError> {
        let layout = self.partitions.layout(&self.stream);
        let change = self
            .ownership
            .finish_drain(settlement, |checkpoint, channels| {
                layout.positions(checkpoint, channels)
            })?;
        self.follow(change, settings, owner);
        // Polls during the drain returned nothing while messages may have queued.
        settings.data_ready.notify_one();
        self.ownership.ready().map(|_| ())
    }

    fn follow(
        &mut self,
        change: OwnershipChange,
        settings: &Arc<ReaderSettings>,
        owner: &ConnectorTaskOwner,
    ) {
        match change {
            OwnershipChange::Unchanged => return,
            OwnershipChange::Rebound => {}
            OwnershipChange::Moved => {
                if let Err(error) = self.sync_readers(settings, owner) {
                    self.ownership.fail(error.to_string());
                }
            }
        }
        // Kept channels may hold messages that polls before the publication did not take.
        settings.data_ready.notify_one();
    }

    pub(super) fn into_readers(self) -> impl Iterator<Item = ChannelReader> {
        self.readers.into_values()
    }
}
