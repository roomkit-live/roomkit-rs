//! The platform ids a delivery set reads and keeps for a channel that
//! changes a message by the id the platform gave it (RFC §5.13, §6.6),
//! Python's `read_change_deliveries` and the record `_execute_plan` writes.
//!
//! A change's set reads its target's delivery outcomes when its turn comes,
//! not at the change's commit: the target's own set, ahead of it in the
//! room's lane, recorded them since. A set keeps the outcomes of such a
//! channel's deliveries on its event, a success included, before it leaves
//! its place in the lane, so that a change delivered next, in any process,
//! reads them. The write takes no room lock: a lane never holds its claim
//! and the room's lock together (RFC §13.5), and a store's record writes the
//! map alone (§14.1). A read or a write the store fails is logged, and the
//! change is delivered as its text form, or the next change of the message
//! is.

use std::collections::BTreeMap;

use crate::model::{
    ChannelBinding, ChannelId, DeliveryResult, ErrorRecord, EventContent, Metadata, RoomEvent,
};
use crate::ops::Cx;
use crate::ops::protocol::{EffectId, Outcome, StoreRequest};
use crate::rules::native_changes;
use crate::rules::transcoding;

/// Where the set's ids stand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// A change with a target that needs its target's ids, not read yet.
    Unread,
    /// It waits for the read of its target.
    Reading(EffectId),
    /// Nothing to read, or read: the ids to keep are not written yet.
    Unwritten,
    /// It waits for the write of its ids.
    Writing(EffectId),
    /// Written, or nothing to write.
    Done,
}

/// What an answer to one of its effects came to.
#[derive(Debug)]
pub(super) enum Answered {
    /// The target's delivery outcomes, as stored: none when the read found
    /// no target.
    Read(Metadata),
    /// The read failed: the set fails with the store's error, as Python's
    /// lane fails the plan whose read raised (RFC §6.6).
    Failed(ErrorRecord),
    /// The set's ids were written, or the write failed and was logged.
    Written,
}

/// The ids of one delivery set, as a sub-machine of the set.
#[derive(Debug)]
pub(super) struct ProviderIds {
    /// The change's target as its commit read it, before the change.
    target_read: Option<RoomEvent>,
    state: State,
}

impl ProviderIds {
    /// The ids of the set of `event` to `targets`: a change reads its
    /// target's when a target changes a message by the platform's id.
    pub(super) fn new<'a>(
        event: &RoomEvent,
        targets: impl IntoIterator<Item = &'a ChannelBinding>,
    ) -> Self {
        let reads = native_changes::is_change(&event.content)
            && targets
                .into_iter()
                .any(native_changes::changes_by_provider_ids);
        Self {
            target_read: None,
            state: if reads {
                State::Unread
            } else {
                State::Unwritten
            },
        }
    }

    /// The same, the change's target being `read` as its commit read it.
    pub(super) fn reading(&mut self, read: Option<RoomEvent>) {
        self.target_read = read;
    }

    /// Whether it waits for the answer to one of its effects.
    pub(super) fn waiting(&self) -> bool {
        matches!(self.state, State::Reading(_) | State::Writing(_))
    }

    /// Whether it waits for `effect`.
    pub(super) fn awaits(&self, effect: EffectId) -> bool {
        matches!(self.state, State::Reading(awaited) | State::Writing(awaited) if awaited == effect)
    }

    /// Reads the target of `event`, a change, when it needs to: `true` while
    /// the read is asked and not answered, which the set waits for.
    pub(super) fn read(&mut self, cx: &mut Cx<'_>, event: &RoomEvent) -> bool {
        match self.state {
            State::Unread => {}
            State::Reading(_) => return true,
            State::Unwritten | State::Writing(_) | State::Done => return false,
        }
        let target_event_id = match &event.content {
            EventContent::Edit(edit) => edit.target_event_id.clone(),
            EventContent::Delete(delete) => delete.target_event_id.clone(),
            EventContent::Text(_)
            | EventContent::Rich(_)
            | EventContent::Media(_)
            | EventContent::Location(_)
            | EventContent::Audio(_)
            | EventContent::Video(_)
            | EventContent::Composite(_)
            | EventContent::System(_)
            | EventContent::Template(_)
            | EventContent::ToolCall(_) => {
                self.state = State::Unwritten;
                return false;
            }
        };
        let request = StoreRequest::GetEvent {
            event_id: target_event_id,
        };
        self.state = State::Reading(cx.io.issue(request));
        true
    }

    /// Keeps the outcomes of `event`'s deliveries `results` to `targets`
    /// that changed by the platform's id, when it has any to keep: `true`
    /// while the write is asked and not answered, which the set waits for.
    pub(super) fn write<'a>(
        &mut self,
        cx: &mut Cx<'_>,
        event: &RoomEvent,
        results: &BTreeMap<ChannelId, DeliveryResult>,
        targets: impl IntoIterator<Item = &'a ChannelBinding>,
    ) -> bool {
        match self.state {
            State::Unwritten => {}
            State::Writing(_) => return true,
            State::Unread | State::Reading(_) | State::Done => return false,
        }
        if !cx.config.records_delivery_results_alone {
            // Written under the room lock once the set has left its place
            // ([`Self::under_the_lock`]).
            return false;
        }
        let ids = native_changes::ids_to_record(event, results, targets);
        if ids.is_empty() {
            self.state = State::Done;
            return false;
        }
        let request = StoreRequest::RecordDeliveryResults {
            room_id: event.room_id.clone(),
            event_id: event.id.clone(),
            results: ids,
        };
        self.state = State::Writing(cx.io.issue(request));
        true
    }

    /// The outcomes of `event`'s deliveries `results` to `targets` to keep
    /// under the room lock, once the set has left its place in the lane: on
    /// a store whose record does not write the map alone, which reads the
    /// event and writes it back whole (RFC §5.13). None once they were
    /// written under the claim, or for a set that keeps none.
    pub(super) fn under_the_lock<'a>(
        &mut self,
        event: &RoomEvent,
        results: &BTreeMap<ChannelId, DeliveryResult>,
        targets: impl IntoIterator<Item = &'a ChannelBinding>,
    ) -> Metadata {
        if self.state != State::Unwritten {
            return Metadata::new();
        }
        self.state = State::Done;
        native_changes::ids_to_record(event, results, targets)
    }

    /// Keeps nothing: a set that delivered nothing, or a rerun's, which
    /// keeps its first delivery's ids (RFC §5.13).
    pub(super) fn keep_none(&mut self) {
        debug_assert!(
            !self.waiting(),
            "provider ids dropped with an effect outstanding"
        );
        self.state = State::Done;
    }

    /// Takes the answer to its outstanding effect, for the set `event`.
    pub(super) fn accept(&mut self, event: &RoomEvent, outcome: Outcome) -> Answered {
        match self.state {
            State::Reading(_) => {
                self.state = State::Unwritten;
                match outcome.into_event() {
                    Ok(target) => Answered::Read(
                        target
                            .map(|target| target.delivery_results)
                            .unwrap_or_default(),
                    ),
                    Err(error) => Answered::Failed(error),
                }
            }
            State::Writing(_) => {
                self.state = State::Done;
                if let Err(error) = outcome.into_stored() {
                    tracing::warn!(
                        target: "roomkit::core::delivery",
                        room_id = %event.room_id,
                        event_id = %event.id,
                        error_type = %error.error_type,
                        message = %error.message,
                        "Could not record delivery results for event {}",
                        event.id
                    );
                }
                Answered::Written
            }
            State::Unread | State::Unwritten | State::Done => {
                debug_assert!(false, "provider ids answered with no effect outstanding");
                Answered::Written
            }
        }
    }

    /// `event`'s content for a target of `binding`, the change's target's
    /// delivery outcomes being `recorded`: an edit or a delete natively, with
    /// the ids its delivery of the target kept, for a channel that changes
    /// by the platform's id and can take it natively, else its text form;
    /// `None` for any other target or content, transcoded as before.
    pub(super) fn content_for(
        &self,
        event: &RoomEvent,
        binding: &ChannelBinding,
        recorded: &Metadata,
    ) -> Option<EventContent> {
        content_for(event, self.target_read.as_ref(), binding, recorded)
    }
}

/// `event`'s content for a target of `binding`, as
/// [`ProviderIds::content_for`] says, `target_read` the change's target as
/// its commit read it.
pub(super) fn content_for(
    event: &RoomEvent,
    target_read: Option<&RoomEvent>,
    binding: &ChannelBinding,
    recorded: &Metadata,
) -> Option<EventContent> {
    if !native_changes::is_change(&event.content)
        || !native_changes::changes_by_provider_ids(binding)
    {
        return None;
    }
    let capabilities = &binding.capabilities;
    let native = native_changes::native_change(&event.content, target_read, recorded, binding)
        .filter(|native| native_changes::declares(native, capabilities));
    Some(match native {
        Some(native) => transcoding::transcode(&native, capabilities),
        None => transcoding::transcode(
            &event.content,
            &native_changes::without_changes(capabilities),
        ),
    })
}
