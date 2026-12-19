//! Detach closes admission immediately. Destruction can outlive the binding
//! if the caller is itself part of the work that needs to drain.
use super::{Attachment, ConferenceChannel, binding::DRAIN};
use crate::{
    ChannelError, ConversationStore, RoomKitError,
    model::{ChannelId, ErrorRecord, RoomId},
    tasks::{Marks, Unit},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, watch};

/// A pending detach still owns the meeting, even without a stored binding.
#[derive(Default)]
pub(crate) struct Teardowns(Mutex<HashMap<RoomId, Pending>>);

#[derive(Clone)]
struct Pending {
    channel: ChannelId,
    unit: Unit,
    end: watch::Receiver<()>,
    // Serialize ensure_room against close_room. A successful reattach
    // supersedes the old cleanup, even if this new binding is later detached.
    superseded: Arc<AsyncMutex<bool>>,
}

struct Reservation {
    registry: Arc<Teardowns>,
    room: RoomId,
    pending: Pending,
    _end: watch::Sender<()>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut rooms = self
            .registry
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if rooms
            .get(&self.room)
            .is_some_and(|p| p.unit == self.pending.unit)
        {
            rooms.remove(&self.room);
        }
    }
}

impl Teardowns {
    fn reserve(self: &Arc<Self>, room: RoomId, channel: ChannelId, unit: Unit) -> Reservation {
        let (done, end) = watch::channel(());
        let pending = Pending {
            channel,
            unit,
            end,
            superseded: Arc::default(),
        };
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(room.clone(), pending.clone());
        Reservation {
            registry: Arc::clone(self),
            room,
            pending,
            _end: done,
        }
    }

    pub(super) async fn before_attach(
        &self,
        room: &RoomId,
        channel: &ChannelId,
    ) -> Result<Option<OwnedMutexGuard<bool>>, RoomKitError> {
        let previous = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(room)
            .cloned();
        let Some(mut previous) = previous else {
            return Ok(None);
        };
        if previous.channel != *channel {
            return Err(RoomKitError::ConferenceAlreadyAttached(
                room.clone(),
                previous.channel,
            ));
        }
        if !Marks::current().contains(previous.unit) {
            let _end = tokio::time::timeout(DRAIN, previous.end.changed()).await;
        }
        tokio::time::timeout(DRAIN, previous.superseded.lock_owned())
            .await
            .map(Some)
            .map_err(|_| {
                RoomKitError::Value("the previous conference room is still closing".into())
            })
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) async fn detach(&self, room: RoomId) -> Result<(), ChannelError> {
        let lease = Arc::clone(&self.0.operations).read_owned().await;
        let attached = self.state().rooms.remove(&room);
        let Some(mut attachment) = attached else {
            return Ok(());
        };
        attachment.meeting.video.clear();
        let registry = self
            .0
            .kit
            .get()
            .and_then(crate::WeakRoomKit::upgrade)
            .map(|kit| Arc::clone(&kit.inner.conference_teardowns))
            .unwrap_or_default();
        let reservation = registry.reserve(room, self.0.id.clone(), attachment.unit);
        if Marks::current().contains(attachment.unit) {
            let channel = self.clone();
            self.background(async move {
                let _lease = lease;
                if channel
                    .finish_detach(attachment, reservation)
                    .await
                    .is_err()
                {
                    tracing::warn!("deferred conference room cleanup failed");
                }
            });
            return Ok(());
        }
        self.finish_detach(attachment, reservation).await
    }

    async fn finish_detach(
        &self,
        mut attachment: Attachment,
        reservation: Reservation,
    ) -> Result<(), ChannelError> {
        attachment.meeting.voice.cancel();
        attachment.meeting.model.stop().await;
        let bot = attachment.meeting.bot.clone();
        let unit = attachment.unit;
        for lane in attachment.meeting.lanes.values() {
            lane.stop();
        }
        futures_util::future::join_all(
            attachment
                .meeting
                .lanes
                .values()
                .map(|lane| lane.finished()),
        )
        .await;
        std::mem::take(&mut attachment.meeting.captures)
            .finish(self)
            .await;
        if !attachment.drain().await {
            tracing::warn!("conference activity exceeded the detach deadline");
        }
        if let Some(bot) = bot
            && self.depart(&bot).await
        {
            self.ended(unit, &bot).await;
        }
        if self.0.options.close_room_on_detach {
            let superseded = reservation.pending.superseded.lock().await;
            if !*superseded {
                self.0.backend.close_room(&reservation.room).await?;
            }
        }
        Ok(())
    }
}

// A reservation can reject the attach after the lifecycle operation has
// tentatively written a binding. Preserve the typed refusal across rollback.
const OCCUPIED: &str = "ConferenceAlreadyAttachedError";

pub(crate) fn reservation_error(error: &ChannelError) -> Option<ErrorRecord> {
    let RoomKitError::ConferenceAlreadyAttached(room, channel) = error.downcast_ref()? else {
        return None;
    };
    let mut record = ErrorRecord::new(OCCUPIED, error.to_string());
    record
        .attributes
        .insert("room_id".into(), serde_json::json!(room));
    record
        .attributes
        .insert("channel_id".into(), serde_json::json!(channel));
    Some(record)
}

pub(crate) fn reservation_refusal(record: &ErrorRecord) -> Option<RoomKitError> {
    if record.error_type != OCCUPIED {
        return None;
    }
    let room = RoomId::new(record.attributes.get("room_id")?.as_str()?).ok()?;
    let channel = ChannelId::new(record.attributes.get("channel_id")?.as_str()?).ok()?;
    Some(RoomKitError::ConferenceAlreadyAttached(room, channel))
}
