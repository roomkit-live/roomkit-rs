//! Detach closes admission immediately. Destruction can outlive the binding
//! if the caller is itself part of the work that needs to drain.
use super::{Attachment, ConferenceChannel, binding::DRAIN};
use crate::{
    ChannelError, ConversationStore, RoomKitError,
    model::{ChannelId, RoomId},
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
        let Some(attachment) = attached else {
            return Ok(());
        };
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
            tokio::spawn(async move {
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
        attachment: Attachment,
        reservation: Reservation,
    ) -> Result<(), ChannelError> {
        if !attachment.drain().await {
            tracing::warn!("conference activity exceeded the detach deadline");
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
