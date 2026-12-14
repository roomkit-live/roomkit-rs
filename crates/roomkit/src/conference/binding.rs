//! Scope roster work to a live local registration and a stored binding.
use super::{Attachment, ConferenceChannel};
use crate::{ConversationStore, RoomKit, RoomKitError, context::Section, model::RoomId};
use std::{any::Any, sync::Arc, time::Duration};
use tokio::sync::watch;

pub(super) const DRAIN: Duration = Duration::from_secs(5);

impl Attachment {
    // A mint releases its lease before trying to reacquire the room lock.
    // Detach already owns that lock. At the deadline, dropping the lifetime
    // sender cancels any request that the backend has not answered.
    pub(super) async fn drain(self) -> bool {
        tokio::time::timeout(DRAIN, self.work.closed())
            .await
            .is_ok()
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) async fn in_room<T>(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
        work: impl Future<Output = Result<T, RoomKitError>>,
    ) -> Result<Option<T>, RoomKitError> {
        let leases = &kit.inner.tasks.resource_leases;
        let _read = leases
            .take(|| format!("conference roster in room {room}"))
            .ok_or(RoomKitError::KitClosed)?;
        let section = Section::enter(&kit.inner.locks, room).await?;
        let result = section
            .scope(async {
                // Roster access only touches the store, already covered by
                // the kit's resource lease. It must not retain the backend.
                kit.check_conference_resources()?;
                if !self.bound(kit, room, lifetime).await? {
                    return Ok(None);
                }
                kit.check_conference_resources()?;
                work.await.map(Some)
            })
            .await;
        let released = section.release().await;
        kit.check_conference_resources()?;
        released?;
        result
    }

    pub(super) fn registered(&self, kit: &RoomKit<S>) -> bool {
        let Some(registered) = kit.inner.channel(&self.0.id) else {
            return false;
        };
        let channel: &dyn Any = registered.as_ref();
        channel
            .downcast_ref::<Self>()
            .is_some_and(|current| Arc::ptr_eq(&current.0, &self.0))
    }

    pub(super) fn joining(&self, room: &RoomId) -> bool {
        self.state()
            .rooms
            .get(room)
            .is_some_and(|a| a.meeting.bot.is_none() && a.meeting.gate.try_lock().is_err())
    }

    pub(super) async fn bound(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
    ) -> Result<bool, RoomKitError> {
        if lifetime.has_changed().is_err() {
            return Ok(false);
        }
        let _read = kit
            .inner
            .tasks
            .resource_leases
            .take(|| format!("conference binding in room {room}"))
            .ok_or(RoomKitError::KitClosed)?;
        let Some(stored) = kit.store().get_binding(room, &self.0.id).await? else {
            return Ok(false);
        };
        if !self.registered(kit) {
            return Ok(false);
        }
        Ok(self.state().rooms.get(room).is_some_and(|entry| {
            entry.attached_at == stored.attached_at
                && lifetime.same_channel(&entry.lifetime.subscribe())
        }))
    }

    pub(super) fn activity(
        &self,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
    ) -> Result<(crate::tasks::Unit, watch::Receiver<()>), RoomKitError> {
        self.state()
            .rooms
            .get(room)
            .filter(|entry| lifetime.same_channel(&entry.lifetime.subscribe()))
            .map(|entry| (entry.unit, entry.work.subscribe()))
            .ok_or_else(|| RoomKitError::RoomNotAttached(room.clone()))
    }
}
