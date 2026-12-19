//! An explicit join can change the room of an existing call. Reserve both
//! destinations before releasing any room-scoped stage of the original call.
use super::{Bound, VoiceChannel, VoiceSession, lock};
use crate::{
    ChannelError, ConversationStore,
    model::ChannelBinding,
    voice::{VoiceBackend, VoiceSessionState, seats::Seat},
};
use std::sync::{Arc, Weak};

// Keep the prior binding reachable by disconnect callbacks while its stages
// drain. Removing the reservation also prevents the next binding going live.
pub(super) struct Handoff {
    seat: Weak<Seat>,
    old: Weak<Bound>,
}

impl super::State {
    pub(super) fn check_handoff(
        &self,
        id: &str,
        moving: Option<&Transfer>,
    ) -> Result<(), ChannelError> {
        let active = self.transfers.get(id).and_then(|h| h.seat.upgrade());
        match (active, moving) {
            (None, None) => Ok(()),
            (Some(seat), Some(m)) if Arc::ptr_eq(&seat, &m.reservation) => Ok(()),
            (_, Some(_)) => Err("voice call ended during transfer".into()),
            _ => Err("voice session already moving".into()),
        }
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) fn take_binding(&self, session: &VoiceSession) -> Option<Arc<Bound>> {
        let mut state = lock(&self.0.state);
        let moving = state
            .transfers
            .get(&session.id)
            .filter(|h| h.seat.strong_count() != 0)
            .and_then(|h| h.old.upgrade())
            .filter(|b| std::ptr::eq(b.session.as_ref(), session));
        if moving.is_some() {
            state.transfers.remove(&session.id);
        }
        state
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session) && !*b.stopped.borrow())
            .cloned()
            .or(moving)
    }
}

pub(super) struct Transfer {
    reservation: Arc<Seat>,
    pub(super) previous: Arc<Bound>,
    pub(super) video: Option<crate::video::PendingVideo>,
}

impl<S: ConversationStore> VoiceChannel<S> {
    // Synchronous binding has no await point for stage cleanup. Finish a
    // retired transport here only if no other worker already owns teardown.
    pub(super) fn release_ended(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        let current = lock(&self.0.state).sessions.get(&session.id).cloned();
        if let Some(old) = current {
            if old.session.state() != VoiceSessionState::Ended || *old.stopped.borrow() {
                return Err("voice session is already bound".into());
            }
            self.retire(&old, false, true);
        }
        Ok(())
    }

    pub(super) async fn prepare_move(
        &self,
        session: &Arc<VoiceSession>,
        binding: &ChannelBinding,
        backend: Option<&Arc<dyn VoiceBackend>>,
    ) -> Result<Option<Transfer>, ChannelError> {
        let current = lock(&self.0.state).sessions.get(&session.id).cloned();
        let Some(old) = current else { return Ok(None) };
        if !Arc::ptr_eq(&old.session, session) {
            if old.session.state() != VoiceSessionState::Ended && !*old.stopped.borrow() {
                return Err("voice session id already bound".into());
            }
            self.stop(&old);
            wait_for_release(&old).await?;
            return Ok(None);
        }
        if old.room_id == binding.room_id
            || !old.admitted()
            || matches!(
                *lock(&old.readiness),
                super::signals::Readiness::Binding | super::signals::Readiness::Ending
            )
        {
            return Err("voice session already bound".into());
        }
        if session.state() == VoiceSessionState::Ended
            || session.routing_channel() != &self.0.id
            || binding.channel_id != self.0.id
            || backend.is_some_and(|requested| {
                old.backend
                    .as_ref()
                    .is_none_or(|owner| !Arc::ptr_eq(owner, requested))
            })
        {
            return Err("cannot change the transport of a live call".into());
        }
        let seat = Arc::new(Seat {
            id: session.id.clone(),
            room: binding.room_id.clone(),
        });
        if let Some(bridge) = &self.0.media.bridge
            && old.backend.is_some()
        {
            bridge.hold(&seat)?;
        }
        let video = old
            .video
            .get()
            .map(|track| track.prepare_move(&seat))
            .transpose()?;
        let kit = self
            .0
            .kit
            .get()
            .and_then(crate::WeakRoomKit::upgrade)
            .ok_or("channel closed")?;
        crate::voice::admit(
            Arc::clone(&kit.inner),
            &binding.room_id,
            &session.participant_id,
            &binding.channel_id,
            None,
        )
        .await?;
        {
            let mut state = lock(&self.0.state);
            state.transfers.retain(|_, s| s.seat.strong_count() != 0);
            if state.transfers.contains_key(&session.id)
                || !state
                    .sessions
                    .get(&session.id)
                    .is_some_and(|b| Arc::ptr_eq(b, &old))
            {
                return Err("voice session already moving".into());
            }
            state.transfers.insert(
                session.id.clone(),
                Handoff {
                    seat: Arc::downgrade(&seat),
                    old: Arc::downgrade(&old),
                },
            );
        }
        Ok(Some(Transfer {
            reservation: seat,
            previous: old,
            video,
        }))
    }
}

// Stage cleanup is keyed by stream id. It must finish before the next
// binding starts its recorder, recognizer and DSP with the same key.
async fn wait_for_release(old: &Bound) -> Result<(), ChannelError> {
    let mut released = old.released.subscribe();
    released.wait_for(|done| *done).await?;
    Ok(())
}

impl Transfer {
    pub(super) async fn commit<S: ConversationStore>(
        &mut self,
        channel: &VoiceChannel<S>,
    ) -> Result<(), ChannelError> {
        if !channel.retire(&self.previous, true, false) {
            return Err("voice session already closing".into());
        }
        wait_for_release(&self.previous).await?;
        if let Some(pending) = self.video.as_mut() {
            pending.drained().await;
        }
        lock(&channel.0.state).check_handoff(&self.previous.session.id, Some(self))?;
        Ok(())
    }
}
