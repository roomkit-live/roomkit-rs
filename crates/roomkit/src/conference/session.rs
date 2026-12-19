//! Joins serialize per attachment. A late join cannot become a new room's bot.
use super::{
    BotSession, ConferenceChannel, ConferenceGrants, ConferenceTrack, lane::ConferenceLane,
};
use crate::{
    ConversationStore, RoomKitError,
    model::{Metadata, RoomId},
    tasks::{Marks, Unit},
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, watch};

#[derive(Default)]
pub(super) struct Meeting {
    pub model: Arc<super::model::ModelRoom>,
    pub video: super::vision::VideoTracks,
    pub captures: super::recording::Captures,
    pub voice: Arc<super::playback::Playback>,
    pub reconcile: Arc<Mutex<()>>,
    pub gate: Arc<Mutex<()>>,
    pub bot: Option<Arc<BotSession>>,
    pub grants: Option<ConferenceGrants>,
    pub tracks: BTreeMap<String, ConferenceTrack>,
    pub lanes: BTreeMap<String, Arc<ConferenceLane>>,
    pub pending: BTreeMap<String, Arc<super::tracks::Reservation>>,
}

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Start the bot if media processing needs one (RFC §12.10.4).
    ///
    /// # Errors
    /// No attached room, no media, or a rejected connection.
    pub async fn ensure_bot(&self, room_id: &RoomId) -> Result<BotSession, crate::ChannelError> {
        let lifetime = self.attachment(room_id)?;
        self.connect(room_id, &lifetime)
            .await
            .map(|bot| (*bot).clone())
    }

    pub(super) async fn try_join(&self, room: &RoomId, lifetime: &watch::Receiver<()>) -> bool {
        if !self.state().media.needed() {
            return true;
        }
        match self.connect(room, lifetime).await {
            Ok(_) => true,
            Err(e)
                if matches!(
                    e.downcast_ref::<RoomKitError>(),
                    Some(RoomKitError::RoomNotAttached(_))
                ) =>
            {
                false
            }
            Err(_) => {
                tracing::warn!("conference bot join failed, continuing without media");
                true
            }
        }
    }

    pub(super) async fn connect(
        &self,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
    ) -> Result<Arc<BotSession>, crate::ChannelError> {
        let gone = || RoomKitError::RoomNotAttached(room.clone());
        if !self.bound(&self.kit()?, room, lifetime).await? {
            return Err(gone().into());
        }
        let gate = self
            .state()
            .rooms
            .get(room)
            .map(|a| Arc::clone(&a.meeting.gate))
            .ok_or_else(gone)?;
        let guard = gate.lock().await;
        let (unit, _activity) = self.activity(room, lifetime)?;
        let grants = {
            let state = self.state();
            let a = state.rooms.get(room).ok_or_else(gone)?;
            if !Arc::ptr_eq(&a.meeting.gate, &gate) {
                return Err(gone().into());
            }
            if let Some(bot) = &a.meeting.bot {
                return Ok(Arc::clone(bot));
            }
            if !state.media.needed() {
                return Err(RoomKitError::ConferenceCapability(
                    "a transport-only conference has no need for a bot".into(),
                )
                .into());
            }
            state.media.grants()
        };
        let bot = Marks::current()
            .with(unit)
            .scoped(self.join(room, lifetime, grants))
            .await?;
        drop(guard);
        self.announce(
            room,
            unit,
            "conference_started",
            json!({"bot_session_id":bot.id}),
        )
        .await;
        self.activity(room, lifetime)?;
        self.started(&bot).await;
        Ok(bot)
    }

    async fn join(
        &self,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
        grants: ConferenceGrants,
    ) -> Result<Arc<BotSession>, crate::ChannelError> {
        let _lease = self.0.operations.read().await;
        self.activity(room, lifetime)?;
        let identity = &self.0.options.bot_identity;
        let bot = Arc::new(self.0.backend.join_as_bot(room, identity, grants).await?);
        if bot.identity == *identity
            && self
                .0
                .kit
                .get()
                .and_then(crate::WeakRoomKit::upgrade)
                .is_some_and(|kit| self.registered(&kit))
            && bot.room_id == *room
        {
            let mut state = self.state();
            if state.media.needed()
                && let Some(a) = state
                    .rooms
                    .get_mut(room)
                    .filter(|a| lifetime.same_channel(&a.lifetime.subscribe()))
            {
                a.meeting.bot = Some(Arc::clone(&bot));
                a.meeting.grants = Some(grants);
                return Ok(bot);
            }
        }
        self.depart(&bot).await;
        Err(RoomKitError::RoomNotAttached(room.clone()).into())
    }

    pub(super) fn probe(&self, room: &RoomId) {
        if !self.state().media.needed() {
            return;
        }
        let Ok(lifetime) = self.attachment(room) else {
            return;
        };
        let Ok((unit, activity)) = self.activity(room, &lifetime) else {
            return;
        };
        let channel = self.clone();
        let room = room.clone();
        self.background(async move {
            let _probe = activity;
            Marks::current()
                .with(unit)
                .scoped(channel.resume(&room, &lifetime))
                .await;
        });
    }

    pub(super) async fn resume(&self, room: &RoomId, lifetime: &watch::Receiver<()>) {
        let occupied = {
            let _lease = self.0.operations.read().await;
            if self.activity(room, lifetime).is_err()
                || self
                    .state()
                    .rooms
                    .get(room)
                    .is_none_or(|a| a.meeting.bot.is_some())
            {
                return;
            }
            let Ok(people) = self.0.backend.list_participants(room).await else {
                tracing::warn!("conference occupancy unavailable");
                return;
            };
            people
                .iter()
                .any(|p| p.participant_id.as_str() != self.0.options.bot_identity)
        };
        if occupied {
            self.try_join(room, lifetime).await;
        }
    }

    pub(super) async fn announce(
        &self,
        room: &RoomId,
        unit: Unit,
        name: &str,
        payload: serde_json::Value,
    ) {
        let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) else {
            return;
        };
        let event = crate::events::FrameworkEvent {
            r#type: name.into(),
            room_id: Some(room.clone()),
            channel_id: Some(self.0.id.clone()),
            event_id: None,
            timestamp: kit.inner.environment().now(),
            data: payload.as_object().cloned().unwrap_or_else(Metadata::new),
        };
        if let Some(handled) = kit
            .inner
            .events
            .emit_in_unit(&kit.inner.tasks, event, None, unit)
            && tokio::time::timeout(super::binding::DRAIN, handled.wait())
                .await
                .is_err()
        {
            tracing::warn!("conference event handler exceeded deadline");
        }
    }

    pub(super) async fn depart(&self, bot: &BotSession) -> bool {
        self.state()
            .leaving
            .entry(bot.room_id.clone())
            .or_default()
            .insert(bot.id.clone(), None);
        let result = tokio::time::timeout(super::binding::DRAIN, self.0.backend.leave(bot)).await;
        let mut state = self.state();
        let Some(sessions) = state.leaving.get_mut(&bot.room_id) else {
            return false;
        };
        let status = match result {
            Ok(Ok(())) => {
                sessions.remove(&bot.id);
                if sessions.is_empty() {
                    state.leaving.remove(&bot.room_id);
                }
                return true;
            }
            Ok(Err(_)) => "failed",
            Err(_) => "timed out",
        };
        sessions.insert(bot.id.clone(), Some(status));
        tracing::warn!(status, "conference bot departure not confirmed");
        false
    }

    pub(super) async fn ended(&self, unit: Unit, bot: &BotSession) {
        let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) else {
            return;
        };
        let duration = kit
            .inner
            .environment()
            .now()
            .duration_since(bot.joined_at)
            .unwrap_or_default();
        self.announce(
            &bot.room_id,
            unit,
            "conference_ended",
            json!({"bot_session_id":bot.id,"duration_ms":duration.as_millis()}),
        )
        .await;
    }

    pub(super) async fn lost(&self, bot: BotSession) {
        let room = &bot.room_id;
        let (unit, mut lifetime, lanes, captures, model) = {
            let mut state = self.state();
            let Some(a) = state.rooms.get_mut(room) else {
                return;
            };
            if a.meeting.bot.as_ref().is_none_or(|b| b.id != bot.id) {
                return;
            }
            a.meeting.voice.cancel();
            a.meeting.voice = Arc::default();
            a.meeting.bot = None;
            a.meeting.pending.clear();
            a.meeting.video.clear();
            a.meeting.tracks.clear();
            (
                a.unit,
                a.lifetime.subscribe(),
                std::mem::take(&mut a.meeting.lanes),
                a.meeting.captures.take(),
                std::mem::take(&mut a.meeting.model),
            )
        };
        for lane in lanes.values() {
            lane.stop();
        }
        futures_util::future::join_all(lanes.values().map(|lane| lane.finished())).await;
        model.stop().await;
        captures.finish(self).await;
        self.ended(unit, &bot).await;
        let channel = self.clone();
        self.background(async move {
            for ms in [500, 1000, 2000, 4000, 8000] {
                tokio::select! { _=lifetime.changed()=>return, ()=tokio::time::sleep(Duration::from_millis(ms))=>{} }
                if channel
                    .state()
                    .rooms
                    .get(&bot.room_id)
                    .is_none_or(|a| !a.collecting || a.meeting.bot.is_some())
                {
                    return;
                }
                if channel.connect(&bot.room_id, &lifetime).await.is_ok() {
                    return;
                }
            }
            tracing::warn!("conference bot rejoin attempts exhausted");
        });
    }
}
