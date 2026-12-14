//! Subscribe only while the bot, binding and publication are all current.
use super::{ConferenceChannel, ConferenceTrack, TrackKind, lane::ConferenceLane};
use crate::{ChannelError, ConversationStore, model::RoomId, voice::AudioFrame};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::watch;

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Currently active input lanes, keyed by service track identifier.
    pub fn active_lanes(&self) -> BTreeMap<String, Arc<ConferenceLane>> {
        self.state()
            .rooms
            .values()
            .flat_map(|a| a.meeting.lanes.clone())
            .collect()
    }

    pub(super) fn reserve(&self, track: &ConferenceTrack) -> Option<Arc<()>> {
        let mut state = self.state();
        if track.kind != TrackKind::Audio
            || !state.media.listens()
            || track.participant_id.as_str() == self.0.options.bot_identity
        {
            return None;
        }
        let a = state.rooms.get_mut(&track.room_id)?;
        if !a.collecting
            || a.meeting.tracks.contains_key(&track.id)
            || a.meeting.pending.contains_key(&track.id)
        {
            return None;
        }
        let token = Arc::new(());
        a.meeting
            .pending
            .insert(track.id.clone(), Arc::clone(&token));
        Some(token)
    }

    pub(super) async fn subscribe(
        &self,
        track: ConferenceTrack,
        token: Arc<()>,
        lifetime: &watch::Receiver<()>,
    ) -> Result<(), ChannelError> {
        let room = &track.room_id;
        let pending = Pending {
            channel: self,
            track: &track,
            token,
        };
        if !pending.current() {
            return Ok(());
        }
        let bot = self.connect(room, lifetime).await?;
        let _lease = self.0.operations.read().await;
        if !pending.current() {
            return Ok(());
        }
        self.0.backend.subscribe_track(&bot, &track.id).await?;
        if !pending.accept(&bot) {
            self.0.backend.unsubscribe_track(&bot, &track.id).await?;
        }
        Ok(())
    }

    pub(super) fn audio(&self, track: &ConferenceTrack, frame: AudioFrame) {
        let mut state = self.state();
        let recordings = state.media.recording.clone();
        let Some(a) = state.rooms.get_mut(&track.room_id) else {
            return;
        };
        if a.collecting
            && a.meeting
                .tracks
                .get(&track.id)
                .is_some_and(|t| t.participant_id == track.participant_id)
        {
            if let Some(rec) = recordings {
                a.meeting
                    .captures
                    .feed(self, &rec, a.unit, track, super::recording::input(&frame));
            }
            if let Some(lane) = a.meeting.lanes.get(&track.id) {
                lane.submit(frame);
            }
        }
    }

    pub(super) async fn release(&self, room: &RoomId, id: &str) {
        let _lease = self.0.operations.read().await;
        let (lane, bot, writer) = {
            let mut state = self.state();
            let Some(a) = state.rooms.get_mut(room) else {
                return;
            };
            a.meeting.pending.remove(id);
            if a.meeting.tracks.remove(id).is_none() {
                return;
            }
            (
                a.meeting.lanes.remove(id),
                a.meeting.bot.clone(),
                a.meeting.captures.writers.remove(id),
            )
        };
        if let Some(lane) = lane {
            lane.stop();
            lane.finished().await;
        }
        if let Some(writer) = writer {
            writer.finish(self).await;
        }
        if let Some(bot) = bot
            && self.0.backend.unsubscribe_track(&bot, id).await.is_err()
        {
            tracing::warn!("unsubscribe failed, ignoring further frames");
        }
    }

    pub(super) async fn reconcile(
        &self,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
    ) -> Result<(), ChannelError> {
        let Some((collect, ids)) = self
            .state()
            .rooms
            .get(room)
            .filter(|a| a.meeting.bot.is_some() && lifetime.same_channel(&a.lifetime.subscribe()))
            .map(|a| {
                (
                    a.collecting,
                    a.meeting.tracks.keys().cloned().collect::<Vec<_>>(),
                )
            })
        else {
            return Ok(());
        };
        if !collect {
            self.finish_captures(room).await;
            for id in ids {
                self.release(room, &id).await;
            }
            return Ok(());
        }
        let people = {
            let _lease = self.0.operations.read().await;
            self.activity(room, lifetime)?;
            self.0.backend.list_participants(room).await?
        };
        for track in people.into_iter().flat_map(|p| p.tracks) {
            if &track.room_id == room
                && self.activity(room, lifetime).is_ok()
                && let Some(token) = self.reserve(&track)
            {
                self.subscribe(track, token, lifetime).await?;
            }
        }
        Ok(())
    }
}

struct Pending<'a, S: ConversationStore> {
    channel: &'a ConferenceChannel<S>,
    track: &'a ConferenceTrack,
    token: Arc<()>,
}
impl<S: ConversationStore> Pending<'_, S> {
    fn owns(&self, a: &super::Attachment) -> bool {
        a.collecting
            && a.meeting
                .pending
                .get(&self.track.id)
                .is_some_and(|t| Arc::ptr_eq(t, &self.token))
    }
    fn current(&self) -> bool {
        self.channel
            .state()
            .rooms
            .get(&self.track.room_id)
            .is_some_and(|a| self.owns(a))
    }
    fn accept(&self, bot: &Arc<super::BotSession>) -> bool {
        let mut state = self.channel.state();
        if !state.media.listens() {
            return false;
        }
        let pipeline = state.media.pipeline.clone();
        let Some(a) = state.rooms.get_mut(&self.track.room_id).filter(|a| {
            self.owns(a) && a.meeting.bot.as_ref().is_some_and(|b| Arc::ptr_eq(b, bot))
        }) else {
            return false;
        };
        a.meeting
            .tracks
            .insert(self.track.id.clone(), self.track.clone());
        if let Some(pipe) = pipeline {
            a.meeting.lanes.insert(
                self.track.id.clone(),
                ConferenceLane::start(self.channel, self.track.clone(), pipe, a.unit),
            );
        }
        true
    }
}
impl<S: ConversationStore> Drop for Pending<'_, S> {
    fn drop(&mut self) {
        if let Some(a) = self.channel.state().rooms.get_mut(&self.track.room_id)
            && a.meeting
                .pending
                .get(&self.track.id)
                .is_some_and(|t| Arc::ptr_eq(t, &self.token))
        {
            a.meeting.pending.remove(&self.track.id);
        }
    }
}
