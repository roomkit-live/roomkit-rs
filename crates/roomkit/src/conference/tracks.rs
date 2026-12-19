//! Subscribe only while the bot, binding and publication are all current.
use super::{
    ConferenceChannel, ConferenceTrack, TrackKind, lane::ConferenceLane, observations::Snapshot,
};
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

    pub(super) fn observe(&self, room: &RoomId) -> Snapshot {
        self.state()
            .rooms
            .get_mut(room)
            .map(|a| a.meeting.video.observations.start())
            .unwrap_or_default()
    }

    pub(super) fn reserve(
        &self,
        track: &ConferenceTrack,
        snapshot: &Snapshot,
    ) -> Option<Pending<S>> {
        let mut state = self.state();
        if !state.media.consumes(track.kind)
            || track.participant_id.as_str() == self.0.options.bot_identity
        {
            return None;
        }
        let a = state.rooms.get_mut(&track.room_id)?;
        if !a.collecting || a.meeting.tracks.contains_key(&track.id) {
            return None;
        }
        // A revoked attempt may still owe the service an unsubscribe. The
        // replacement owns the reservation but waits for that operation.
        let gate = if let Some(prev) = a.meeting.pending.get(&track.id) {
            if prev.snapshot.muted(track).is_some() {
                return None;
            }
            Arc::clone(&prev.gate)
        } else {
            Arc::default()
        };
        let token = Arc::new(Reservation {
            gate,
            snapshot: snapshot.clone(),
        });
        a.meeting
            .pending
            .insert(track.id.clone(), Arc::clone(&token));
        Some(Pending {
            channel: self.clone(),
            track: track.clone(),
            token,
        })
    }

    pub(super) async fn subscribe(
        &self,
        pending: Pending<S>,
        lifetime: &watch::Receiver<()>,
    ) -> Result<(), ChannelError> {
        let track = &pending.track;
        let room = &track.room_id;
        if !self.state().media.consumes(track.kind) || !pending.current() {
            return Ok(());
        }
        let bot = self.connect(room, lifetime).await?;
        let _gate = pending.token.gate.lock().await;
        let _lease = self.0.operations.read().await;
        if !self.state().media.consumes(track.kind) || !pending.current() {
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
        if track.kind == TrackKind::Audio
            && a.collecting
            && a.meeting
                .tracks
                .get(&track.id)
                .is_some_and(|t| t.kind == track.kind && t.participant_id == track.participant_id)
        {
            if let Some(rec) = recordings {
                a.meeting.captures.feed(
                    self,
                    &rec,
                    a.unit,
                    track,
                    super::recording::input(&frame),
                    super::recording::Source::Remote,
                );
            }
            if let Some(lane) = a.meeting.lanes.get(&track.id) {
                lane.submit(frame);
            }
        }
    }

    // A transport can announce departure without a final unpublish for every camera.
    pub(super) async fn release_video(
        &self,
        room: &RoomId,
        publisher: &crate::model::ParticipantId,
    ) {
        let ids = {
            let mut state = self.state();
            let Some(a) = state.rooms.get_mut(room) else {
                return;
            };
            a.meeting.video.observations.left(publisher);
            let ids = a
                .meeting
                .tracks
                .values()
                .filter(|t| t.kind != TrackKind::Audio && &t.participant_id == publisher)
                .map(|t| t.id.clone())
                .collect::<Vec<_>>();
            for id in &ids {
                a.meeting.video.remove(id);
            }
            ids
        };
        for id in ids {
            self.release(room, &id).await;
        }
    }

    pub(super) async fn release(&self, room: &RoomId, id: &str) {
        let _lease = self.0.operations.read().await;
        let (lane, bot, writer) = {
            let mut state = self.state();
            let Some(a) = state.rooms.get_mut(room) else {
                return;
            };
            a.meeting.video.observations.removed(id);
            a.meeting.video.remove(id);
            a.meeting.model.mixer.remove(id);
            a.meeting.pending.remove(id);
            if a.meeting.tracks.remove(id).is_none() {
                return;
            }
            (
                a.meeting.lanes.remove(id),
                a.meeting.bot.clone(),
                a.meeting
                    .captures
                    .writers
                    .remove(&(super::recording::Source::Remote, id.to_owned())),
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

    // A recorder may already own the subscription when a recognizer or model joins.
    fn start_missing_lanes(&self, room: &RoomId) {
        let mut state = self.state();
        let Some(pipe) = state.media.pipeline.clone() else {
            return;
        };
        let Some(a) = state.rooms.get_mut(room).filter(|a| a.collecting) else {
            return;
        };
        for (id, track) in &a.meeting.tracks {
            if track.kind != TrackKind::Audio {
                continue;
            }
            a.meeting.lanes.entry(id.clone()).or_insert_with(|| {
                ConferenceLane::start(self, track.clone(), Arc::clone(&pipe), a.unit)
            });
        }
    }
    pub(super) async fn reconcile(
        &self,
        room: &RoomId,
        lifetime: &watch::Receiver<()>,
    ) -> Result<(), ChannelError> {
        let Some(serial) = self
            .state()
            .rooms
            .get(room)
            .map(|a| Arc::clone(&a.meeting.reconcile))
        else {
            return Ok(());
        };
        let _guard = serial.lock().await;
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
        self.restart_video(room);
        self.start_missing_lanes(room);
        let snapshot = self.observe(room);
        let people = {
            let _lease = self.0.operations.read().await;
            self.activity(room, lifetime)?;
            self.0.backend.list_participants(room).await?
        };
        for track in people.into_iter().flat_map(|p| p.tracks) {
            if &track.room_id == room
                && self.activity(room, lifetime).is_ok()
                && let Some(token) = self.reserve(&track, &snapshot)
            {
                self.subscribe(token, lifetime).await?;
            }
        }
        Ok(())
    }
}

pub(super) struct Reservation {
    gate: Arc<tokio::sync::Mutex<()>>,
    snapshot: Snapshot,
}

pub(super) struct Pending<S: ConversationStore> {
    channel: ConferenceChannel<S>,
    track: ConferenceTrack,
    token: Arc<Reservation>,
}
impl<S: ConversationStore> Pending<S> {
    fn owns(&self, a: &super::Attachment) -> bool {
        a.collecting
            && a.meeting
                .pending
                .get(&self.track.id)
                .is_some_and(|t| Arc::ptr_eq(t, &self.token))
    }
    fn current(&self) -> bool {
        self.token.snapshot.muted(&self.track).is_some()
            && self
                .channel
                .state()
                .rooms
                .get(&self.track.room_id)
                .is_some_and(|a| self.owns(a))
    }
    fn accept(&self, bot: &Arc<super::BotSession>) -> bool {
        let mut state = self.channel.state();
        if !state.media.consumes(self.track.kind) {
            return false;
        }
        let state = &mut *state;
        let pipeline = state.media.pipeline.clone();
        let Some(a) = state.rooms.get_mut(&self.track.room_id).filter(|a| {
            self.owns(a) && a.meeting.bot.as_ref().is_some_and(|b| Arc::ptr_eq(b, bot))
        }) else {
            return false;
        };
        let mut track = self.track.clone();
        let Some(muted) = self.token.snapshot.muted(&track) else {
            return false;
        };
        track.muted = muted;
        a.meeting.tracks.insert(track.id.clone(), track.clone());
        if track.kind != TrackKind::Audio {
            a.meeting
                .video
                .start(&self.channel, &track, &state.media.video);
        } else if let Some(pipe) = pipeline {
            a.meeting.lanes.insert(
                self.track.id.clone(),
                ConferenceLane::start(&self.channel, self.track.clone(), pipe, a.unit),
            );
        }
        true
    }
}
impl<S: ConversationStore> Drop for Pending<S> {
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
