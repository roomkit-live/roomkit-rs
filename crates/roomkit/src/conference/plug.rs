//! Serialize configuration changes without holding a synchronous lock across I/O.
use super::{ConferenceCapability, ConferenceChannel, ConferenceGrants, Media};
use crate::{
    ConversationStore, RoomKitError,
    model::RoomId,
    voice::{SttProvider, TtsProvider, pipeline::AudioPipelineConfig},
};
use serde_json::json;
use std::sync::Arc;
use tokio::sync::watch;

/// Input processing for a newly attached speech recognizer.
#[derive(Clone, Debug, Default)]
pub struct PlugSttOptions {
    /// The built-in energy detector is used when omitted.
    pub pipeline: Option<AudioPipelineConfig>,
}

/// Processing stages for a model joining a conference without a recognizer.
#[derive(Clone, Debug, Default)]
pub struct PlugRealtimeOptions {
    /// Reuse the active pipeline, or create the default one if necessary.
    pub pipeline: Option<AudioPipelineConfig>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    Plug,
    Unplug,
    Rights,
}

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Start recording new frames from existing and future tracks.
    ///
    /// # Errors
    /// Refuse encrypted media, a missing recorder or replacing an active recorder.
    pub async fn plug_recording(
        &self,
        recording: super::ConferenceRecordingConfig,
        recorder: Option<Arc<dyn crate::recorder::MediaRecorder>>,
    ) -> Result<(), RoomKitError> {
        let _change = self.0.changes.lock().await;
        {
            let mut state = self.state();
            if state.closed || state.media.recording.is_some() {
                return Err(RoomKitError::Value(
                    "conference recording unavailable or already enabled".into(),
                ));
            }
            state.media.recording =
                super::recording::Recordings::new(Some(recording), recorder, self.0.options.e2ee)?;
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }
    /// Finalize recordings without interrupting other media consumers.
    pub async fn unplug_recording(&self) {
        let _change = self.0.changes.lock().await;
        let (records, rooms) = {
            let mut state = self.state();
            let Some(records) = state.media.recording.take() else {
                return;
            };
            let rooms: Vec<_> = state
                .rooms
                .values_mut()
                .map(|a| a.meeting.captures.take())
                .collect();
            (records, rooms)
        };
        futures_util::future::join_all(rooms.into_iter().map(|c| c.finish(self))).await;
        self.refresh_rooms(Change::Unplug).await;
        if !records.release(self).await {
            tracing::warn!("conference recording release failed");
        }
    }
    /// Set explicit grants, or derive them from the current consumers.
    pub async fn set_bot_grants(&self, grants: Option<ConferenceGrants>) {
        let _change = self.0.changes.lock().await;
        self.state().media.rights = grants;
        self.refresh_rooms(Change::Rights).await;
    }

    /// Start per-track recognition, including for meetings already underway.
    ///
    /// # Errors
    /// Reject a second recognizer, encryption, diarization or a missing VAD.
    pub async fn plug_stt(
        &self,
        stt: Arc<dyn SttProvider>,
        options: PlugSttOptions,
    ) -> Result<(), RoomKitError> {
        let _change = self.0.changes.lock().await;
        if self.state().media.stt.is_some() {
            return Err(RoomKitError::Value(
                "unplug the current STT provider first".into(),
            ));
        }
        Media::validate(stt.as_ref(), self.0.options.e2ee)?;
        let capture = self.input_pipeline(options.pipeline)?;
        {
            let mut state = self.state();
            if state.closed {
                return Err(RoomKitError::KitClosed);
            }
            state.media.pipeline = Some(capture);
            state.media.stt = Some(stt);
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }

    /// Attach speech synthesis to the bot.
    ///
    /// # Errors
    /// The channel is closed or another provider already owns the bot voice.
    pub async fn plug_tts(&self, tts: Arc<dyn TtsProvider>) -> Result<(), RoomKitError> {
        let _change = self.0.changes.lock().await;
        {
            let mut state = self.state();
            if state.closed {
                return Err(RoomKitError::KitClosed);
            }
            if state.media.tts.is_some() || state.media.model.is_some() {
                return Err(RoomKitError::Value(
                    "unplug the current TTS or realtime provider first".into(),
                ));
            }
            state.media.tts = Some(tts);
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }

    /// Subscribe to selected conference video, including existing publications.
    ///
    /// # Errors
    /// The channel is closed, encrypted or already has a vision provider.
    pub async fn plug_vision(
        &self,
        vision: Arc<dyn crate::video::VisionProvider>,
    ) -> Result<(), RoomKitError> {
        let _change = self.0.changes.lock().await;
        {
            let mut state = self.state();
            if state.closed {
                return Err(RoomKitError::KitClosed);
            }
            if self.0.options.e2ee || state.media.video.provider.is_some() {
                return Err(RoomKitError::Value(
                    "vision needs a free slot and an unencrypted conference".into(),
                ));
            }
            state.media.video.provider = Some(vision);
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }

    /// Stop analyzing video and release tracks the channel no longer uses.
    pub async fn unplug_vision(&self) {
        // Retirement must finish even if the caller is cancelled.
        let channel = self.clone();
        let (finished, done) = tokio::sync::oneshot::channel();
        self.background(async move {
            channel.retire_vision().await;
            let _ = finished.send(());
        });
        if done.await.is_err() {
            tracing::warn!("conference vision retirement interrupted");
        }
    }

    async fn retire_vision(&self) {
        let _change = self.0.changes.lock().await;
        let (provider, users) = {
            let mut state = self.state();
            let Some(provider) = state.media.video.provider.take() else {
                return;
            };
            for a in state.rooms.values_mut() {
                a.meeting.video.clear();
            }
            (provider, std::mem::take(&mut state.media.video.users))
        };
        self.refresh_rooms(Change::Unplug).await;
        if self.0.options.close_providers {
            users.closed().await;
            if provider.close().await.is_err() {
                tracing::warn!("conference vision provider close failed");
            }
        }
    }

    /// Stop transcription and release its pipeline.
    pub async fn unplug_stt(&self) {
        let _change = self.0.changes.lock().await;
        let (stt, recognition, pipeline, lanes) = {
            let mut state = self.state();
            let Some(stt) = state.media.stt.take() else {
                return;
            };
            let (pipe, lanes) = Self::unused_capture(&mut state);
            let recognition = std::mem::take(&mut state.media.recognition);
            recognition.send_replace(());
            (stt, recognition, pipe, lanes)
        };
        for lane in &lanes {
            lane.stop();
        }
        futures_util::future::join_all(lanes.iter().map(|lane| lane.finished())).await;
        self.refresh_rooms(Change::Unplug).await;
        if let Some(pipe) = pipeline {
            pipe.close();
        }
        if self.0.options.close_providers {
            recognition.closed().await;
            if stt.close().await.is_err() {
                tracing::warn!("conference recognizer close failed");
            }
        }
    }

    /// Remove the bot's speech synthesizer.
    pub async fn unplug_tts(&self) {
        let _change = self.0.changes.lock().await;
        let Some(tts) = self.state().media.tts.take() else {
            return;
        };
        let voices: Vec<_> = self
            .state()
            .rooms
            .values()
            .map(|a| Arc::clone(&a.meeting.voice))
            .collect();
        for voice in voices {
            voice.stop(self.0.backend.as_ref()).await;
        }
        self.refresh_rooms(Change::Unplug).await;
        if self.0.options.close_providers && tts.close().await.is_err() {
            tracing::warn!("conference synthesizer close failed");
        }
    }

    fn input_pipeline(
        &self,
        config: Option<AudioPipelineConfig>,
    ) -> Result<Arc<crate::voice::AudioPipeline>, RoomKitError> {
        if let Some(pipe) = self.state().media.pipeline.clone() {
            if config.is_some() {
                return Err(RoomKitError::Value(
                    "unplug all input consumers before changing the pipeline".into(),
                ));
            }
            return Ok(pipe);
        }
        Media::capture(config, self.0.options.close_providers)
    }
    fn unused_capture(
        state: &mut super::State,
    ) -> (
        Option<Arc<crate::voice::AudioPipeline>>,
        Vec<Arc<super::ConferenceLane>>,
    ) {
        if state.media.model.is_some() || state.media.stt.is_some() {
            return (None, vec![]);
        }
        let lanes = state
            .rooms
            .values_mut()
            .flat_map(|a| std::mem::take(&mut a.meeting.lanes).into_values())
            .collect();
        (state.media.pipeline.take(), lanes)
    }
    /// Add a model to existing meetings and future bot connections.
    ///
    /// # Errors
    /// Reject encrypted media, conflicting outputs or competing pipelines.
    pub async fn plug_realtime(
        &self,
        config: Arc<dyn super::ConferenceModel>,
        options: PlugRealtimeOptions,
    ) -> Result<(), RoomKitError> {
        let _change = self.0.changes.lock().await;
        {
            let state = self.state();
            if state.closed
                || self.0.options.e2ee
                || state.media.model.is_some()
                || state.media.tts.is_some()
            {
                return Err(RoomKitError::Value(
                    "conference model needs clear audio and exclusive output".into(),
                ));
            }
        }
        let pipe = self.input_pipeline(options.pipeline)?;
        let host = self.build_model(config.as_ref())?;
        if let Ok(kit) = self.kit() {
            host.wire(kit.inner.wiring())?;
        }
        {
            let mut state = self.state();
            if state.closed {
                return Err(RoomKitError::KitClosed);
            }
            state.media.model = Some(host);
            state.media.pipeline = Some(pipe);
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }
    /// End model sessions while preserving any independent recognition or recording.
    pub async fn unplug_realtime(&self) {
        let _change = self.0.changes.lock().await;
        let lease = self.0.operations.read().await;
        let (finished, completion) = tokio::sync::oneshot::channel();
        let (host, rooms, (pipe, lanes)) = {
            let mut state = self.state();
            if state.closed {
                return;
            }
            let Some(host) = state.media.model.take() else {
                return;
            };
            state.retiring_model = Some(completion);
            let rooms: Vec<_> = state
                .rooms
                .values_mut()
                .map(|a| {
                    (
                        std::mem::take(&mut a.meeting.model),
                        Arc::clone(&a.meeting.voice),
                        a.meeting.bot.clone(),
                        a.work.subscribe(),
                    )
                })
                .collect();
            (host, rooms, Self::unused_capture(&mut state))
        };
        let mut clean = true;
        for (room, voice, bot, _work) in rooms {
            voice.stop(self.0.backend.as_ref()).await;
            if let Some(bot) = bot {
                voice
                    .end_model(self.0.backend.as_ref(), &bot, host.output_rate())
                    .await;
            }
            clean &= room.stop().await;
        }
        drop(lease);
        for lane in &lanes {
            lane.stop();
        }
        futures_util::future::join_all(lanes.iter().map(|l| l.finished())).await;
        self.refresh_rooms(Change::Unplug).await;
        if let Some(pipe) = pipe {
            pipe.close();
        }
        if !matches!(
            tokio::time::timeout(super::binding::DRAIN, host.shutdown()).await,
            Ok(Ok(()))
        ) {
            tracing::warn!("conference model shutdown failed");
            clean = false;
        }
        let _ = finished.send(clean);
        let mut state = self.state();
        if !state.closed {
            state.retiring_model = None;
        }
    }
    async fn refresh_rooms(&self, change: Change) {
        let rooms: Vec<_> = self
            .state()
            .rooms
            .iter()
            // No live subscriptions to retire during the first join. The
            // pending bot and each track recheck consumers before admission.
            .filter(|(_, a)| change != Change::Unplug || a.meeting.bot.is_some())
            .map(|(id, a)| {
                (
                    id.clone(),
                    a.lifetime.subscribe(),
                    Arc::clone(&a.meeting.gate),
                )
            })
            .collect();
        for (room, lifetime, gate) in rooms {
            drop(gate.lock().await);
            if self.activity(&room, &lifetime).is_err() {
                continue;
            }
            if change == Change::Plug {
                self.resume(&room, &lifetime).await;
            }
            if change == Change::Unplug {
                if !self.state().media.needed() {
                    self.retire(&room).await;
                    continue;
                }
                self.release_unused(&room).await;
            }
            let rejoined = self.align(&room, &lifetime, change == Change::Rights).await;
            if (change == Change::Plug || rejoined)
                && self.reconcile(&room, &lifetime).await.is_err()
            {
                tracing::warn!("conference subscriptions could not be updated");
            }
        }
    }

    async fn release_unused(&self, room: &RoomId) {
        let ids = {
            let state = self.state();
            let Some(a) = state.rooms.get(room) else {
                return;
            };
            a.meeting
                .tracks
                .values()
                .filter(|track| !state.media.consumes(track.kind))
                .map(|t| t.id.clone())
                .collect::<Vec<_>>()
        };
        for id in ids {
            self.release(room, &id).await;
        }
    }
    async fn release_all(&self, room: &RoomId) {
        if let Some(a) = self.state().rooms.get_mut(room) {
            a.meeting.pending.clear();
        }
        let tracks = self
            .state()
            .rooms
            .get(room)
            .map(|a| a.meeting.tracks.clone())
            .unwrap_or_default();
        for id in tracks.keys() {
            self.release(room, id).await;
        }
    }

    async fn retire(&self, room: &RoomId) {
        self.release_all(room).await;
        self.finish_captures(room).await;
        let Some((unit, bot, model, voice)) = self.state().rooms.get_mut(room).and_then(|a| {
            Some((
                a.unit,
                a.meeting.bot.take()?,
                std::mem::take(&mut a.meeting.model),
                std::mem::take(&mut a.meeting.voice),
            ))
        }) else {
            return;
        };
        let _lease = self.0.operations.read().await;
        voice.cancel();
        model.stop().await;
        if self.depart(&bot).await {
            self.ended(unit, &bot).await;
        }
    }

    async fn align(&self, room: &RoomId, lifetime: &watch::Receiver<()>, explicit: bool) -> bool {
        let (bot, held, wanted, unit) = {
            let state = self.state();
            if !explicit && state.media.rights.is_some() {
                return false;
            }
            let Some(a) = state.rooms.get(room) else {
                return false;
            };
            let (Some(bot), Some(held)) = (&a.meeting.bot, a.meeting.grants) else {
                return false;
            };
            (Arc::clone(bot), held, state.media.grants(), a.unit)
        };
        if wanted == held {
            return false;
        }
        let backend = &self.0.backend;
        let update = backend.capabilities() & ConferenceCapability::BOT_GRANT_UPDATE
            != ConferenceCapability::NONE
            && (!wanted.hidden || held.hidden);
        let updated = if update {
            let _lease = self.0.operations.read().await;
            backend.update_bot_grants(&bot, wanted).await.is_ok()
        } else {
            false
        };
        if self.activity(room, lifetime).is_err() {
            return false;
        }
        let current = if updated {
            let mut state = self.state();
            let Some(a) = state
                .rooms
                .get_mut(room)
                .filter(|a| a.meeting.bot.as_ref() == Some(&bot))
            else {
                return false;
            };
            a.meeting.grants = Some(wanted);
            bot
        } else if explicit || widens(held, wanted) {
            self.retire(room).await;
            let Ok(new) = self.connect(room, lifetime).await else {
                return false;
            };
            new
        } else {
            return false;
        };
        self.announce(
            room,
            unit,
            "conference_bot_grants_changed",
            json!({"bot_session_id":current.id,"hidden":wanted.hidden}),
        )
        .await;
        !updated
    }
}

fn widens(held: ConferenceGrants, wanted: ConferenceGrants) -> bool {
    (wanted.subscribe && !held.subscribe)
        || (wanted.publish_audio && !held.publish_audio)
        || (wanted.publish_video && !held.publish_video)
        || (wanted.publish_screen_share && !held.publish_screen_share)
        || (wanted.publish_screen_share_audio && !held.publish_screen_share_audio)
}
