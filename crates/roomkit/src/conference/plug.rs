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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    Plug,
    Unplug,
    Rights,
}

impl<S: ConversationStore> ConferenceChannel<S> {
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
        let capture = Media::capture(stt.as_ref(), self.0.options.e2ee, options.pipeline)?;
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
            if state.media.tts.is_some() {
                return Err(RoomKitError::Value(
                    "unplug the current TTS provider first".into(),
                ));
            }
            state.media.tts = Some(tts);
        }
        self.refresh_rooms(Change::Plug).await;
        Ok(())
    }

    /// Stop transcription and release its pipeline.
    pub async fn unplug_stt(&self) {
        let _change = self.0.changes.lock().await;
        let (stt, pipeline) = {
            let mut state = self.state();
            let Some(stt) = state.media.stt.take() else {
                return;
            };
            for a in state.rooms.values_mut() {
                for lane in std::mem::take(&mut a.meeting.lanes).into_values() {
                    lane.stop();
                }
            }
            (stt, state.media.pipeline.take())
        };
        self.refresh_rooms(Change::Unplug).await;
        if let Some(pipe) = pipeline {
            pipe.close();
        }
        if self.0.options.close_providers && stt.close().await.is_err() {
            tracing::warn!("conference recognizer close failed");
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

    async fn refresh_rooms(&self, change: Change) {
        let rooms: Vec<_> = self
            .state()
            .rooms
            .iter()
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
                if !self.state().media.listens() {
                    self.release_all(&room).await;
                }
            }
            let rejoined = self.align(&room, &lifetime, change == Change::Rights).await;
            if (change == Change::Plug || rejoined)
                && self.reconcile(&room, &lifetime).await.is_err()
            {
                tracing::warn!("conference subscriptions could not be updated");
            }
        }
    }

    async fn release_all(&self, room: &RoomId) {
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
        let Some((unit, bot)) = self
            .state()
            .rooms
            .get_mut(room)
            .and_then(|a| Some((a.unit, a.meeting.bot.take()?)))
        else {
            return;
        };
        let _lease = self.0.operations.read().await;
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
