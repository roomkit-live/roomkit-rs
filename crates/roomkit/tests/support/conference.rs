//! Scripted external service for the public API and shared scenarios.
use futures_util::future::BoxFuture;
use roomkit::{
    BotSession, ChannelError, ConferenceAccess, ConferenceBackend, ConferenceCapability,
    ConferenceGrants, ConferenceParticipant, ConferenceTrack,
    conference::{BackendMintAccessOptions, EnsureRoomOptions, ParticipantCallback},
    model::{ParticipantId, RoomId},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, OnceLock};
type Hold = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;
#[derive(serde::Deserialize)]
pub(crate) struct Fault {
    method: String,
    #[serde(default)]
    after: usize,
    gate: Option<String>,
    #[serde(default)]
    ignores_cancel: bool,
    fail: Option<String>,
}
struct Pending<'a> {
    service: &'a Service,
    index: usize,
    done: bool,
}
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if let Some(Value::Object(call)) = self.service.calls.lock().unwrap().get_mut(self.index) {
            call.insert("cancelled".into(), json!(true));
        }
    }
}
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct Service {
    pub(crate) faults: Mutex<Vec<Fault>>,
    pub(crate) hold: Option<Hold>,
    retained: Arc<tokio::sync::RwLock<()>>,
    pub(crate) capabilities: ConferenceCapability,
    pub(crate) address_keys: Vec<String>,
    pub(crate) occupants: Vec<ConferenceParticipant>,
    pub(crate) calls: Mutex<Vec<Value>>,
    pub(crate) paused: bool,
    pub(crate) stop: Option<Notify>,
    pub(crate) room_stop: Option<Notify>,
    pub(crate) fail_close: bool,
    pub(crate) catch_up: bool,
    pub(crate) requested: Notify,
    pub(crate) resume: Notify,
    pub(crate) utterances: Mutex<Vec<(String, bool)>>,
    pub(crate) bots: Mutex<Vec<(BotSession, ConferenceGrants)>>,
    sequence: std::sync::atomic::AtomicUsize,
    pub(crate) joined_at: Option<roomkit::model::Timestamp>,
    pub(crate) tracks: Mutex<std::collections::BTreeMap<String, ConferenceTrack>>,
    pub(crate) present:
        Mutex<std::collections::BTreeMap<(RoomId, ParticipantId), ConferenceParticipant>>,
    pub(crate) track_published: OnceLock<roomkit::conference::TrackCallback>,
    pub(crate) track_unpublished: OnceLock<roomkit::conference::TrackCallback>,
    pub(crate) track_muted: OnceLock<roomkit::conference::TrackCallback>,
    pub(crate) track_unmuted: OnceLock<roomkit::conference::TrackCallback>,
    pub(crate) track_video: OnceLock<roomkit::conference::TrackVideoCallback>,
    pub(crate) track_audio: OnceLock<roomkit::conference::TrackAudioCallback>,
    pub(crate) active_speaker_changed: OnceLock<roomkit::conference::ActiveSpeakerCallback>,
    pub(crate) connection_quality: OnceLock<roomkit::conference::ConnectionQualityCallback>,
    pub(crate) bot_session_ended: OnceLock<roomkit::conference::BotSessionEndedCallback>,
    join: OnceLock<ParticipantCallback>,
    leave: OnceLock<ParticipantCallback>,
}

impl Service {
    pub(crate) fn with_capabilities(
        capabilities: ConferenceCapability,
        occupants: Vec<ConferenceParticipant>,
    ) -> Self {
        Self {
            capabilities,
            occupants,
            ..Self::default()
        }
    }

    // The service can still receive an arrival after its consumer shut down.
    // Keep the raw callback available for the seal and lock tests.
    pub(crate) async fn report(
        &self,
        room: &RoomId,
        participant: ConferenceParticipant,
        joined: bool,
    ) -> Result<(), ChannelError> {
        let key = (room.clone(), participant.participant_id.clone());
        if joined {
            self.present
                .lock()
                .unwrap()
                .insert(key, participant.clone());
        } else {
            self.present.lock().unwrap().remove(&key);
        }
        match self.callback(room, participant, joined).await {
            Err(error)
                if matches!(error.downcast_ref(), Some(roomkit::RoomKitError::KitClosed)) =>
            {
                Ok(())
            }
            result => result,
        }
    }

    pub(crate) async fn callback(
        &self,
        room: &RoomId,
        participant: ConferenceParticipant,
        joined: bool,
    ) -> Result<(), ChannelError> {
        let callback = if joined { &self.join } else { &self.leave };
        callback.get().unwrap()(room.clone(), participant).await
    }

    fn next_fault(&self, method: &Value) -> Option<Fault> {
        let mut faults = self.faults.lock().unwrap();
        let index = faults.iter().position(|f| method == &f.method)?;
        let fault = faults.get_mut(index)?;
        if fault.after > 0 {
            fault.after -= 1;
            return None;
        }
        Some(faults.remove(index))
    }
    async fn enter(&self, call: Value) -> Result<(), ChannelError> {
        let fault = self.next_fault(call.get("call").unwrap());
        let index = {
            let mut calls = self.calls.lock().unwrap();
            let index = calls.len();
            calls.push(call);
            index
        };
        let Some(fault) = fault else { return Ok(()) };
        if let (Some(gate), Some(hold)) = (fault.gate, &self.hold) {
            let mut pending = Pending {
                service: self,
                index,
                done: false,
            };
            let wait = hold(gate);
            if fault.ignores_cancel {
                let lease = Arc::clone(&self.retained).read_owned().await;
                tokio::spawn(async move {
                    let _lease = lease;
                    wait.await;
                })
                .await?;
            } else {
                wait.await;
            }
            pending.done = true;
        }
        match fault.fail {
            None => Ok(()),
            Some(message) => Err(message.into()),
        }
    }
    fn record(&self, call: Value) {
        self.calls.lock().unwrap().push(call);
    }
}

impl ConferenceBackend for Service {
    fn name(&self) -> &'static str {
        "test"
    }
    fn address_keys(&self) -> &[String] {
        &self.address_keys
    }
    fn capabilities(&self) -> ConferenceCapability {
        self.capabilities
    }

    fn ensure_room<'a>(
        &'a self,
        room: &'a RoomId,
        options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"ensure_room","room_id":room,"e2ee":options.e2ee}));
            Ok(())
        })
    }

    fn close_room<'a>(&'a self, room: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"close_room","room_id":room}));
            if let Some(stop) = &self.room_stop {
                stop.notify_one();
                self.resume.notified().await;
            }
            Ok(())
        })
    }

    fn mint_access<'a>(
        &'a self,
        room: &'a RoomId,
        id: &'a ParticipantId,
        grants: ConferenceGrants,
        options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"mint_access","room_id":room,"participant_id":id,"grants":grants,
                                "display_name":options.display_name,"attributes":options.attributes})).await?;
            self.requested.notify_one();
            if self.paused {
                self.resume.notified().await;
            }
            Ok(ConferenceAccess::new(
                "wss://example.org".into(),
                "test-credential".into(),
            ))
        })
    }

    fn list_participants<'a>(
        &'a self,
        room: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"list_participants","room_id":room}))
                .await?;
            let mut people = self.occupants.clone();
            people.extend(
                self.present
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|((r, _), _)| r == room)
                    .map(|(_, p)| p.clone()),
            );
            for track in self
                .tracks
                .lock()
                .unwrap()
                .values()
                .filter(|t| &t.room_id == room)
            {
                if let Some(p) = people
                    .iter_mut()
                    .find(|p| p.participant_id == track.participant_id)
                {
                    p.tracks.push(track.clone());
                }
            }
            Ok(people)
        })
    }
    fn on_track_published(&self, callback: roomkit::conference::TrackCallback) {
        assert!(self.track_published.set(callback).is_ok());
    }
    fn on_track_unpublished(&self, callback: roomkit::conference::TrackCallback) {
        assert!(self.track_unpublished.set(callback).is_ok());
    }
    fn on_track_muted(&self, callback: roomkit::conference::TrackCallback) {
        assert!(self.track_muted.set(callback).is_ok());
    }
    fn on_track_unmuted(&self, callback: roomkit::conference::TrackCallback) {
        assert!(self.track_unmuted.set(callback).is_ok());
    }
    fn on_track_video(&self, callback: roomkit::conference::TrackVideoCallback) {
        assert!(self.track_video.set(callback).is_ok());
    }
    fn on_track_audio(&self, callback: roomkit::conference::TrackAudioCallback) {
        assert!(self.track_audio.set(callback).is_ok());
    }
    fn on_active_speaker_changed(&self, callback: roomkit::conference::ActiveSpeakerCallback) {
        assert!(self.active_speaker_changed.set(callback).is_ok());
    }
    fn on_connection_quality(&self, callback: roomkit::conference::ConnectionQualityCallback) {
        assert!(self.connection_quality.set(callback).is_ok());
    }
    fn on_bot_session_ended(&self, callback: roomkit::conference::BotSessionEndedCallback) {
        assert!(self.bot_session_ended.set(callback).is_ok());
    }
    fn join_as_bot<'a>(
        &'a self,
        room: &'a RoomId,
        identity: &'a str,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<BotSession, ChannelError>> {
        Box::pin(async move {
            let id = self
                .sequence
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut bot =
                BotSession::new(format!("bot-{room}-{id}"), room.clone(), identity.into());
            if let Some(joined_at) = self.joined_at {
                bot.joined_at = joined_at;
            }
            self.enter(json!({"call":"join_as_bot","room_id":room,"identity":identity,"grants":grants,"session":bot.id})).await?;
            if self.catch_up {
                let guest = ConferenceParticipant::new(ParticipantId::new("guest")?);
                self.report(room, guest.clone(), true).await?;
                let track = ConferenceTrack::new(
                    "mic".into(),
                    room.clone(),
                    guest.participant_id,
                    roomkit::TrackKind::Audio,
                );
                self.track_published.get().unwrap()(room.clone(), track).await?;
            }
            self.bots.lock().unwrap().push((bot.clone(), grants));
            Ok(bot)
        })
    }
    fn stop_playback<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        self.record(json!({"call":"stop_playback","session":bot.id}));
        Box::pin(async { Ok(()) })
    }
    fn publish_audio<'a>(
        &'a self,
        bot: &'a BotSession,
        chunk: roomkit::voice::AudioChunk,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"publish_audio","session":bot.id,"is_final":chunk.is_final}))
                .await?;
            let mut replies = self.utterances.lock().unwrap();
            if let Some((_, done)) = replies.iter_mut().find(|(id, done)| id == &bot.id && !done) {
                *done = chunk.is_final;
            } else {
                replies.push((bot.id.clone(), chunk.is_final));
            }
            Ok(())
        })
    }
    fn leave<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"leave","session":bot.id})).await?;
            self.bots.lock().unwrap().retain(|(b, _)| b.id != bot.id);
            Ok(())
        })
    }
    fn update_bot_grants<'a>(
        &'a self,
        bot: &'a BotSession,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"update_bot_grants","session":bot.id,"grants":grants}))
                .await?;
            self.bots
                .lock()
                .unwrap()
                .iter_mut()
                .find(|(b, _)| b.id == bot.id)
                .unwrap()
                .1 = grants;
            Ok(())
        })
    }
    fn subscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"subscribe_track","session":bot.id,"track_id":track_id}));
            Ok(())
        })
    }
    fn unsubscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(json!({"call":"unsubscribe_track","session":bot.id,"track_id":track_id}))
                .await?;
            Ok(())
        })
    }
    fn on_participant_joined(&self, callback: ParticipantCallback) {
        assert!(self.join.set(callback).is_ok());
    }
    fn on_participant_left(&self, callback: ParticipantCallback) {
        assert!(self.leave.set(callback).is_ok());
    }
    fn close(&self) -> BoxFuture<'_, Result<(), ChannelError>> {
        Box::pin(async move {
            let _exclusive = self.retained.write().await;
            self.enter(json!({"call":"close"})).await?;
            if let Some(stop) = &self.stop {
                stop.notify_one();
                self.resume.notified().await;
            }
            if self.fail_close {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "private-token",
                )
                .into());
            }
            Ok(())
        })
    }
}
