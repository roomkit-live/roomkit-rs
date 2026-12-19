use super::{
    ActiveSpeakerCallback, AudioFrame, BotSession, BotSessionEndedCallback, ChannelError,
    ConferenceParticipant, ConferenceTrack, ConnectionQualityCallback, Metadata,
    MockConferenceBackend, MockDelivery, MockTrackFormat, Mutex, ParticipantCallback,
    ParticipantId, RoomId, TrackAudioCallback, TrackCallback, TrackVideoCallback, VideoFrame, lock,
};
use crate::conference::TrackKind;
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Callbacks {
    pub joined: Mutex<Vec<ParticipantCallback>>,
    pub left: Mutex<Vec<ParticipantCallback>>,
    pub published: Mutex<Vec<TrackCallback>>,
    pub unpublished: Mutex<Vec<TrackCallback>>,
    pub muted: Mutex<Vec<TrackCallback>>,
    pub unmuted: Mutex<Vec<TrackCallback>>,
    pub audio: Mutex<Vec<TrackAudioCallback>>,
    pub video: Mutex<Vec<TrackVideoCallback>>,
    pub speaker: Mutex<Vec<ActiveSpeakerCallback>>,
    pub quality: Mutex<Vec<ConnectionQualityCallback>>,
    pub ended: Mutex<Vec<BotSessionEndedCallback>>,
}

/// Attributes surfacing on an arrival, with their provenance.
#[derive(Debug, Clone)]
pub struct SimulateParticipantJoinedOptions {
    /// Optional display name.
    pub display_name: Option<String>,
    /// Attributes established by the service.
    pub metadata: Option<Metadata>,
    /// Attributes supplied by the participant.
    pub client_metadata: Option<Metadata>,
    /// Whether the service distinguishes trusted attributes.
    pub asserts_provenance: bool,
}
impl Default for SimulateParticipantJoinedOptions {
    fn default() -> Self {
        Self {
            display_name: None,
            metadata: None,
            client_metadata: None,
            asserts_provenance: true,
        }
    }
}
/// A simulated publication.
#[derive(Debug, Clone)]
pub struct SimulateTrackPublishedOptions {
    /// Audio unless specified.
    pub kind: TrackKind,
    /// Explicit track ID, or a generated ID.
    pub track_id: Option<String>,
    /// Reject frames in another format if supplied.
    pub audio_format: Option<MockTrackFormat>,
}
impl Default for SimulateTrackPublishedOptions {
    fn default() -> Self {
        Self {
            kind: TrackKind::Audio,
            track_id: None,
            audio_format: None,
        }
    }
}

// Copy subscribers before invoking application code. A callback may itself
// subscribe to the event or change the backend's state.
macro_rules! emit{
 ($self:ident,$event:expr,$field:ident,$($arg:expr),+)=>{
 {
 $self.faults.wait($event).await;
 let callbacks=lock(&$self.callbacks.$field).clone();
 for callback in callbacks{
 if let Err(error)=callback($($arg.clone()),+).await{tracing::warn!(%error,event=$event,"mock conference subscriber failed");}
 }
 }
 };
}
impl MockConferenceBackend {
    /// Surface a new arrival, including token attributes below client and service data.
    pub async fn simulate_participant_joined(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
        options: SimulateParticipantJoinedOptions,
    ) -> ConferenceParticipant {
        let mut p = ConferenceParticipant::new(participant_id.clone());
        p.display_name = options.display_name;
        let asserted = options.metadata.unwrap_or_default();
        {
            let mut state = lock(&self.state);
            if let Some(attrs) = state
                .minted_attributes
                .get(room_id)
                .and_then(|m| m.get(participant_id))
            {
                p.metadata
                    .extend(attrs.iter().map(|(k, v)| (k.clone(), v.clone().into())));
            }
            p.metadata
                .extend(options.client_metadata.unwrap_or_default());
            p.metadata.extend(asserted.clone());
            p.asserted_metadata = options.asserts_provenance.then_some(asserted);
            let roster = state.participants.entry(room_id.clone()).or_default();
            if let Some(prev) = roster
                .iter_mut()
                .find(|old| &old.participant_id == participant_id)
            {
                prev.clone_from(&p);
            } else {
                roster.push(p.clone());
            }
        }
        emit!(self, "participant_joined", joined, room_id, p);
        p
    }
    /// Announce a departure once.
    pub async fn simulate_participant_left(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
    ) -> Option<ConferenceParticipant> {
        let p = {
            let mut state = lock(&self.state);
            let roster = state.participants.get_mut(room_id)?;
            let i = roster
                .iter()
                .position(|p| &p.participant_id == participant_id)?;
            roster.remove(i)
        };
        emit!(self, "participant_left", left, room_id, p);
        Some(p)
    }
    /// Signal unexpected loss of a bot session.
    pub async fn simulate_bot_disconnected(
        &self,
        bot: &BotSession,
        options: SimulateBotDisconnectedOptions,
    ) {
        lock(&self.state).remove_bot(bot);
        let reason = options.reason;
        emit!(self, "bot_session_ended", ended, bot, reason);
    }
    /// Publish a track and notify subscribers.
    ///
    /// # Errors
    /// The supplied PCM format is invalid.
    pub async fn simulate_track_published(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
        options: SimulateTrackPublishedOptions,
    ) -> Result<ConferenceTrack, ChannelError> {
        if let Some(format) = options.audio_format {
            format.validate()?;
        }
        let id = options
            .track_id
            .unwrap_or_else(|| format!("tr-{:08x}", uuid::Uuid::new_v4().as_fields().0));
        let track = ConferenceTrack::new(
            id.clone(),
            room_id.clone(),
            participant_id.clone(),
            options.kind,
        );
        {
            let mut state = lock(&self.state);
            state.tracks.insert(id.clone(), track.clone());
            if let Some(format) = options.audio_format {
                state.track_formats.insert(id, format);
            }
            if let Some(p) = state
                .participants
                .get_mut(room_id)
                .and_then(|v| v.iter_mut().find(|p| &p.participant_id == participant_id))
            {
                p.tracks.push(track.clone());
            }
        }
        emit!(self, "track_published", published, room_id, track);
        Ok(track)
    }
    /// Remove the publication and any subscription.
    pub async fn simulate_track_unpublished(&self, track_id: &str) -> Option<ConferenceTrack> {
        let track = {
            let mut state = lock(&self.state);
            let track = state.tracks.remove(track_id)?;
            state.subscriptions.remove(track_id);
            state.track_formats.remove(track_id);
            if let Some(owner) = state.participants.get_mut(&track.room_id).and_then(|r| {
                r.iter_mut()
                    .find(|p| p.participant_id == track.participant_id)
            }) {
                owner.tracks.retain(|t| t.id != track_id);
            }
            track
        };
        emit!(self, "track_unpublished", unpublished, track.room_id, track);
        Some(track)
    }
    pub(super) async fn set_mute(
        &self,
        room: Option<&RoomId>,
        track_id: &str,
        muted: bool,
    ) -> Result<(), ChannelError> {
        let track = {
            let mut state = lock(&self.state);
            let Some(t) = state.tracks.get_mut(track_id) else {
                return if room.is_some() {
                    Ok(())
                } else {
                    Err("unknown conference track".into())
                };
            };
            t.muted = muted;
            let track = t.clone();
            if let Some(p) = state
                .participants
                .get_mut(&track.room_id)
                .and_then(|r| {
                    r.iter_mut()
                        .find(|p| p.participant_id == track.participant_id)
                })
                .and_then(|p| p.tracks.iter_mut().find(|t| t.id == track_id))
            {
                p.muted = muted;
            }
            track
        };
        let room_id = room.unwrap_or(&track.room_id);
        if muted {
            emit!(self, "track_muted", muted, room_id, track);
        } else {
            emit!(self, "track_unmuted", unmuted, room_id, track);
        }
        Ok(())
    }
    /// Simulate a publisher muting a track.
    ///
    /// # Errors
    /// No such publication exists.
    pub async fn simulate_track_muted(&self, track_id: &str) -> Result<(), ChannelError> {
        self.set_mute(None, track_id, true).await
    }
    /// Simulate a publisher resuming the track.
    ///
    /// # Errors
    /// No such publication exists.
    pub async fn simulate_track_unmuted(&self, track_id: &str) -> Result<(), ChannelError> {
        self.set_mute(None, track_id, false).await
    }
    /// Report a change of dominant speaker.
    pub async fn simulate_active_speaker(&self, room_id: &RoomId, participant_id: &ParticipantId) {
        emit!(
            self,
            "active_speaker_changed",
            speaker,
            room_id,
            participant_id
        );
    }
    /// Report observed quality.
    pub async fn simulate_connection_quality(
        &self,
        room_id: &RoomId,
        participant_id: &ParticipantId,
        quality: &str,
    ) {
        let quality = quality.to_owned();
        emit!(
            self,
            "connection_quality",
            quality,
            room_id,
            participant_id,
            quality
        );
    }
    /// Echo the bot's own arrival and microphone track.
    ///
    /// # Errors
    /// Invalid bot identity.
    pub async fn simulate_bot_echo(
        &self,
        bot: &BotSession,
    ) -> Result<ConferenceTrack, ChannelError> {
        let id = ParticipantId::new(bot.identity.clone())?;
        self.simulate_participant_joined(
            &bot.room_id,
            &id,
            SimulateParticipantJoinedOptions::default(),
        )
        .await;
        self.simulate_track_published(&bot.room_id, &id, SimulateTrackPublishedOptions::default())
            .await
    }
    fn subscribed(&self, track: &ConferenceTrack) -> bool {
        let mut state = lock(&self.state);
        if state.subscriptions.contains(&track.id) {
            return true;
        }
        state.dropped_frames.push(track.id.clone());
        false
    }
    fn delivered(&self, track: &ConferenceTrack, started_at: Instant) {
        lock(&self.state).deliveries.push(MockDelivery {
            track_id: track.id.clone(),
            kind: track.kind,
            started_at,
            elapsed: started_at.elapsed(),
        });
    }
    /// Deliver a subscribed audio frame, recording how long callbacks take.
    ///
    /// # Errors
    /// A frame does not match the published format.
    pub async fn simulate_audio(
        &self,
        track: &ConferenceTrack,
        frame: &AudioFrame,
    ) -> Result<bool, ChannelError> {
        if let Some(format) = lock(&self.state).track_formats.get(&track.id)
            && !format.matches(frame)
        {
            return Err(format!("track {} expects {}", track.id, format.describe()).into());
        }
        if !self.subscribed(track) {
            return Ok(false);
        }
        let start = Instant::now();
        emit!(self, "track_audio", audio, track, frame);
        self.delivered(track, start);
        Ok(true)
    }
    /// Deliver one subscribed video frame.
    pub async fn simulate_video(&self, track: &ConferenceTrack, frame: &VideoFrame) -> bool {
        if !self.subscribed(track) {
            return false;
        }
        let start = Instant::now();
        emit!(self, "track_video", video, track, frame);
        self.delivered(track, start);
        true
    }
}

/// Information passed to the disconnect callback.
#[derive(Debug, Clone)]
pub struct SimulateBotDisconnectedOptions {
    /// Why the connection ended.
    pub reason: String,
}
impl Default for SimulateBotDisconnectedOptions {
    fn default() -> Self {
        Self {
            reason: "connection lost".into(),
        }
    }
}
