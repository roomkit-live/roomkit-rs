//! The external conference service controls admission and reports presence.
use super::{
    BotSession, ConferenceAccess, ConferenceCapability, ConferenceGrants, ConferenceParticipant,
    ConferenceTrack,
};
use crate::voice::{AudioChunk, AudioFrame};
use crate::{
    ChannelError,
    model::{Metadata, ParticipantId, RoomId},
};
use futures_util::future::BoxFuture;
use std::{collections::BTreeMap, sync::Arc};

/// One arrival or departure. The first argument identifies the conference room.
pub type ParticipantCallback = Arc<
    dyn Fn(RoomId, ConferenceParticipant) -> BoxFuture<'static, Result<(), ChannelError>>
        + Send
        + Sync,
>;

/// A track was published, removed, muted or unmuted.
pub type TrackCallback = Arc<
    dyn Fn(RoomId, ConferenceTrack) -> BoxFuture<'static, Result<(), ChannelError>> + Send + Sync,
>;
/// Input audio from a subscribed track.
pub type TrackAudioCallback = Arc<
    dyn Fn(ConferenceTrack, AudioFrame) -> BoxFuture<'static, Result<(), ChannelError>>
        + Send
        + Sync,
>;
/// Video from a subscribed track.
pub type TrackVideoCallback = Arc<
    dyn Fn(
            ConferenceTrack,
            crate::video::VideoFrame,
        ) -> BoxFuture<'static, Result<(), ChannelError>>
        + Send
        + Sync,
>;
/// A new dominant speaker.
pub type ActiveSpeakerCallback = Arc<
    dyn Fn(RoomId, ParticipantId) -> BoxFuture<'static, Result<(), ChannelError>> + Send + Sync,
>;
/// A connection quality report.
pub type ConnectionQualityCallback = Arc<
    dyn Fn(RoomId, ParticipantId, String) -> BoxFuture<'static, Result<(), ChannelError>>
        + Send
        + Sync,
>;
/// Unexpected loss of the bot and the reported reason.
pub type BotSessionEndedCallback =
    Arc<dyn Fn(BotSession, String) -> BoxFuture<'static, Result<(), ChannelError>> + Send + Sync>;

fn unsupported<'a, T: 'a>(name: &'static str) -> BoxFuture<'a, Result<T, ChannelError>> {
    Box::pin(async move {
        Err(crate::RoomKitError::ConferenceCapability(format!(
            "conference backend does not support {name}"
        ))
        .into())
    })
}

/// Settings for provisioning a conference (RFC §12.10.3).
#[derive(Clone, Debug, Default)]
pub struct EnsureRoomOptions {
    /// Optional metadata for the service.
    pub metadata: Option<Metadata>,
    /// Require end-to-end encryption.
    pub e2ee: bool,
}

/// Information the service may include in one credential (RFC §12.10.3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BackendMintAccessOptions {
    /// Display name on the room's roster.
    pub display_name: Option<String>,
    /// Only the attributes the integrator supplied for this call.
    pub attributes: Option<BTreeMap<String, String>>,
}

/// Control plane of an external conference service (RFC §12.10.3).
///
/// Clients connect directly to the service. Implementations notify the registered
/// callbacks for each observed arrival and departure, including on other devices.
pub trait ConferenceBackend: Send + Sync + 'static {
    /// Identifier used in conference information and event sources.
    fn name(&self) -> &str;
    /// Features supported by this deployment.
    fn capabilities(&self) -> ConferenceCapability;
    /// Vendor-specific caller address keys, most specific first.
    fn address_keys(&self) -> &[String] {
        &[]
    }
    /// Ensure that a room exists with the requested security settings.
    fn ensure_room<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>>;
    /// Close the remote room when the integrator requested it.
    fn close_room<'a>(&'a self, room_id: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>>;
    /// Issue a credential for an admitted participant.
    fn mint_access<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
        grants: ConferenceGrants,
        options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>>;
    /// List the people currently connected to the remote room.
    fn list_participants<'a>(
        &'a self,
        room_id: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>>;
    /// Join as a bot with the requested rights.
    fn join_as_bot<'a>(
        &'a self,
        room_id: &'a RoomId,
        identity: &'a str,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<BotSession, ChannelError>> {
        let _ = (room_id, identity, grants);
        unsupported("join_as_bot")
    }
    /// Disconnect the bot session.
    fn leave<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (bot,);
        unsupported("leave")
    }
    /// Replace the bot rights on a live session.
    fn update_bot_grants<'a>(
        &'a self,
        bot: &'a BotSession,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (bot, grants);
        unsupported("update_bot_grants")
    }
    /// Begin receiving a published track.
    fn subscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (bot, track_id);
        unsupported("subscribe_track")
    }
    /// Stop receiving the track.
    fn unsubscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (bot, track_id);
        unsupported("unsubscribe_track")
    }
    /// Disconnect a participant from the service.
    fn remove_participant<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (room_id, participant_id);
        unsupported("remove_participant")
    }
    /// Mute a track at the service.
    fn mute_track<'a>(
        &'a self,
        room_id: &'a RoomId,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (room_id, track_id);
        unsupported("mute_track")
    }
    /// Unmute a track with remote consent.
    fn unmute_track<'a>(
        &'a self,
        room_id: &'a RoomId,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (room_id, track_id);
        unsupported("unmute_track")
    }
    /// Publish one piece of the bot utterance.
    fn publish_audio<'a>(
        &'a self,
        bot: &'a BotSession,
        chunk: AudioChunk,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        drop(chunk);
        let _ = bot;
        unsupported("publish_audio")
    }
    /// Publish video when the service supports video output.
    fn publish_video<'a>(
        &'a self,
        bot: &'a BotSession,
        frame: crate::video::VideoFrame,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        drop((bot, frame));
        unsupported("publish_video")
    }
    /// Register a listener for incoming video.
    fn on_track_video(&self, callback: TrackVideoCallback) {
        drop(callback);
    }
    /// Clear queued bot audio.
    fn stop_playback<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        let _ = (bot,);
        unsupported("stop_playback")
    }
    /// Register a listener for `track_published` reports.
    fn on_track_published(&self, callback: TrackCallback) {
        drop(callback);
    }
    /// Register a listener for `track_unpublished` reports.
    fn on_track_unpublished(&self, callback: TrackCallback) {
        drop(callback);
    }
    /// Register a listener for `track_muted` reports.
    fn on_track_muted(&self, callback: TrackCallback) {
        drop(callback);
    }
    /// Register a listener for `track_unmuted` reports.
    fn on_track_unmuted(&self, callback: TrackCallback) {
        drop(callback);
    }
    /// Register a listener for `track_audio` reports.
    fn on_track_audio(&self, callback: TrackAudioCallback) {
        drop(callback);
    }
    /// Register a listener for `active_speaker_changed` reports.
    fn on_active_speaker_changed(&self, callback: ActiveSpeakerCallback) {
        drop(callback);
    }
    /// Register a listener for `connection_quality` reports.
    fn on_connection_quality(&self, callback: ConnectionQualityCallback) {
        drop(callback);
    }
    /// Register a listener for `bot_session_ended` reports.
    fn on_bot_session_ended(&self, callback: BotSessionEndedCallback) {
        drop(callback);
    }
    /// Register a listener for arrivals.
    fn on_participant_joined(&self, callback: ParticipantCallback);
    /// Register a listener for departures.
    fn on_participant_left(&self, callback: ParticipantCallback);
    /// Release any resources owned by this service.
    fn close(&self) -> BoxFuture<'_, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
}
