//! An offline service that reports presence on command.
use futures_util::future::BoxFuture;
use roomkit::{
    BotSession, ChannelError, ConferenceAccess, ConferenceBackend, ConferenceCapability,
    ConferenceGrants, ConferenceParticipant, ConferenceTrack, TrackKind,
    conference::{BackendMintAccessOptions, EnsureRoomOptions, ParticipantCallback},
    conference::{TrackAudioCallback, TrackCallback},
    model::{ParticipantId, RoomId},
    voice::{AudioChunk, AudioFrame, AudioFrameOptions},
};
use std::sync::OnceLock;

#[derive(Default)]
pub(super) struct Offline {
    published: OnceLock<TrackCallback>,
    audio: OnceLock<TrackAudioCallback>,
    pub(super) output: std::sync::atomic::AtomicUsize,
    joined: OnceLock<ParticipantCallback>,
    left: OnceLock<ParticipantCallback>,
}
impl Offline {
    // In a real service these callbacks originate on two remote microphones.
    pub(super) async fn microphone(
        &self,
        room: &RoomId,
        person: &ParticipantId,
    ) -> Result<(), ChannelError> {
        let track = ConferenceTrack::new(
            format!("{person}-mic"),
            room.clone(),
            person.clone(),
            TrackKind::Audio,
        );
        self.published.get().ok_or("missing publication callback")?(room.clone(), track.clone())
            .await?;
        let audio = AudioFrame::new(vec![1; 640].into(), AudioFrameOptions::default())?;
        self.audio.get().ok_or("missing microphone callback")?(track, audio).await
    }
    pub(super) async fn arrive(
        &self,
        room: &RoomId,
        id: &ParticipantId,
    ) -> Result<(), ChannelError> {
        self.joined.get().ok_or("missing arrival callback")?(
            room.clone(),
            ConferenceParticipant::new(id.clone()),
        )
        .await
        .or_else(ignore_shutdown)
    }
    pub(super) async fn depart(
        &self,
        room: &RoomId,
        id: &ParticipantId,
    ) -> Result<(), ChannelError> {
        self.left.get().ok_or("missing departure callback")?(
            room.clone(),
            ConferenceParticipant::new(id.clone()),
        )
        .await
        .or_else(ignore_shutdown)
    }
}
// A final service callback may arrive after RoomKit has closed.
fn ignore_shutdown(error: ChannelError) -> Result<(), ChannelError> {
    if matches!(error.downcast_ref(), Some(roomkit::RoomKitError::KitClosed)) {
        return Ok(());
    }
    Err(error)
}

impl ConferenceBackend for Offline {
    fn name(&self) -> &'static str {
        "offline"
    }
    fn capabilities(&self) -> ConferenceCapability {
        ConferenceCapability::NONE
    }
    fn ensure_room<'a>(
        &'a self,
        _room: &'a RoomId,
        _options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn close_room<'a>(&'a self, _room: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn mint_access<'a>(
        &'a self,
        _room: &'a RoomId,
        _id: &'a ParticipantId,
        _grants: ConferenceGrants,
        _options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>> {
        Box::pin(async {
            Ok(ConferenceAccess::new(
                "wss://example.invalid".into(),
                "offline".into(),
            ))
        })
    }
    fn list_participants<'a>(
        &'a self,
        _room: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn join_as_bot<'a>(
        &'a self,
        room: &'a RoomId,
        identity: &'a str,
        _: ConferenceGrants,
    ) -> BoxFuture<'a, Result<BotSession, ChannelError>> {
        Box::pin(async move {
            Ok(BotSession::new(
                "offline".into(),
                room.clone(),
                identity.into(),
            ))
        })
    }
    fn leave<'a>(&'a self, _: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn on_track_published(&self, callback: TrackCallback) {
        drop(self.published.set(callback));
    }
    fn on_track_audio(&self, callback: TrackAudioCallback) {
        drop(self.audio.set(callback));
    }
    fn subscribe_track<'a>(
        &'a self,
        _: &'a BotSession,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn unsubscribe_track<'a>(
        &'a self,
        _: &'a BotSession,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async { Ok(()) })
    }
    fn publish_audio<'a>(
        &'a self,
        _: &'a BotSession,
        chunk: AudioChunk,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.output
                .fetch_add(chunk.data.len(), std::sync::atomic::Ordering::Release);
            Ok(())
        })
    }
    fn on_participant_joined(&self, callback: ParticipantCallback) {
        self.joined.get_or_init(|| callback);
    }
    fn on_participant_left(&self, callback: ParticipantCallback) {
        self.left.get_or_init(|| callback);
    }
}
