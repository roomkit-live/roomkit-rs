//! Voice owns a combined call. Its video is reserved before audio admission
//! and becomes visible only after both paths have been admitted.
use super::{VoiceChannel, VoiceChannelOptions, VoiceSession, avatar};
use crate::{
    Channel, ChannelError, ConversationStore, DeliveryStream, FrameworkAwareChannel, InMemoryStore,
    RoomKitError, WeakRoomKit,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelOutput, ChannelType, InboundMessage,
        Metadata, RoomContext, RoomEvent, RoomId,
    },
    video::{
        AudioVideoBackend, VideoBridgeConfig, VideoChannel, VideoChannelOptions,
        VideoPipelineConfig, VideoReceivedCallback, VideoSession, VisionProvider, VisionResult,
    },
};
use std::{
    fmt,
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

/// Options of a call with an optional video path (RFC §12.8.3).
#[derive(Clone)]
pub struct AudioVideoChannelOptions {
    /// Voice settings including STT, TTS, the audio pipeline and room recording.
    pub voice_kwargs: VoiceChannelOptions,
    /// Processing of inbound video.
    pub video_pipeline: Option<VideoPipelineConfig>,
    /// Direct vision provider when the pipeline does not supply one.
    pub vision: Option<Arc<dyn VisionProvider>>,
    /// Minimum time between analyses of a participant's frames.
    pub vision_interval_ms: u32,
    /// Generate speech-synchronized video. An asynchronous instance serves one call only.
    pub avatar: Option<Arc<dyn crate::video::AvatarProvider>>,
    /// Encode generated frames for the negotiated video track.
    pub avatar_encoder: Option<Arc<dyn crate::video::VideoEncoderProvider>>,
    /// Optional relay among video participants of the room.
    pub video_bridge: Option<VideoBridgeConfig>,
}
impl Default for AudioVideoChannelOptions {
    fn default() -> Self {
        Self {
            voice_kwargs: VoiceChannelOptions::default(),
            video_pipeline: None,
            vision: None,
            vision_interval_ms: 2000,
            avatar: None,
            avatar_encoder: None,
            video_bridge: None,
        }
    }
}
impl fmt::Debug for AudioVideoChannelOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AudioVideoChannelOptions")
            .field("voice_kwargs", &self.voice_kwargs)
            .field("vision_interval_ms", &self.vision_interval_ms)
            .finish_non_exhaustive()
    }
}

/// A single voice call with negotiated video. Register with [`crate::framework_aware`]
/// and join with [`crate::voice::JoinOptions`], including for audio-only calls.
pub struct AudioVideoChannel<S: ConversationStore = InMemoryStore>(VoiceChannel<S>, VideoChannel);
impl<S: ConversationStore> Clone for AudioVideoChannel<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone(), self.1.clone())
    }
}
impl<S: ConversationStore> fmt::Debug for AudioVideoChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AudioVideoChannel")
            .field(&self.0)
            .field(&self.1)
            .finish()
    }
}
impl<S: ConversationStore> Deref for AudioVideoChannel<S> {
    type Target = VoiceChannel<S>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl<S: ConversationStore> AudioVideoChannel<S> {
    /// Use one transport for the call and its negotiated video.
    ///
    /// # Errors
    /// Invalid voice settings, or a second backend in the voice options.
    pub fn new(
        channel_id: ChannelId,
        backend: Arc<dyn AudioVideoBackend>,
        options: AudioVideoChannelOptions,
    ) -> Result<Self, ChannelError> {
        let mut voice = options.voice_kwargs;
        if voice.backend.is_some() {
            return Err("set the combined backend only once".into());
        }
        let video_options = VideoChannelOptions {
            vision: options.vision,
            vision_interval_ms: options.vision_interval_ms,
            pipeline: options.video_pipeline,
            recording: voice.recording.clone(),
            bridge: options.video_bridge,
        };
        let facet = backend.video();
        voice.backend = Some(backend);
        let channel = VoiceChannel::new(channel_id.clone(), voice)?;
        if let Some(provider) = options.avatar {
            drop(
                channel
                    .0
                    .avatar
                    .set(avatar::Avatar::new(provider, options.avatar_encoder)),
            );
        }
        let weak = Arc::downgrade(&channel.0);
        facet.on_call_hangup(Arc::new(move |session| {
            if let Some(inner) = weak.upgrade() {
                VoiceChannel(inner).unbind_session(session);
            }
        }));
        let video = VideoChannel::build(channel_id, facet, video_options, true);
        channel
            .0
            .video
            .set(video.clone())
            .map_err(|_| "video already attached")?;
        Ok(Self(channel, video))
    }
    pub(crate) fn video_channel(&self) -> &VideoChannel {
        &self.1
    }

    /// Observe processed video alongside the voice channel's audio taps.
    pub fn add_video_media_tap(&self, callback: VideoReceivedCallback) {
        self.1.add_media_tap(callback);
    }
    /// Direct vision provider.
    pub fn vision(&self) -> Option<&Arc<dyn VisionProvider>> {
        self.1.vision()
    }
    /// Last analysis for this call, until its video ends.
    pub fn get_last_vision_result(&self, session_id: &str) -> Option<VisionResult> {
        self.1.get_last_vision_result(session_id)
    }
}
impl<S: ConversationStore> FrameworkAwareChannel<S> for AudioVideoChannel<S> {
    fn set_framework(&self, framework: WeakRoomKit<S>) -> Result<(), RoomKitError> {
        self.1.set_framework(framework.clone())?;
        self.0.set_framework(framework)
    }
}
impl<S: ConversationStore> Channel for AudioVideoChannel<S> {
    async fn connect_session(
        &self,
        session: crate::model::InboundSession,
        room_id: RoomId,
        binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        self.0.connect_session(session, room_id, binding).await
    }
    async fn disconnect_session(
        &self,
        session: crate::model::InboundSession,
        room_id: RoomId,
    ) -> Result<(), ChannelError> {
        self.0.disconnect_session(session, room_id).await
    }
    fn channel_traces(&self) -> Option<&crate::ChannelTraces> {
        self.0.channel_traces()
    }
    fn sync_trace_emitter(&self) {
        self.0.sync_trace_emitter();
    }
    fn resolve_trace_room(&self, session_id: Option<&str>) -> Option<RoomId> {
        self.0
            .resolve_trace_room(session_id)
            .or_else(|| self.1.resolve_trace_room(session_id))
    }
    fn channel_id(&self) -> ChannelId {
        self.0.channel_id()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::AUDIO_VIDEO
    }
    fn capabilities(&self) -> ChannelCapabilities {
        self.0.capabilities()
    }
    fn info(&self) -> Metadata {
        use serde_json::json;
        let voice = &self.0.0.options;
        let mut info = self.1.info();
        info.extend([
            (
                "backend".into(),
                json!(voice.backend.as_ref().map(|b| b.name())),
            ),
            ("stt".into(), json!(voice.stt.as_ref().map(|s| s.name()))),
            ("tts".into(), json!(voice.tts.as_ref().map(|t| t.name()))),
            ("streaming".into(), json!(voice.streaming)),
            ("pipeline".into(), json!(voice.pipeline.is_some())),
            ("batch_mode".into(), json!(voice.batch_mode)),
            (
                "avatar".into(),
                json!(self.0.0.avatar.get().map(|a| a.name())),
            ),
        ]);
        info
    }
    fn classic_greeting<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> Option<crate::voice::VoiceFuture<'a>> {
        self.0.classic_greeting(session, text, voice)
    }
    fn classic_voices(&self, entries: std::collections::HashMap<String, String>) {
        self.0.classic_voices(entries);
    }
    fn classic_playback_wait<'a>(
        &'a self,
        room_id: &'a RoomId,
        timeout: std::time::Duration,
    ) -> Option<crate::channel::BoxFuture<'a, ()>> {
        self.0.classic_playback_wait(room_id, timeout)
    }
    fn supports_streaming_delivery(&self) -> bool {
        self.0.supports_streaming_delivery()
    }
    fn update_binding(&self, room: &RoomId, binding: &ChannelBinding) -> Result<(), ChannelError> {
        self.0.update_binding(room, binding)?;
        self.1.update_binding(room, binding)
    }
    async fn on_room_detached(&self, room: RoomId) -> Result<(), ChannelError> {
        self.0.on_room_detached(room).await
    }
    async fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> Result<RoomEvent, ChannelError> {
        self.0.handle_inbound(message, context).await
    }
    async fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        self.0.deliver(event, binding, context).await
    }
    async fn deliver_stream(
        &self,
        stream: DeliveryStream,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        self.0.deliver_stream(stream, event, binding, context).await
    }
    async fn close(&self) {
        self.0.close().await;
    }
    async fn close_for_kit(&self) -> Result<(), ChannelError> {
        self.0.shutdown().await
    }
}

pub(super) struct Track {
    channel: VideoChannel,
    session: Arc<VideoSession>,
    stopped: AtomicBool,
    tap: std::sync::OnceLock<Arc<avatar::Tap>>,
    moved: bool,
}
impl Track {
    pub(super) fn reserve(
        video: Option<&VideoChannel>,
        call: &VoiceSession,
        binding: &ChannelBinding,
        previous: Option<&Self>,
        pending: Option<&mut crate::video::PendingVideo>,
    ) -> Result<Option<Self>, ChannelError> {
        let Some(channel) = video else {
            return Ok(None);
        };
        let Some(session) = channel.backend().for_call(call)? else {
            return Ok(None);
        };
        if session.id != call.id || session.participant_id != call.participant_id {
            return Err("video session does not match the voice call".into());
        }
        // A camera lookup by id alone cannot authorize a different channel.
        if call.routing_channel() != &binding.channel_id
            && !channel
                .backend()
                .call_for_video(&session)
                .is_some_and(|owner| std::ptr::eq(owner.as_ref(), call))
        {
            return Err("video transport cannot verify the incoming call".into());
        }
        let previous = previous.filter(|p| Arc::ptr_eq(&p.session, &session));
        let moved = pending.as_ref().is_some_and(|p| p.announced);
        channel.bind_call(&session, &binding.room_id, binding.clone(), pending)?;
        Ok(Some(Self {
            channel: channel.clone(),
            stopped: AtomicBool::new(false),
            tap: previous.map(|p| p.tap.clone()).unwrap_or_default(),
            moved,
            session,
        }))
    }
    pub(super) fn feed(&self, chunk: &crate::voice::AudioChunk) {
        if let Some(tap) = self.tap.get() {
            tap.feed(chunk);
        }
    }
    pub(super) fn activate(&self, avatar: Option<&Arc<avatar::Avatar>>) {
        if self.tap.get().is_none()
            && let Some(avatar) = avatar
            && let Some(tap) = avatar.bind(self.channel.backend(), &self.session)
        {
            drop(self.tap.set(Arc::new(tap)));
            if self.stopped.load(Ordering::Acquire) {
                self.stop_tap();
            }
        }
        self.channel.activate_call(&self.session, self.moved);
    }
    fn stop_tap(&self) {
        if let Some(tap) = self.tap.get() {
            tap.stop();
        }
    }
    pub(super) fn prepare_move(
        &self,
        seat: &Arc<crate::voice::seats::Seat>,
    ) -> Result<crate::video::PendingVideo, ChannelError> {
        self.channel.prepare_move(&self.session, seat)
    }
    pub(super) fn release(&self, moving: bool) {
        // A delayed voice worker may drop its handle after an explicit unbind.
        if !self.stopped.swap(true, Ordering::AcqRel) {
            if !moving {
                self.stop_tap();
            }
            self.channel.release_call(&self.session, moving);
        }
    }
    pub(super) async fn prepare_feed<S: ConversationStore>(
        &self,
        kit: &crate::RoomKit<S>,
        admitted: &crate::recorder::RoomKey,
    ) -> Result<Option<crate::recorder::RoomRecordingFeed>, ChannelError> {
        self.channel
            .prepare_feed(kit, &self.session, admitted, None)
            .await
    }
    pub(super) fn install_feed(
        &self,
        feed: Option<crate::recorder::RoomRecordingFeed>,
    ) -> Result<(), ChannelError> {
        self.channel.set_feed(&self.session, feed)
    }
}
impl Drop for Track {
    fn drop(&mut self) {
        self.release(false);
    }
}
