//! Video emitted by a speech-to-speech model shares the lifetime of its call.
use crate::{
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions, RealtimeVoiceProvider, channel::Inner,
};
use roomkit::{
    Channel, ChannelError, RealtimeModelHost,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelOutput, ChannelType, InboundMessage,
        Metadata, RoomContext, RoomEvent, RoomId,
    },
    turns::TurnWiring,
    video::{
        CallVideoBackend, VideoChannel, VideoChannelOptions, VideoFrame, VideoPipelineConfig,
        VideoReceivedCallback, VideoSession, VideoSessionOptions, VideoSessionState,
        VisionProvider, VisionResult,
    },
    voice::{VoiceBackend, VoiceSession},
};
use std::{fmt, ops::Deref, sync::Arc};

/// A provider frame and the original voice session that produced it.
pub type RealtimeVideoCallback = Arc<dyn Fn(Arc<VoiceSession>, VideoFrame) + Send + Sync>;

/// A speech-to-speech provider with optional video output (§12.8.1).
pub trait RealtimeAudioVideoProvider: RealtimeVoiceProvider {
    /// Register delivery of video alongside the voice callbacks.
    fn on_video(&self, _callback: RealtimeVideoCallback) {}
}

/// The video stages and inherited voice parameters of a realtime call.
#[derive(Clone)]
pub struct RealtimeAudioVideoChannelOptions {
    /// Inbound video stages.
    pub video_pipeline: Option<VideoPipelineConfig>,
    /// Direct analyzer when the pipeline does not supply one.
    pub vision: Option<Arc<dyn VisionProvider>>,
    /// Minimum time between analyses of a session.
    pub vision_interval_ms: u32,
    /// Voice channel settings, including instructions, tools and recording.
    pub kwargs: RealtimeVoiceChannelOptions,
}
impl Default for RealtimeAudioVideoChannelOptions {
    fn default() -> Self {
        Self {
            video_pipeline: None,
            vision: None,
            vision_interval_ms: 2000,
            kwargs: RealtimeVoiceChannelOptions::default(),
        }
    }
}
impl fmt::Debug for RealtimeAudioVideoChannelOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeAudioVideoChannelOptions")
            .field("vision_interval_ms", &self.vision_interval_ms)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Video {
    pub(crate) channel: VideoChannel,
    tracks: Arc<CallVideoBackend>,
}

impl Video {
    pub(crate) fn bind(&self, entry: &crate::lifecycle::Entry) -> Result<(), ChannelError> {
        let call = &entry.session;
        let video = Arc::new(VideoSession::new(
            call.id.clone(),
            call.room_id.clone(),
            call.participant_id.clone(),
            call.channel_id.clone(),
            VideoSessionOptions {
                state: VideoSessionState::Active,
                ..Default::default()
            },
        ));
        let binding = ChannelBinding::new(
            call.channel_id.clone(),
            call.room_id.clone(),
            ChannelType::REALTIME_AUDIO_VIDEO,
        );
        self.tracks.add(call, Arc::clone(&video))?;
        if let Err(error) = self.channel.bind_session(&video, &call.room_id, binding) {
            self.tracks.ended(&video);
            return Err(error);
        }
        drop(entry.video.set(video));
        Ok(())
    }
    pub(crate) fn ready(&self, track: &Arc<VideoSession>) {
        self.tracks.ready(track);
    }
    pub(crate) fn end(&self, track: &Arc<VideoSession>) {
        self.tracks.ended(track);
    }
}

impl Inner {
    pub(crate) fn channel_type(&self) -> ChannelType {
        if self.conference.is_some() {
            ChannelType::CONFERENCE
        } else if self.video.is_some() {
            ChannelType::REALTIME_AUDIO_VIDEO
        } else {
            ChannelType::REALTIME_VOICE
        }
    }
}

/// A realtime voice channel whose provider can also supply video.
#[derive(Debug, Clone)]
pub struct RealtimeAudioVideoChannel(RealtimeVoiceChannel, VideoChannel);

impl Deref for RealtimeAudioVideoChannel {
    type Target = RealtimeVoiceChannel;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl RealtimeAudioVideoChannel {
    /// Register the video callback and configure the underlying voice path.
    ///
    /// # Errors
    /// Returns a configuration error for invalid voice settings.
    pub fn new(
        channel_id: ChannelId,
        provider: Arc<dyn RealtimeAudioVideoProvider>,
        transport: Arc<dyn VoiceBackend>,
        options: RealtimeAudioVideoChannelOptions,
    ) -> Result<Self, ChannelError> {
        // The voice-only extension drops the callback immediately. In that
        // case there is no video source for a recorder to subscribe to.
        let target = Arc::new(std::sync::OnceLock::<std::sync::Weak<Inner>>::new());
        let sink = Arc::clone(&target);
        let callback: RealtimeVideoCallback = Arc::new(move |call, frame| {
            if let Some(inner) = sink.get().and_then(std::sync::Weak::upgrade)
                && let Some(video) = &inner.video
                && let Some(entry) = inner.entry(&call)
                && entry.live()
                && let Some(track) = entry.video.get()
            {
                video.tracks.deliver(track, &frame);
            }
        });
        let subscription = Arc::downgrade(&callback);
        provider.on_video(callback);
        let mut pipeline = options.video_pipeline;
        if subscription.upgrade().is_none()
            && let Some(config) = &mut pipeline
        {
            config.recording_config = None;
        }
        let tracks = Arc::new(CallVideoBackend::new(Arc::downgrade(&transport)));
        let channel = VideoChannel::new(
            channel_id.clone(),
            Arc::<CallVideoBackend>::clone(&tracks),
            VideoChannelOptions {
                pipeline,
                vision: options.vision,
                vision_interval_ms: options.vision_interval_ms,
                ..Default::default()
            },
        );
        let video = Video {
            channel: channel.clone(),
            tracks,
        };
        let voice = RealtimeVoiceChannel::build(
            channel_id,
            provider,
            transport,
            options.kwargs,
            None,
            Some(video),
        )?;
        drop(target.set(Arc::downgrade(&voice.0)));
        Ok(Self(voice, channel))
    }

    /// Observe frames that passed the video pipeline.
    pub fn add_video_media_tap(&self, callback: VideoReceivedCallback) {
        self.1.add_media_tap(callback);
    }
    /// The configured direct analyzer.
    pub fn vision(&self) -> Option<&Arc<dyn VisionProvider>> {
        self.1.vision()
    }
    /// The last analysis of a live call.
    pub fn get_last_vision_result(&self, session_id: &str) -> Option<VisionResult> {
        self.1.get_last_vision_result(session_id)
    }
}

impl Channel for RealtimeAudioVideoChannel {
    async fn connect_session(
        &self,
        session: roomkit::model::InboundSession,
        room_id: RoomId,
        binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        Channel::connect_session(&self.0, session, room_id, binding).await
    }

    async fn disconnect_session(
        &self,
        session: roomkit::model::InboundSession,
        room_id: RoomId,
    ) -> Result<(), ChannelError> {
        Channel::disconnect_session(&self.0, session, room_id).await
    }
    fn channel_traces(&self) -> Option<&roomkit::ChannelTraces> {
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
        self.0.channel_type()
    }
    fn capabilities(&self) -> ChannelCapabilities {
        self.0.capabilities()
    }
    fn info(&self) -> Metadata {
        self.0.info()
    }
    fn realtime_model_host(&self) -> Option<&dyn RealtimeModelHost> {
        Some(&self.0)
    }
    fn provider_name(&self) -> Option<String> {
        self.0.provider_name()
    }
    fn human_input_handler(&self) -> Option<roomkit::human_input::HumanInputHandler> {
        self.0.human_input_handler()
    }
    fn human_input_registered(&self, registration: u64) {
        self.0.human_input_registered(registration);
    }
    fn set_turn_wiring(&self, wiring: TurnWiring) {
        self.0.set_turn_wiring(wiring);
    }
    fn turn_wiring(&self) -> Option<TurnWiring> {
        self.0.turn_wiring()
    }
    fn update_binding(
        &self,
        room_id: &RoomId,
        binding: &ChannelBinding,
    ) -> Result<(), ChannelError> {
        self.0.update_binding(room_id, binding)
    }
    async fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> Result<RoomEvent, ChannelError> {
        self.0.handle_inbound(message, context).await
    }
    async fn on_event(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        self.0.on_event(event, binding, context).await
    }
    async fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        self.0.deliver(event, binding, context).await
    }
    async fn close(&self) {
        self.0.close().await;
    }
}
