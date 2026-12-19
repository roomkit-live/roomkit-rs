mod frames;
mod lifecycle;
mod realtime;
mod source;
mod view;
use super::{
    BridgeVideoFrameFilter, VideoBackend, VideoBridge, VideoBridgeConfig, VideoPipeline,
    VideoPipelineConfig, VideoReceivedCallback, VideoRecordingHandle, VideoSession, VisionProvider,
    VisionResult, lock,
};
use crate::{
    Channel, ChannelError, ConversationStore, FrameworkAwareChannel, RoomKitError, WeakRoomKit,
    default_inbound_event,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput,
        ChannelType, InboundMessage, Metadata, RoomContext, RoomEvent, RoomId,
    },
    recorder::{ChannelRecordingConfig, RoomRecordingFeed},
    turns::{ChannelTurnHooks, TurnWiring},
};
pub(crate) use frames::publish as publish_vision;
pub use realtime::{SetupRealtimeVisionOptions, setup_realtime_vision};
pub(crate) use source::PendingVideo;
use source::Source;
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, OnceLock, Weak},
};
use tokio::{sync::watch, time::Instant};
pub(crate) use view::{Cameras, View, ViewSource};

/// Video transport options. All frame processing is opt-in.
#[derive(Clone)]
pub struct VideoChannelOptions {
    /// Used when the pipeline does not supply vision.
    pub vision: Option<Arc<dyn VisionProvider>>,
    /// Minimum interval between analyses per session, in milliseconds.
    pub vision_interval_ms: u32,
    /// Ordered stages and session recorder.
    pub pipeline: Option<VideoPipelineConfig>,
    /// Room recording selection. Omission allows video recording.
    pub recording: Option<ChannelRecordingConfig>,
    /// None disables bridging. Use the default bridge config to enable it.
    pub bridge: Option<VideoBridgeConfig>,
}
impl Default for VideoChannelOptions {
    fn default() -> Self {
        Self {
            vision: None,
            vision_interval_ms: 2000,
            pipeline: None,
            recording: None,
            bridge: None,
        }
    }
}
impl fmt::Debug for VideoChannelOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VideoChannelOptions")
            .field("vision_interval_ms", &self.vision_interval_ms)
            .field("bridge", &self.bridge)
            .finish_non_exhaustive()
    }
}
struct Bound {
    session: Arc<VideoSession>,
    stream: super::pipeline::Stream,
    binding: ChannelBinding,
    ready: bool,
    attached: bool,
    prior: Option<tokio::sync::oneshot::Receiver<()>>,
    source: Arc<Source>,
    feed: Option<Arc<RoomRecordingFeed>>,
    last_ms: Option<f64>,
    analysis: Option<VisionResult>,
    view_epoch: u64,
    lifetime: watch::Sender<()>,
    hooks: Option<ChannelTurnHooks>,
}
#[derive(Default)]
struct State {
    closed: bool,
    views: HashMap<RoomId, View>,
    sessions: HashMap<String, Bound>,
    admitting: HashMap<String, Weak<VideoSession>>,
    // A weak handle keeps the allocation address unique until we drop the
    // entry. Transport IDs can already belong to a different connection.
    ready: HashMap<usize, Weak<VideoSession>>,
    taps: Vec<VideoReceivedCallback>,
}
#[derive(Default)]
struct Shutdown {
    recorder: bool,
    direct_vision: bool,
    complete: bool,
}
struct Inner {
    traces: crate::ChannelTraces,
    combined: bool,
    id: ChannelId,
    backend: Arc<dyn VideoBackend>,
    options: VideoChannelOptions,
    pipeline: VideoPipeline,
    bridge: Option<VideoBridge>,
    wiring: OnceLock<TurnWiring>,
    state: Mutex<State>,
    epoch: OnceLock<Instant>,
    runtime: OnceLock<tokio::runtime::Handle>,
    shutdown: tokio::sync::Mutex<Shutdown>,
    sources: watch::Sender<()>,
}
/// Standalone bidirectional video channel. Register it directly on the kit.
#[derive(Clone)]
pub struct VideoChannel(Arc<Inner>);
impl fmt::Debug for VideoChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VideoChannel")
            .field("channel_id", &self.0.id)
            .finish_non_exhaustive()
    }
}
impl VideoChannel {
    /// Subscribe to the backend's frames and lifecycle signals.
    pub fn new(
        channel_id: ChannelId,
        backend: Arc<dyn VideoBackend>,
        options: VideoChannelOptions,
    ) -> Self {
        Self::build(channel_id, backend, options, false)
    }
    pub(crate) fn build(
        channel_id: ChannelId,
        backend: Arc<dyn VideoBackend>,
        mut options: VideoChannelOptions,
        combined: bool,
    ) -> Self {
        let pipeline = VideoPipeline::new(options.pipeline.take().unwrap_or_default());
        let bridge = options.bridge.take().map(|c| VideoBridge::new(Some(c)));
        let channel = Self(Arc::new(Inner {
            traces: crate::ChannelTraces::default(),
            combined,
            id: channel_id,
            backend,
            options,
            pipeline,
            bridge,
            wiring: OnceLock::new(),
            state: Mutex::default(),
            epoch: OnceLock::new(),
            runtime: OnceLock::new(),
            shutdown: tokio::sync::Mutex::default(),
            sources: watch::Sender::new(()),
        }));
        let receiver = Arc::downgrade(&channel.0);
        channel
            .backend()
            .on_video_received(Arc::new(move |session, frame| {
                if let Some(inner) = receiver.upgrade() {
                    let _guard = inner.runtime.get().map(tokio::runtime::Handle::enter);
                    Self(Arc::clone(&inner)).receive(session, frame);
                }
            }));
        let ready = Arc::downgrade(&channel.0);
        channel.backend().on_session_ready(Arc::new(move |session| {
            if let Some(inner) = ready.upgrade() {
                let _guard = inner.runtime.get().map(tokio::runtime::Handle::enter);
                Self(Arc::clone(&inner)).ready(&session);
            }
        }));
        let end = Arc::downgrade(&channel.0);
        channel
            .backend()
            .on_client_disconnected(Arc::new(move |session| {
                if let Some(inner) = end.upgrade() {
                    let _guard = inner.runtime.get().map(tokio::runtime::Handle::enter);
                    Self(Arc::clone(&inner)).unbind_session(&session);
                }
            }));
        channel
    }
    /// Transport used by this channel.
    pub fn backend(&self) -> &Arc<dyn VideoBackend> {
        &self.0.backend
    }
    /// Vision provider supplied directly to the channel.
    pub fn vision(&self) -> Option<&Arc<dyn VisionProvider>> {
        self.0.options.vision.as_ref()
    }
    fn analyzer(&self) -> Option<&Arc<dyn VisionProvider>> {
        self.0
            .pipeline
            .config
            .vision
            .as_ref()
            .or_else(|| self.vision())
    }
    /// Last provider result, before hook edits.
    pub fn get_last_vision_result(&self, session_id: &str) -> Option<VisionResult> {
        lock(&self.0.state)
            .sessions
            .get(session_id)?
            .analysis
            .clone()
    }
    /// Resolve a bound source for protocol traces.
    pub fn resolve_trace_room(&self, session_id: Option<&str>) -> Option<RoomId> {
        Some(
            lock(&self.0.state)
                .sessions
                .get(session_id?)?
                .binding
                .room_id
                .clone(),
        )
    }
    /// Inspect each processed frame, even between vision samples.
    pub fn add_media_tap(&self, callback: VideoReceivedCallback) {
        lock(&self.0.state).taps.push(callback);
    }
    /// Drop or replace frames before relaying them.
    pub fn set_bridge_filter(&self, r#fn: Option<BridgeVideoFrameFilter>) {
        if let Some(bridge) = &self.0.bridge {
            bridge.set_frame_filter(r#fn);
        }
    }
    fn now(&self) -> Instant {
        self.0
            .wiring
            .get()
            .map_or_else(Instant::now, TurnWiring::voice_instant)
    }
    pub(crate) fn records_video(&self) -> bool {
        self.0.options.recording.as_ref().is_none_or(|r| r.video)
    }
}
impl<S: ConversationStore> FrameworkAwareChannel<S> for VideoChannel {
    fn set_framework(&self, framework: WeakRoomKit<S>) -> Result<(), RoomKitError> {
        let kit = framework.upgrade().ok_or(RoomKitError::KitClosed)?;
        self.set_turn_wiring(kit.inner.wiring());
        Ok(())
    }
}
impl Channel for VideoChannel {
    fn set_turn_wiring(&self, wiring: TurnWiring) {
        drop(self.0.wiring.set(wiring));
    }
    fn turn_wiring(&self) -> Option<TurnWiring> {
        self.0.wiring.get().cloned()
    }
    async fn connect_session(
        &self,
        session: crate::model::InboundSession,
        room_id: RoomId,
        binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        let video = session
            .downcast::<VideoSession>()
            .ok_or("expected a video session")?;
        self.connect_session(&video, &room_id, binding).await
    }
    async fn disconnect_session(
        &self,
        session: crate::model::InboundSession,
        room_id: RoomId,
    ) -> Result<(), ChannelError> {
        let video = session
            .downcast::<VideoSession>()
            .ok_or("expected a video session")?;
        self.disconnect_session(&video, &room_id).await
    }
    fn channel_traces(&self) -> Option<&crate::ChannelTraces> {
        Some(&self.0.traces)
    }
    fn sync_trace_emitter(&self) {
        self.backend()
            .set_trace_emitter(self.0.traces.emitter(self.channel_id()));
    }
    fn resolve_trace_room(&self, session_id: Option<&str>) -> Option<RoomId> {
        Self::resolve_trace_room(self, session_id)
    }
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::VIDEO
    }
    fn provider_name(&self) -> Option<String> {
        Some(self.backend().name().into())
    }
    fn info(&self) -> Metadata {
        use serde_json::json;
        Metadata::from_iter([
            ("backend".into(), json!(self.backend().name())),
            ("vision".into(), json!(self.vision().map(|v| v.name()))),
            (
                "vision_interval_ms".into(),
                json!(self.0.options.vision_interval_ms),
            ),
        ])
    }
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: [ChannelMediaType::Video].into(),
            supports_video: true,
            ..Default::default()
        }
    }
    fn update_binding(
        &self,
        room_id: &RoomId,
        binding: &ChannelBinding,
    ) -> Result<(), ChannelError> {
        for bound in lock(&self.0.state)
            .sessions
            .values_mut()
            .filter(|b| b.binding.room_id == *room_id)
        {
            bound.binding = binding.clone();
        }
        Ok(())
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        std::future::ready(Ok(default_inbound_event(self, &message, &context)))
    }
    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        std::future::ready(Ok(ChannelOutput::empty()))
    }
    async fn close(&self) {
        if let Err(error) = Self::close(self).await {
            tracing::warn!(%error,"video cleanup failed");
        }
    }
    async fn close_for_kit(&self) -> Result<(), ChannelError> {
        Self::close(self).await
    }
}
