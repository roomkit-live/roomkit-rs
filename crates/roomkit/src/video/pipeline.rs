mod objects;
mod stages;
pub use stages::*;

use super::{
    VideoDetectionEvent, VideoFrame, VideoRecorder, VideoRecordingConfig, VisionProvider,
    VisionResult, lock,
};
use crate::{ChannelError, model::Metadata};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Condvar, Mutex},
    thread::{self, ThreadId},
};

/// An event emitted while inspecting a frame.
#[derive(Debug, Clone)]
pub struct FilterEvent {
    /// Filter event type.
    pub kind: String,
    /// Optional detection to dispatch.
    pub data: Option<VideoDetectionEvent>,
}
impl FilterEvent {
    /// A notification without an attached detection.
    pub fn new(kind: String) -> Self {
        Self { kind, data: None }
    }
}
/// Mutable state shared by the filters of one source only.
#[derive(Debug, Default, Clone)]
pub struct FilterContext {
    /// Source identifier.
    pub session_id: String,
    /// Last raw analysis, including one with an empty description.
    pub last_vision_result: Option<VisionResult>,
    /// Labels from that result.
    pub labels_detected: HashSet<String>,
    /// Whether the source is currently censored.
    pub censoring: bool,
    /// Per-source filter state.
    pub metadata: Metadata,
    /// Pending notifications.
    pub events: Vec<FilterEvent>,
}
impl FilterContext {
    pub(super) fn update(&mut self, result: &VisionResult) {
        self.labels_detected = result.labels.iter().cloned().collect();
        self.last_vision_result = Some(result.clone());
    }
}
/// Optional video stages in processing order. The channel owns recording.
#[derive(Clone, Default)]
pub struct VideoPipelineConfig {
    /// Decode encoded frames.
    pub decoder: Option<Arc<dyn VideoDecoderProvider>>,
    /// Scale raw pixels.
    pub resizer: Option<Arc<dyn VideoResizerProvider>>,
    /// Ordered effects.
    pub transforms: Vec<Arc<dyn VideoTransformProvider>>,
    /// Ordered frame filters.
    pub filters: Vec<Arc<dyn VideoFilterProvider>>,
    /// Analyze sampled frames.
    pub vision: Option<Arc<dyn VisionProvider>>,
    /// Session recorder.
    pub recorder: Option<Arc<dyn VideoRecorder>>,
    /// Required with a recorder to start capture.
    pub recording_config: Option<VideoRecordingConfig>,
}
impl std::fmt::Debug for VideoPipelineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VideoPipelineConfig")
            .field("transforms", &self.transforms.len())
            .field("filters", &self.filters.len())
            .finish_non_exhaustive()
    }
}
pub(super) type Stream = Arc<Mutex<FilterContext>>;

#[derive(Default, Debug)]
struct State {
    sessions: HashMap<String, Stream>,
    resetting: Option<ThreadId>,
    pending: usize,
    closed: bool,
}

/// Ordered synchronous processing with a separate asynchronous vision path.
#[derive(Debug)]
pub struct VideoPipeline {
    pub(super) config: VideoPipelineConfig,
    state: Mutex<State>,
    ready: Condvar,
    vision_closed: tokio::sync::Mutex<bool>,
}
struct GlobalReset<'a>(&'a VideoPipeline);
impl Drop for GlobalReset<'_> {
    fn drop(&mut self) {
        lock(&self.0.state).resetting = None;
        self.0.ready.notify_all();
    }
}

impl VideoPipeline {
    /// Create an empty set of stream contexts.
    pub fn new(config: VideoPipelineConfig) -> Self {
        Self {
            config,
            state: Mutex::default(),
            ready: Condvar::new(),
            vision_closed: tokio::sync::Mutex::default(),
        }
    }
    pub(super) fn stream(&self, id: &str) -> Option<Stream> {
        let mut state = lock(&self.state);
        if state.closed {
            return None;
        }
        let stream = state.sessions.entry(id.to_owned()).or_insert_with(|| {
            Arc::new(Mutex::new(FilterContext {
                session_id: id.into(),
                ..Default::default()
            }))
        });
        Some(Arc::clone(stream))
    }

    // Admission can proceed during a global reset. Wait before entering the
    // shared stages, outside both channel and filter locks. A reset callback
    // feeding its own pipeline cannot wait for itself.
    pub(super) fn ready(&self, id: &str, stream: &Stream) -> bool {
        let mut state = lock(&self.state);
        while let Some(owner) = state.resetting {
            if owner == thread::current().id() {
                return false;
            }
            state = self
                .ready
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state
            .sessions
            .get(id)
            .is_some_and(|s| Arc::ptr_eq(s, stream))
    }

    /// Decode, resize, transform and filter a frame. A failed decoder drops it.
    pub fn process_inbound(&self, session_id: &str, frame: VideoFrame) -> Option<VideoFrame> {
        let stream = self.stream(session_id)?;
        if !self.ready(session_id, &stream) {
            return None;
        }
        self.process_stream(session_id, frame, &mut lock(&stream))
    }
    // The source owns its context. Never invoke application code under
    // the session registry lock, even for a synchronous decoder.
    pub(super) fn process_stream(
        &self,
        session_id: &str,
        frame: VideoFrame,
        ctx: &mut FilterContext,
    ) -> Option<VideoFrame> {
        let mut current = frame;
        if current.is_encoded()
            && let Some(decoder) = &self.config.decoder
        {
            current = decoder
                .decode_for_session(session_id, &current)
                .inspect_err(|e| tracing::warn!(%e,"video decode failed"))
                .ok()??;
        }
        if current.is_raw()
            && let Some(resizer) = &self.config.resizer
        {
            current = replace(resizer.resize(&current), current, resizer.name());
        }
        for transform in &self.config.transforms {
            current = replace(transform.transform(&current), current, transform.name());
        }
        for filter in &self.config.filters {
            current = replace(filter.filter(&current, ctx), current, filter.name());
        }
        Some(current)
    }
    /// Analyze a frame and update future filter calls unless the session has ended.
    pub async fn process_vision(
        &self,
        session_id: &str,
        frame: &VideoFrame,
    ) -> Option<VisionResult> {
        let vision = self.config.vision.as_ref()?;
        let token = self.stream(session_id)?;
        let result = vision
            .analyze_frame(frame, None, None)
            .await
            .inspect_err(|e| tracing::warn!(%e,"video analysis failed"))
            .ok()?;
        if !Arc::ptr_eq(lock(&self.state).sessions.get(session_id)?, &token) {
            return None;
        }
        if !self.config.filters.is_empty() {
            lock(&token).update(&result);
        }
        Some(result)
    }
    /// Take a session's pending events once.
    pub fn drain_events(&self, session_id: &str) -> Vec<FilterEvent> {
        let stream = lock(&self.state).sessions.get(session_id).map(Arc::clone);
        stream
            .map(|s| std::mem::take(&mut lock(&s).events))
            .unwrap_or_default()
    }
    /// Supply an analysis performed by the channel.
    pub fn update_filter_context(&self, session_id: &str, result: &VisionResult) {
        if !self.config.filters.is_empty()
            && let Some(stream) = self.stream(session_id)
        {
            lock(&stream).update(result);
        }
    }
    /// Release source-specific state and reset shared stages only on the last source.
    pub fn reset(&self, session_id: &str) {
        let mut state = lock(&self.state);
        if state.closed {
            return;
        }
        state.sessions.remove(session_id);
        state.pending += 1;
        drop(state);
        if let Some(d) = &self.config.decoder {
            d.reset_session(session_id);
        }
        for f in &self.config.filters {
            f.reset_session(session_id);
        }
        let mut state = lock(&self.state);
        state.pending -= 1;
        if state.closed
            || state.pending != 0
            || state.resetting.is_some()
            || !state.sessions.is_empty()
        {
            return;
        }
        state.resetting = Some(thread::current().id());
        drop(state);
        let _reset = GlobalReset(self);
        if let Some(d) = &self.config.decoder {
            d.reset();
        }
        for t in &self.config.transforms {
            t.reset();
        }
        for f in &self.config.filters {
            f.reset();
        }
    }
    /// Close all synchronous stages, including after a failure.
    ///
    /// # Errors
    /// Returns the first cleanup error.
    pub fn close(&self) -> Result<(), ChannelError> {
        {
            let mut state = lock(&self.state);
            if state.closed {
                return Ok(());
            }
            state.closed = true;
            state.sessions.clear();
        }
        let mut closed = HashSet::new();
        let mut result = Ok(());
        macro_rules! close_stages {
            ($stages:expr) => {
                for stage in $stages {
                    if closed.insert(Arc::as_ptr(stage).cast::<()>()) {
                        result = result.and(stage.close());
                    }
                }
            };
        }
        close_stages!(self.config.decoder.as_slice());
        close_stages!(self.config.resizer.as_slice());
        close_stages!(&self.config.transforms);
        close_stages!(&self.config.filters);
        result
    }
    /// Also close the vision provider once.
    ///
    /// # Errors
    /// Returns the first cleanup error after attempting every stage.
    pub async fn aclose(&self) -> Result<(), ChannelError> {
        let result = self.close();
        if let Some(vision) = &self.config.vision {
            let mut closed = self.vision_closed.lock().await;
            if !*closed {
                let end = vision.close().await;
                *closed = true;
                return result.and(end);
            }
        }
        result
    }
}
fn replace(
    result: Result<VideoFrame, ChannelError>,
    original: VideoFrame,
    stage: &str,
) -> VideoFrame {
    result.unwrap_or_else(|error| {
        tracing::warn!(%stage,%error,"video stage failed");
        original
    })
}
