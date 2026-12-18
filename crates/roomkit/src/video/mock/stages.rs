use crate::{
    ChannelError,
    video::{
        FilterContext, Overlay, OverlayRenderer, VideoDecoderProvider, VideoFilterProvider,
        VideoFrame, VideoResizerProvider, VideoTransformProvider, lock,
    },
};
use std::sync::Mutex;

macro_rules! history {
    ($name:ident) => {
        /// A pass-through pipeline stage retaining its inputs until reset.
        #[derive(Debug, Default)]
        pub struct $name(Mutex<Vec<VideoFrame>>);
        impl $name {
            /// Number of frames received since reset.
            pub fn call_count(&self) -> usize {
                lock(&self.0).len()
            }
            /// All input frames in delivery order.
            pub fn frames(&self) -> Vec<VideoFrame> {
                lock(&self.0).clone()
            }
        }
    };
}
history!(MockVideoDecoderProvider);
history!(MockVideoResizerProvider);
impl VideoDecoderProvider for MockVideoDecoderProvider {
    fn name(&self) -> &'static str {
        "MockVideoDecoder"
    }
    fn decode(&self, frame: &VideoFrame) -> Result<Option<VideoFrame>, ChannelError> {
        lock(&self.0).push(frame.clone());
        Ok(Some(frame.clone()))
    }
    fn reset(&self) {
        lock(&self.0).clear();
    }
}
impl VideoResizerProvider for MockVideoResizerProvider {
    fn name(&self) -> &'static str {
        "MockVideoResizer"
    }
    fn resize(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        lock(&self.0).push(frame.clone());
        Ok(frame.clone())
    }
}
impl MockVideoResizerProvider {
    /// Clear all observations.
    pub fn reset(&self) {
        lock(&self.0).clear();
    }
}

#[derive(Default, Debug)]
struct Last {
    count: usize,
    frame: Option<VideoFrame>,
    context: Option<FilterContext>,
}
impl Last {
    fn observe(&mut self, frame: &VideoFrame) {
        self.count += 1;
        self.frame = Some(frame.clone());
    }
}
/// An identity transform with a resettable counter.
#[derive(Debug, Default)]
pub struct MockVideoTransformProvider(Mutex<Last>);
impl MockVideoTransformProvider {
    /// Number of calls since reset.
    pub fn call_count(&self) -> usize {
        lock(&self.0).count
    }
    /// Last frame supplied to the transform.
    pub fn last_frame(&self) -> Option<VideoFrame> {
        lock(&self.0).frame.clone()
    }
}
impl VideoTransformProvider for MockVideoTransformProvider {
    fn name(&self) -> &'static str {
        "mock"
    }
    fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        lock(&self.0).observe(frame);
        Ok(frame.clone())
    }
    fn reset(&self) {
        *lock(&self.0) = Last::default();
    }
}
/// An identity filter that snapshots its inputs.
#[derive(Debug, Default)]
pub struct MockVideoFilterProvider(Mutex<Last>);
impl MockVideoFilterProvider {
    /// Number of filter calls.
    pub fn call_count(&self) -> usize {
        lock(&self.0).count
    }
    /// Most recent input.
    pub fn last_frame(&self) -> Option<VideoFrame> {
        lock(&self.0).frame.clone()
    }
    /// Filter state as seen during the last call.
    pub fn last_context(&self) -> Option<FilterContext> {
        lock(&self.0).context.clone()
    }
}
impl VideoFilterProvider for MockVideoFilterProvider {
    fn name(&self) -> &'static str {
        "mock"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        context: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        let mut state = lock(&self.0);
        state.observe(frame);
        state.context = Some(context.clone());
        Ok(frame.clone())
    }
}
/// An overlay renderer that records layers without changing pixels.
#[derive(Debug)]
pub struct MockOverlayRenderer {
    kind: String,
    renders: Mutex<(usize, Option<Overlay>)>,
    invalidated: Mutex<Vec<String>>,
}
/// The type of layer a simulated renderer accepts.
#[derive(Debug, Clone)]
pub struct MockOverlayRendererOptions {
    /// Layer type, text by default.
    pub overlay_type: String,
}
impl Default for MockOverlayRendererOptions {
    fn default() -> Self {
        Self {
            overlay_type: "text".into(),
        }
    }
}
impl Default for MockOverlayRenderer {
    fn default() -> Self {
        Self::new(MockOverlayRendererOptions::default())
    }
}
impl MockOverlayRenderer {
    /// Select the layer type to observe.
    pub fn new(options: MockOverlayRendererOptions) -> Self {
        Self {
            kind: options.overlay_type,
            renders: Mutex::default(),
            invalidated: Mutex::default(),
        }
    }
    /// Count of all renders.
    pub fn render_count(&self) -> usize {
        lock(&self.renders).0
    }
    /// Last layer passed to render.
    pub fn last_overlay(&self) -> Option<Overlay> {
        lock(&self.renders).1.clone()
    }
    /// IDs invalidated since the cache was cleared.
    pub fn invalidated(&self) -> Vec<String> {
        lock(&self.invalidated).clone()
    }
}
impl OverlayRenderer for MockOverlayRenderer {
    fn overlay_type(&self) -> &str {
        &self.kind
    }
    fn render(
        &self,
        _canvas: &mut [u8],
        overlay: &Overlay,
        _frame_width: u32,
        _frame_height: u32,
    ) -> Result<(), ChannelError> {
        let mut state = lock(&self.renders);
        state.0 += 1;
        state.1 = Some(overlay.clone());
        Ok(())
    }
    fn invalidate_cache(&self, overlay_id: &str) {
        lock(&self.invalidated).push(overlay_id.into());
    }
    fn clear_cache(&self) {
        lock(&self.invalidated).clear();
    }
}
