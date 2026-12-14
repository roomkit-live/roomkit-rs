use super::{VideoFrame, VideoFuture};
use crate::{ChannelError, model::Metadata};
use futures_util::{StreamExt, stream::BoxStream};
use serde::{Deserialize, Serialize};

/// One face in pixel coordinates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FaceDetection {
    /// Left edge.
    pub x: i32,
    /// Top edge.
    pub y: i32,
    /// Width in pixels.
    pub width: u32,
    /// Height in pixels.
    pub height: u32,
    /// Detector score.
    pub confidence: f64,
    /// Optional identity.
    pub label: Option<String>,
}
impl FaceDetection {
    /// A detection without an identity.
    pub fn new(x: i32, y: i32, width: u32, height: u32, confidence: f64) -> Self {
        Self {
            x,
            y,
            width,
            height,
            confidence,
            label: None,
        }
    }
}
/// Analysis of one frame. An empty description only updates the filters.
#[derive(Clone, Debug, PartialEq)]
pub struct VisionResult {
    /// Scene description.
    pub description: String,
    /// Detected objects.
    pub labels: Vec<String>,
    /// Confidence score, one by default.
    pub confidence: f64,
    /// Detected faces.
    pub faces: Vec<FaceDetection>,
    /// Recognized text.
    pub text: Option<String>,
    /// Additional provider fields.
    pub metadata: Metadata,
}
impl VisionResult {
    /// An analysis with the given description and no detections.
    pub fn new(description: String) -> Self {
        Self {
            description,
            labels: vec![],
            confidence: 1.,
            faces: vec![],
            text: None,
            metadata: Metadata::new(),
        }
    }
}
/// Stream sampling options for a vision provider.
#[derive(Clone, Copy, Debug)]
pub struct VisionAnalyzeStreamOptions {
    /// Minimum frame separation.
    pub interval_ms: u64,
    /// Frames per second for input with no presentation timestamps.
    pub assumed_fps: f64,
}
impl Default for VisionAnalyzeStreamOptions {
    fn default() -> Self {
        Self {
            interval_ms: 2000,
            assumed_fps: 30.,
        }
    }
}
/// Analyze frames without coupling the pipeline to a model.
pub trait VisionProvider: Send + Sync + 'static {
    /// Provider name for diagnostics.
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
            .rsplit("::")
            .next()
            .unwrap_or("VisionProvider")
    }
    /// Native stream support.
    fn supports_streaming(&self) -> bool {
        false
    }
    /// Whether the provider honors a structured response schema.
    fn supports_response_schema(&self) -> bool {
        false
    }
    /// Analyze one frame with an optional prompt and response schema.
    fn analyze_frame<'a>(
        &'a self,
        frame: &'a VideoFrame,
        prompt: Option<&'a str>,
        response_schema: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult>;
    /// Sample by presentation time, synthesizing timestamps when absent.
    fn analyze_stream<'a>(
        &'a self,
        frames: BoxStream<'a, VideoFrame>,
        options: VisionAnalyzeStreamOptions,
    ) -> BoxStream<'a, Result<VisionResult, ChannelError>> {
        let mut last = f64::NEG_INFINITY;
        let mut synthetic = 0.;
        frames
            .filter(move |frame| {
                let now = frame.timestamp_ms.unwrap_or_else(|| {
                    let current = synthetic;
                    synthetic += 1000. / options.assumed_fps;
                    current
                });
                let ready = now - last
                    >= std::time::Duration::from_millis(options.interval_ms).as_secs_f64() * 1000.;
                if ready {
                    last = now;
                }
                std::future::ready(ready)
            })
            .then(move |frame| async move { self.analyze_frame(&frame, None, None).await })
            .boxed()
    }
    /// Warm model resources before the first frame.
    fn warmup(&self) -> VideoFuture<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Release the model.
    fn close(&self) -> VideoFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}
