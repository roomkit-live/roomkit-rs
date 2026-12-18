//! Ordered, dynamically replaceable layers over raw RGB video (§12.8.6).
mod subtitle;
pub use subtitle::*;

use super::{FilterContext, VideoFilterProvider, VideoFrame, lock};
use crate::{ChannelError, model::Metadata};
use bytes::Bytes;
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// Anchor of the rendered patch within a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OverlayPosition {
    /// Upper left.
    TopLeft,
    /// Upper middle.
    TopCenter,
    /// Upper right.
    TopRight,
    /// Middle left.
    CenterLeft,
    /// Middle of the frame.
    Center,
    /// Middle right.
    CenterRight,
    /// Lower left.
    BottomLeft,
    /// Lower middle.
    #[default]
    BottomCenter,
    /// Lower right.
    BottomRight,
    /// Use the signed pixel coordinates supplied by the layer.
    Custom,
}

/// An overlay's text or encoded image bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverlayContent {
    /// Plain text or rich markup.
    Text(String),
    /// PNG or JPEG bytes.
    Image(Bytes),
}
impl From<String> for OverlayContent {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}
impl From<&str> for OverlayContent {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}
impl From<Bytes> for OverlayContent {
    fn from(value: Bytes) -> Self {
        Self::Image(value)
    }
}

/// A single named video layer. Equal z orders retain insertion order.
#[derive(Debug, Clone, PartialEq)]
pub struct Overlay {
    /// Stable identifier within one filter.
    pub id: String,
    /// Text, markup or encoded image.
    pub content: OverlayContent,
    /// Rendering strategy, usually text, image or rich.
    pub overlay_type: String,
    /// Anchor on the frame.
    pub position: OverlayPosition,
    /// Horizontal offset for a custom position.
    pub x: i32,
    /// Vertical offset for a custom position.
    pub y: i32,
    /// Higher values draw on top.
    pub z_order: i32,
    /// Opacity from zero to one.
    pub opacity: f64,
    /// Renderer-specific style.
    pub style: Metadata,
    /// Changes invalidate the cached pixels.
    pub version: u64,
}
impl Overlay {
    /// Build a layer with the default text settings.
    #[must_use]
    pub fn new(id: String, content: OverlayContent) -> Self {
        Self {
            id,
            content,
            ..Self::default()
        }
    }
}
impl Default for Overlay {
    fn default() -> Self {
        Self {
            id: String::new(),
            content: "".into(),
            overlay_type: "text".into(),
            position: OverlayPosition::default(),
            x: 0,
            y: 0,
            z_order: 0,
            opacity: 1.0,
            style: Metadata::new(),
            version: 0,
        }
    }
}

/// Only supplied fields change. The identifier is fixed.
#[derive(Debug, Default)]
pub struct OverlayUpdate {
    /// Replacement text or image.
    pub content: Option<OverlayContent>,
    /// Rendering strategy.
    pub overlay_type: Option<String>,
    /// Anchor.
    pub position: Option<OverlayPosition>,
    /// Horizontal offset.
    pub x: Option<i32>,
    /// Vertical offset.
    pub y: Option<i32>,
    /// Stacking order.
    pub z_order: Option<i32>,
    /// Opacity.
    pub opacity: Option<f64>,
    /// Replacement style.
    pub style: Option<Metadata>,
    /// Optional base version before the update increments it.
    pub version: Option<u64>,
}

/// A renderer draws one kind of layer into a packed RGB24 canvas.
pub trait OverlayRenderer: Send + Sync {
    /// Type handled by this renderer.
    fn overlay_type(&self) -> &str;
    /// Draw the layer in place.
    ///
    /// # Errors
    /// Returns a failure if the layer cannot be rendered.
    fn render(
        &self,
        canvas: &mut [u8],
        overlay: &Overlay,
        frame_width: u32,
        frame_height: u32,
    ) -> Result<(), ChannelError>;
    /// Forget a layer's pixels.
    fn invalidate_cache(&self, _overlay_id: &str) {}
    /// Forget all cached pixels.
    fn clear_cache(&self) {}
}

type Renderer = Arc<dyn OverlayRenderer>;

#[derive(Default)]
struct State {
    overlays: Vec<Overlay>,
    renderers: HashMap<String, Renderer>,
    generation: u64,
    closed: bool,
}
impl State {
    fn put(&mut self, overlay: Overlay) -> Option<Renderer> {
        if let Some(old) = self.overlays.iter_mut().find(|o| o.id == overlay.id) {
            let renderer = self.renderers.get(&old.overlay_type).cloned();
            *old = overlay;
            renderer
        } else {
            self.overlays.push(overlay);
            None
        }
    }
}

/// Composite filter shared between application hooks and the video pipeline.
#[derive(Default)]
pub struct OverlayFilter(Mutex<State>);
impl OverlayFilter {
    /// Register the initial renderers by type.
    #[must_use]
    pub fn new(renderers: Vec<Arc<dyn OverlayRenderer>>) -> Self {
        let filter = Self::default();
        for renderer in renderers {
            filter.register_renderer(renderer);
        }
        filter
    }
    /// Replace the renderer for its type.
    pub fn register_renderer(&self, renderer: Arc<dyn OverlayRenderer>) {
        let key = renderer.overlay_type().to_owned();
        lock(&self.0).renderers.insert(key, renderer);
    }
    /// Insert or replace a layer without moving it above equal-priority layers.
    pub fn add_overlay(&self, overlay: Overlay) {
        let id = overlay.id.clone();
        let previous = lock(&self.0).put(overlay);
        if let Some(renderer) = previous {
            renderer.invalidate_cache(&id);
        }
    }
    /// Snapshot the current layer, if present.
    #[must_use]
    pub fn get_overlay(&self, overlay_id: &str) -> Option<Overlay> {
        lock(&self.0)
            .overlays
            .iter()
            .find(|o| o.id == overlay_id)
            .cloned()
    }
    /// Update a layer if present, advancing its version.
    pub fn update_overlay(&self, overlay_id: &str, kwargs: OverlayUpdate) {
        let mut state = lock(&self.0);
        let Some(o) = state.overlays.iter_mut().find(|o| o.id == overlay_id) else {
            return;
        };
        let previous = o.overlay_type.clone();
        if let Some(value) = kwargs.content {
            o.content = value;
        }
        if let Some(value) = kwargs.overlay_type {
            o.overlay_type = value;
        }
        if let Some(value) = kwargs.style {
            o.style = value;
        }
        o.position = kwargs.position.unwrap_or(o.position);
        o.x = kwargs.x.unwrap_or(o.x);
        o.y = kwargs.y.unwrap_or(o.y);
        o.z_order = kwargs.z_order.unwrap_or(o.z_order);
        o.opacity = kwargs.opacity.unwrap_or(o.opacity);
        o.version = kwargs.version.unwrap_or(o.version).wrapping_add(1);
        let renderer = state.renderers.get(&previous).cloned();
        drop(state);
        if let Some(renderer) = renderer {
            renderer.invalidate_cache(overlay_id);
        }
    }
    /// Remove a layer and its cached pixels.
    pub fn remove_overlay(&self, overlay_id: &str) {
        let mut state = lock(&self.0);
        let Some(i) = state.overlays.iter().position(|o| o.id == overlay_id) else {
            return;
        };
        let old = state.overlays.remove(i);
        let renderer = state.renderers.get(&old.overlay_type).cloned();
        drop(state);
        if let Some(renderer) = renderer {
            renderer.invalidate_cache(overlay_id);
        }
    }
}
impl VideoFilterProvider for OverlayFilter {
    fn name(&self) -> &'static str {
        "overlay"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        context: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        if frame.codec != "raw_rgb24" {
            return Ok(frame.clone());
        }
        let (mut layers, renderers) = {
            let state = lock(&self.0);
            if state.overlays.is_empty() {
                return Ok(frame.clone());
            }
            (state.overlays.clone(), state.renderers.clone())
        };
        let bytes = u64::from(frame.width) * u64::from(frame.height);
        if bytes.checked_mul(3) != Some(frame.data.len() as u64) {
            return Err("invalid RGB24 frame length".into());
        }
        layers.sort_by_key(|o| o.z_order);
        let mut canvas = frame.data.to_vec();
        for layer in &layers {
            if let Some(renderer) = renderers.get(&layer.overlay_type) {
                renderer.render(&mut canvas, layer, frame.width, frame.height)?;
            }
        }
        let ids: Vec<_> = layers.into_iter().map(|o| o.id).collect();
        context.metadata.insert("overlay_ids".into(), json!(ids));
        Ok(VideoFrame {
            data: canvas.into(),
            ..frame.clone()
        })
    }
    fn reset(&self) {
        let mut state = lock(&self.0);
        state.generation = state.generation.wrapping_add(1);
        state.overlays.clear();
        let renderers = state.renderers.clone();
        drop(state);
        for renderer in renderers.values() {
            renderer.clear_cache();
        }
    }
    fn close(&self) -> Result<(), ChannelError> {
        lock(&self.0).closed = true;
        self.reset();
        Ok(())
    }
}

impl std::fmt::Debug for OverlayFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlayFilter").finish_non_exhaustive()
    }
}
