use super::{Metadata, Overlay, OverlayFilter, OverlayPosition, lock};
use crate::{
    ConversationStore, HookExecution, HookOptions, HookPayload, HookTrigger, RoomKit, RoomKitError,
    conference::ConferenceTranscription,
    model::{RoomContext, RoomId},
    voice::{TranscriptionEvent, transcription::RealtimeTranscriptionEvent},
};
use futures_util::future::BoxFuture;
use serde_json::json;
use std::sync::{Arc, Mutex};

/// Reserved identifier of the managed text layer.
pub const SUBTITLE_OVERLAY_ID: &str = "_subtitle";

/// Configuration for live subtitles. Give each room its own filter.
#[derive(Clone)]
pub struct SubtitleManagerOptions {
    /// Position on the frame.
    pub position: OverlayPosition,
    /// Translate recognized text before display.
    pub translate_fn: Option<Arc<dyn Fn(String) -> BoxFuture<'static, String> + Send + Sync>>,
    /// Number of recent transcriptions to display.
    pub max_lines: usize,
    /// Overrides for the subtitle text renderer.
    pub style: Option<Metadata>,
    /// Only accept transcriptions from this room. Omit to accept all rooms.
    pub room_id: Option<RoomId>,
}
impl Default for SubtitleManagerOptions {
    fn default() -> Self {
        Self {
            position: OverlayPosition::BottomCenter,
            translate_fn: None,
            max_lines: 2,
            style: None,
            room_id: None,
        }
    }
}
#[derive(Default)]
struct History {
    generation: u64,
    revision: u64,
    lines: Vec<String>,
}
enum Change {
    Clear,
    Manual(String),
    Transcript(String, (u64, u64)),
}
struct Subtitles {
    filter: Arc<OverlayFilter>,
    template: Overlay,
    options: SubtitleManagerOptions,
    history: Mutex<History>,
}
impl Subtitles {
    async fn receive(&self, ctx: RoomContext, text: String) {
        if text.is_empty()
            || self
                .options
                .room_id
                .as_ref()
                .is_some_and(|id| id != &ctx.room.id)
        {
            return;
        }
        let token = {
            let state = lock(&self.filter.0);
            if state.closed {
                return;
            }
            (state.generation, lock(&self.history).revision)
        };
        let text = match &self.options.translate_fn {
            Some(translate) => translate(text).await,
            None => text,
        };
        self.write(Change::Transcript(text, token));
    }

    // Commit the history and layer together. No renderer or translator runs under a lock.
    fn write(&self, change: Change) {
        let mut state = lock(&self.filter.0);
        let mut history = lock(&self.history);
        if state.closed {
            return;
        }
        if let Change::Transcript(_, token) = &change
            && *token != (state.generation, history.revision)
        {
            return;
        }
        if state.generation != history.generation && !matches!(change, Change::Clear) {
            history.generation = state.generation;
            history.lines.clear();
            state.put(self.template.clone());
        }
        let text = match change {
            Change::Clear => {
                history.lines.clear();
                history.revision = history.revision.wrapping_add(1);
                String::new()
            }
            Change::Manual(text) => text,
            Change::Transcript(text, _) => {
                history.lines.push(text);
                let limit = self.options.max_lines;
                if limit > 0 && history.lines.len() > limit {
                    history.lines.remove(0);
                }
                history.lines.join("\n")
            }
        };
        let Some(layer) = state
            .overlays
            .iter_mut()
            .find(|o| o.id == SUBTITLE_OVERLAY_ID)
        else {
            return;
        };
        layer.content = text.into();
        layer.version = layer.version.wrapping_add(1);
        let kind = layer.overlay_type.clone();
        let renderer = state.renderers.get(&kind).cloned();
        drop(history);
        drop(state);
        if let Some(renderer) = renderer {
            renderer.invalidate_cache(SUBTITLE_OVERLAY_ID);
        }
    }
}

/// Updates a text layer from voice, realtime and conference transcriptions.
/// The kit's hooks keep the manager alive.
pub struct SubtitleManager(Arc<Subtitles>);
impl SubtitleManager {
    /// Attach to the kit. Use a separate filter per room to isolate output.
    ///
    /// # Errors
    /// Registration fails if the kit cannot install the transcription hooks.
    pub fn new(
        kit: &RoomKit<impl ConversationStore>,
        overlay_filter: Arc<OverlayFilter>,
        options: SubtitleManagerOptions,
    ) -> Result<Self, RoomKitError> {
        let mut style = Metadata::from_iter([
            ("font_scale".into(), json!(0.8)),
            ("color".into(), json!([255, 255, 255])),
            ("bg_color".into(), json!([0, 0, 0])),
            ("padding".into(), json!(8)),
        ]);
        style.extend(options.style.clone().unwrap_or_default());
        let template = Overlay {
            id: SUBTITLE_OVERLAY_ID.into(),
            position: options.position,
            z_order: 100,
            style,
            ..Default::default()
        };
        let generation = lock(&overlay_filter.0).generation;
        let manager = Self(Arc::new(Subtitles {
            filter: overlay_filter,
            template,
            options,
            history: Mutex::new(History {
                generation,
                ..History::default()
            }),
        }));
        let mut installed = Vec::new();
        manager.observe(kit, &mut installed, "voice", |e: TranscriptionEvent| e.text)?;
        manager.observe(
            kit,
            &mut installed,
            "realtime",
            |e: RealtimeTranscriptionEvent| e.text,
        )?;
        manager.observe(
            kit,
            &mut installed,
            "conference",
            |e: ConferenceTranscription| e.text,
        )?;
        manager.0.filter.add_overlay(manager.0.template.clone());
        Ok(manager)
    }

    fn observe<P: HookPayload>(
        &self,
        kit: &RoomKit<impl ConversationStore>,
        installed: &mut Vec<String>,
        kind: &str,
        text: fn(P) -> String,
    ) -> Result<(), RoomKitError> {
        let inner = Arc::clone(&self.0);
        let name = format!("subtitle_overlay_{kind}_{:x}", Arc::as_ptr(&inner).addr());
        kit.hook(
            HookTrigger::OnTranscription,
            move |event: P, ctx: RoomContext| {
                let inner = Arc::clone(&inner);
                async move {
                    inner.receive(ctx, text(event)).await;
                }
            },
            HookOptions {
                execution: HookExecution::Async,
                name: name.clone(),
                ..HookOptions::default()
            },
        )
        .inspect_err(|_| {
            for previous in installed.iter().rev() {
                kit.hook_engine().remove_global_hook(previous);
            }
        })?;
        installed.push(name);
        Ok(())
    }

    /// Stage to install in the video pipeline.
    #[must_use]
    pub fn overlay_filter(&self) -> Arc<OverlayFilter> {
        Arc::clone(&self.0.filter)
    }

    /// Clear the visible subtitle and its rolling history.
    pub fn clear(&self) {
        self.0.write(Change::Clear);
    }
    /// Display text directly without changing the transcription history.
    pub fn set_text(&self, text: String) {
        self.0.write(Change::Manual(text));
    }
}

impl std::fmt::Debug for SubtitleManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubtitleManager")
            .field("options", &self.0.options)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for SubtitleManagerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubtitleManagerOptions")
            .field("position", &self.position)
            .field("max_lines", &self.max_lines)
            .finish_non_exhaustive()
    }
}
#[cfg(test)]
mod tests;
