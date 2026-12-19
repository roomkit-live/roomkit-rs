//! Ephemeral inputs for one model generation (RFC §6.4).
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{ChannelId, Metadata, RoomId, ToolCallOutcome};

use crate::{
    AiContentPart, AiImagePart, AiMessage, AiMessageContent, AiRole, AiTextPart, AiToolResultPart,
};

/// One view. Only its description and image reach the model.
#[derive(Clone, Default)]
pub struct ModelObservation {
    /// Monotonically increasing within the source.
    pub sequence: u64,
    /// Text shown before the image, if present.
    pub description: String,
    /// Optional image of the same sample.
    pub image: Option<AiImagePart>,
    /// Host's source label.
    pub source: String,
    /// Local capture time in milliseconds.
    pub timestamp_ms: Option<u64>,
    /// Application data that stays local.
    pub metadata: Metadata,
}

impl ModelObservation {
    /// Start a view with this sequence, then attach the description and/or image.
    pub fn new(sequence: u64) -> Self {
        Self {
            sequence,
            ..Self::default()
        }
    }
}

impl std::fmt::Debug for ModelObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelObservation")
            .field("sequence", &self.sequence)
            .field("timestamp_ms", &self.timestamp_ms)
            .finish_non_exhaustive()
    }
}

/// The scope and freshness needed by one generation.
#[derive(Clone, Debug)]
pub struct ObservationRequest {
    /// Scope the host's samples to this room.
    pub room_id: RoomId,
    /// Channel making the request.
    pub channel_id: ChannelId,
    /// Last accepted sequence in this turn.
    pub previous_sequence: Option<u64>,
    /// Served local calls in the preceding round, in call order.
    pub served_tools: Vec<String>,
    /// An action invalidated the last accepted sample.
    pub needs_fresh: bool,
}

type Sample = Pin<Box<dyn Future<Output = Option<ModelObservation>> + Send>>;

/// A host stream shared by the agent's turns, scoped by each request.
#[derive(Clone)]
pub struct ObservationPolicy {
    /// Source scoped to a room and channel.
    pub observe: Arc<dyn Fn(ObservationRequest) -> Sample + Send + Sync>,
    /// Served local writers requiring a newer view.
    pub invalidate_after: HashSet<String>,
    /// Maximum wait per generation, two seconds by default.
    pub timeout: Duration,
}

impl std::fmt::Debug for ObservationPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservationPolicy")
            .field("invalidate_after", &self.invalidate_after)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl ObservationPolicy {
    /// Ask the host once per generation, including the first.
    pub fn new<F, Fut>(observe: F) -> Self
    where
        F: Fn(ObservationRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<ModelObservation>> + Send + 'static,
    {
        Self {
            observe: Arc::new(move |request| Box::pin(observe(request))),
            invalidate_after: HashSet::new(),
            timeout: Duration::from_secs(2),
        }
    }
}

/// Retain a watermark per turn, never pixel data.
#[derive(Default)]
pub(crate) struct Cursor {
    pub(crate) policy: Option<ObservationPolicy>,
    sequence: Option<u64>,
    invalid: bool,
    served: Vec<String>,
}

impl Cursor {
    pub(crate) fn new(policy: Option<ObservationPolicy>) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }

    pub(crate) fn record(&mut self, results: &[AiToolResultPart]) {
        let Some(policy) = &self.policy else { return };
        for result in results {
            if result.outcome == Some(ToolCallOutcome::Served) {
                self.invalid |=
                    self.sequence.is_some() && policy.invalidate_after.contains(&result.name);
                self.served.push(result.name.clone());
            }
        }
    }

    pub(crate) async fn sample(&mut self, room: &RoomId, channel: &ChannelId) -> Option<AiMessage> {
        let policy = self.policy.as_ref()?;
        let request = ObservationRequest {
            room_id: room.clone(),
            channel_id: channel.clone(),
            previous_sequence: self.sequence,
            served_tools: std::mem::take(&mut self.served),
            needs_fresh: self.invalid,
        };
        // Both constructing the future and polling it can run host code.
        let mut sample = crate::execution::host_decision("observe", || (policy.observe)(request))?;
        let guarded = std::future::poll_fn(|cx| {
            crate::execution::host_decision("observe", || sample.as_mut().poll(cx))
                .unwrap_or(std::task::Poll::Ready(None))
        });
        let view = tokio::time::timeout(policy.timeout, guarded).await.ok()??;
        if self
            .sequence
            .is_some_and(|s| view.sequence < s || (self.invalid && view.sequence == s))
            || (view.description.is_empty() && view.image.is_none())
        {
            return None;
        }
        self.sequence = Some(view.sequence);
        self.invalid = false;
        let text = roomkit_core::rules::transcript::without_mark_copies(&view.description);
        let Some(image) = view.image else {
            return Some(AiMessage::new(AiRole::User, text));
        };
        let mut parts = Vec::new();
        if !view.description.is_empty() {
            parts.push(AiContentPart::Text(AiTextPart::new(text)));
        }
        parts.push(AiContentPart::Image(image));
        Some(AiMessage::new(AiRole::User, AiMessageContent::Parts(parts)))
    }
}
