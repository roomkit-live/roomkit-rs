//! Scripted vision using the same structured-answer checks as a model.
use crate::{AiContext, check_schema_answer, schema_for_generate};
use roomkit::{
    model::Metadata,
    video::{VideoFrame, VideoFuture, VisionProvider, VisionResult},
};
use std::sync::{Mutex, MutexGuard};

/// Responses for a [`MockVisionProvider`].
#[derive(Clone, Debug, Default)]
pub struct MockVisionProviderOptions {
    /// Scripted descriptions. An absent or empty list selects the two defaults.
    pub descriptions: Option<Vec<String>>,
    /// Per-frame labels, cycled independently of descriptions.
    pub labels: Option<Vec<Vec<String>>>,
    /// Allow a response schema and check each scripted JSON answer against it.
    pub response_schema: bool,
}

/// An offline vision provider that remembers each submitted frame.
pub struct MockVisionProvider {
    descriptions: Vec<String>,
    labels: Vec<Vec<String>>,
    calls: Mutex<Vec<VideoFrame>>,
    response_schema: bool,
}

impl Default for MockVisionProvider {
    fn default() -> Self {
        Self::new(MockVisionProviderOptions::default())
    }
}

impl MockVisionProvider {
    /// Start at the first answer with no recorded calls.
    pub fn new(options: MockVisionProviderOptions) -> Self {
        let descriptions = options
            .descriptions
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| vec!["A video frame".into(), "A person in a room".into()]);
        let labels = options
            .labels
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| vec![vec!["person".into()], vec!["room".into()]]);
        Self {
            descriptions,
            labels,
            calls: Mutex::default(),
            response_schema: options.response_schema,
        }
    }

    fn history(&self) -> MutexGuard<'_, Vec<VideoFrame>> {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Snapshot of submitted frames, including those whose answers failed validation.
    pub fn calls(&self) -> Vec<VideoFrame> {
        self.history().clone()
    }
}

impl VisionProvider for MockVisionProvider {
    fn supports_response_schema(&self) -> bool {
        self.response_schema
    }

    fn analyze_frame<'a>(
        &'a self,
        frame: &'a VideoFrame,
        _prompt: Option<&'a str>,
        response_schema: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async move {
            let context = AiContext {
                response_schema: response_schema.cloned(),
                ..AiContext::default()
            };
            let schema = schema_for_generate(&context, self.response_schema, false, "mock-vision")?;
            // Invalid requests spend no answer. Invalid answers do.
            let index = {
                let mut calls = self.history();
                let index = calls.len();
                calls.push(frame.clone());
                index
            };
            let description = self
                .descriptions
                .get(index % self.descriptions.len())
                .ok_or("missing scripted description")?;
            if let Some(schema) = schema {
                check_schema_answer(description, schema, "mock-vision", None, None)?;
            }
            let labels = self
                .labels
                .get(index % self.labels.len())
                .ok_or("missing scripted labels")?
                .clone();
            Ok(VisionResult {
                labels,
                ..VisionResult::new(description.clone())
            })
        })
    }
}

impl std::fmt::Debug for MockVisionProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockVisionProvider")
            .field("response_schema", &self.response_schema)
            .field("frame_count", &self.history().len())
            .finish_non_exhaustive()
    }
}
