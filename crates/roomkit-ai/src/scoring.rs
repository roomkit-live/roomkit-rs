//! Score AI responses on the serving executor and read reports at the owner (§10.6.5).

mod hook;
mod tracker;

use roomkit::{HookError, model::Metadata};
use std::{pin::Pin, sync::Mutex};

pub use hook::{ScoringHook, ScoringHookOptions};
pub use tracker::{
    DimensionReport, QualityReport, QualityTracker, ReportMultiOptions, ReportOptions,
};

/// One dimension of response quality, from zero to one.
#[derive(Clone, Debug, PartialEq)]
pub struct Score {
    /// Quality on this dimension.
    pub value: f64,
    /// For example, relevance or accuracy.
    pub dimension: String,
    /// A short explanation for the rating.
    pub reason: String,
    /// Evaluator-specific data.
    pub metadata: Metadata,
}

impl Score {
    /// A score without additional explanation.
    pub fn new(value: f64, dimension: impl Into<String>) -> Self {
        Self {
            value,
            dimension: dimension.into(),
            reason: String::new(),
            metadata: Metadata::new(),
        }
    }
}

/// Optional context supplied by the generating model.
#[derive(Default, Clone, Copy, Debug)]
pub struct ScoreOptions<'a> {
    /// Provider usage counters, when available.
    pub usage: Option<&'a Metadata>,
    /// Reasoning retained by the model.
    pub thinking: &'a str,
}

/// An evaluator invoked once per AI response. Return no scores to skip a response.
pub trait ConversationScorer: Send + Sync + 'static {
    /// Label recorded alongside each score.
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
            .rsplit("::")
            .next()
            .unwrap_or_default()
    }

    /// Evaluate a response. Failures are isolated from the other scorers.
    fn score<'a>(
        &'a self,
        response_content: &'a str,
        query: &'a str,
        room_id: &'a str,
        channel_id: &'a str,
        options: ScoreOptions<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Score>, HookError>> + Send + 'a>>;

    /// Release any resources held by the evaluator.
    fn close(&self) -> Pin<Box<dyn Future<Output = Result<(), HookError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}

/// Canned ratings for the mock evaluator.
#[derive(Debug, Default)]
pub struct MockScorerOptions {
    /// One perfect default score when absent or empty.
    pub scores: Option<Vec<Score>>,
}

/// A deterministic evaluator that records the text and source of each call.
#[derive(Debug)]
pub struct MockScorer {
    scores: Vec<Score>,
    /// Calls in arrival order, excluding the model's reasoning and usage.
    calls: Mutex<Vec<Metadata>>,
}

impl MockScorer {
    /// Snapshot of the responses and queries seen so far, in arrival order.
    #[must_use]
    pub fn calls(&self) -> Vec<Metadata> {
        lock(&self.calls).clone()
    }

    /// With no scores supplied, record a single perfect score on the default dimension.
    pub fn new(options: MockScorerOptions) -> Self {
        Self {
            scores: options
                .scores
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| vec![Score::new(1.0, "default")]),
            calls: Mutex::default(),
        }
    }
}

impl ConversationScorer for MockScorer {
    fn score<'a>(
        &'a self,
        response_content: &'a str,
        query: &'a str,
        room_id: &'a str,
        channel_id: &'a str,
        _options: ScoreOptions<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Score>, HookError>> + Send + 'a>> {
        Box::pin(async move {
            lock(&self.calls).push(Metadata::from_iter([
                ("response_content".into(), response_content.into()),
                ("query".into(), query.into()),
                ("room_id".into(), room_id.into()),
                ("channel_id".into(), channel_id.into()),
            ]));
            Ok(self.scores.clone())
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
