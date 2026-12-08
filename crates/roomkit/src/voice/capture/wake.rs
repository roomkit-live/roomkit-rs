//! Listen for a wake phrase on a shared source, then name where its audio begins (RFC §12.12).
use super::{AudioCaptureSource, AudioFrame, CaptureMark, CaptureSubscription};
use crate::{ChannelError, model::Metadata};
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc;

/// A source closed by its owner sends nothing more. Look for it at this interval.
const CLOSED_CHECK: Duration = Duration::from_secs(1);

/// A phrase recognized in the audio given to a detector.
#[derive(Clone, Debug, PartialEq)]
pub struct WakeWordDetection {
    /// The configured phrase that was heard.
    pub phrase: String,
    /// Detector confidence, from 0 to 1, when measured.
    pub confidence: Option<f64>,
    /// Audio from the start of the phrase to the end of the last frame processed.
    pub elapsed_ms: f64,
}
impl WakeWordDetection {
    /// A phrase whose confidence was not measured.
    pub fn new(phrase: impl Into<String>, elapsed_ms: f64) -> Self {
        Self {
            phrase: phrase.into(),
            confidence: None,
            elapsed_ms,
        }
    }
}

/// A local recognizer of wake phrases with independent state per stream.
pub trait WakeWordDetector: std::fmt::Debug + Send + Sync {
    /// Detector name.
    fn name(&self) -> &str;
    /// Process one raw frame of the named stream, in the format of its source.
    ///
    /// # Errors
    /// The detector cannot process this frame.
    fn process(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<WakeWordDetection>, ChannelError>;
    /// Forget the named stream.
    fn reset(&self, stream: &str);
    /// Release the model.
    fn close(&self) {}
}

/// Settings of a [`WakeWordListener`].
#[derive(Clone, Debug)]
pub struct WakeWordListenerOptions {
    /// Audio kept before the start of the phrase, in milliseconds.
    pub pre_roll_ms: u32,
    /// Diagnostic label of the capture subscription.
    pub name: String,
}
impl Default for WakeWordListenerOptions {
    fn default() -> Self {
        Self {
            pre_roll_ms: 500,
            name: "wake-word".into(),
        }
    }
}

/// A wake phrase and the position from which a session replays it.
#[derive(Clone, Debug)]
pub struct WakeWord {
    /// The configured phrase that was heard.
    pub phrase: String,
    /// Detector confidence, from 0 to 1, when measured.
    pub confidence: Option<f64>,
    /// Position just before the phrase in the source's backlog.
    pub mark: CaptureMark,
}
impl WakeWord {
    /// A phrase whose confidence was not measured.
    pub fn new(phrase: impl Into<String>, mark: CaptureMark) -> Self {
        Self {
            phrase: phrase.into(),
            confidence: None,
            mark,
        }
    }
    /// Session metadata that makes a capture-aware transport replay from the phrase.
    pub fn session_metadata(&self) -> Metadata {
        Metadata::from_iter([("capture_since".into(), serde_json::json!(self.mark))])
    }
}

/// Run a detector on a shared source between conversations.
///
/// The detector is attached during [`listen`](Self::listen) alone: source frames
/// precede echo cancellation, so it would otherwise hear the assistant.
#[derive(Clone)]
pub struct WakeWordListener {
    source: Arc<dyn AudioCaptureSource>,
    detector: Arc<dyn WakeWordDetector>,
    options: WakeWordListenerOptions,
}
impl std::fmt::Debug for WakeWordListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WakeWordListener")
            .field("detector", &self.detector)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}
impl WakeWordListener {
    /// Pair a source with a detector. The application starts and stops the source.
    pub fn new(
        source: Arc<dyn AudioCaptureSource>,
        detector: Arc<dyn WakeWordDetector>,
        options: WakeWordListenerOptions,
    ) -> Self {
        Self {
            source,
            detector,
            options,
        }
    }

    /// Wait for a phrase in the audio captured from now on.
    ///
    /// The detector is detached when this returns, and when the future is dropped.
    /// Call it again after the conversation to listen with fresh state.
    ///
    /// # Errors
    /// The detector failed, or the source was closed.
    pub async fn listen(&self) -> Result<WakeWord, ChannelError> {
        let first = self.source.mark();
        let (attachment, mut frames) = self.attach(first)?;
        let stream = Arc::new(Stream::new(Arc::clone(&self.detector), &self.options.name));
        let mut history = History::new(self.source.backlog_seconds());
        loop {
            let batch = attachment.next(&mut frames).await?;
            let heard = Arc::clone(&stream);
            let (next, detection) = tokio::task::spawn_blocking(move || {
                let detection = heard.process(&batch, &mut history);
                (history, detection)
            })
            .await?;
            history = next;
            if let Some(detection) = detection? {
                let start = detection.elapsed_ms + f64::from(self.options.pre_roll_ms);
                return Ok(WakeWord {
                    mark: CaptureMark {
                        sequence: history.sequence_before(start).unwrap_or(first.sequence),
                        ..first
                    },
                    phrase: detection.phrase,
                    confidence: detection.confidence,
                });
            }
        }
    }

    fn attach(
        &self,
        first: CaptureMark,
    ) -> Result<(Attachment, mpsc::Receiver<Captured>), ChannelError> {
        // Room for the whole backlog: audio older than that cannot be replayed.
        let block = f64::from(self.source.block_duration_ms()) / 1000.0;
        let blocks = self.source.backlog_seconds() / block;
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a positive number of blocks, clamped to a small range"
        )]
        let capacity = blocks.clamp(16.0, 16_384.0) as usize;
        let (sender, receiver) = mpsc::channel(capacity);
        // A replay from the mark delivers each later frame once and in order, so
        // counting the calls gives the position of each frame.
        let position = AtomicU64::new(first.sequence);
        let handle = self.source.subscribe(
            Arc::new(move |frame| {
                let sequence = position.fetch_add(1, Ordering::Relaxed);
                let captured = Captured {
                    sequence,
                    frame: frame.clone(),
                };
                if sender.try_send(captured).is_err() {
                    tracing::debug!("the wake word detector is behind; a frame was skipped");
                }
            }),
            super::CaptureSubscribeOptions {
                since: Some(first),
                name: Some(self.options.name.clone()),
            },
        )?;
        Ok((Attachment(handle), receiver))
    }
}

struct Captured {
    sequence: u64,
    frame: AudioFrame,
}

struct Attachment(CaptureSubscription);
impl Attachment {
    async fn next(
        &self,
        frames: &mut mpsc::Receiver<Captured>,
    ) -> Result<Vec<Captured>, ChannelError> {
        let mut batch = Vec::new();
        loop {
            let received = tokio::time::timeout(CLOSED_CHECK, frames.recv_many(&mut batch, 64));
            if received.await.is_ok_and(|count| count > 0) {
                return Ok(batch);
            }
            if !self.0.active() {
                return Err("the capture source was closed".into());
            }
        }
    }
}
impl Drop for Attachment {
    fn drop(&mut self) {
        self.0.unsubscribe();
    }
}

/// Detector state of one wait. The last owner releases it, so a frame still in
/// process when the wait is dropped cannot leave its stream behind.
struct Stream {
    detector: Arc<dyn WakeWordDetector>,
    id: String,
}
impl Stream {
    fn new(detector: Arc<dyn WakeWordDetector>, name: &str) -> Self {
        Self {
            detector,
            id: format!("{name}:{}", uuid::Uuid::new_v4()),
        }
    }
    fn process(
        &self,
        batch: &[Captured],
        history: &mut History,
    ) -> Result<Option<WakeWordDetection>, ChannelError> {
        for captured in batch {
            history.push(captured);
            let detection = self.detector.process(&captured.frame, &self.id)?;
            if detection.is_some() {
                return Ok(detection);
            }
        }
        Ok(None)
    }
}
impl Drop for Stream {
    fn drop(&mut self) {
        self.detector.reset(&self.id);
    }
}

/// Positions and durations of the frames the detector processed.
struct History {
    frames: VecDeque<(u64, f64)>,
    total_ms: f64,
    limit_ms: f64,
}
impl History {
    fn new(backlog_seconds: f64) -> Self {
        Self {
            frames: VecDeque::new(),
            total_ms: 0.0,
            limit_ms: backlog_seconds * 1000.0,
        }
    }
    fn push(&mut self, captured: &Captured) {
        let duration = duration_ms(&captured.frame);
        self.frames.push_back((captured.sequence, duration));
        self.total_ms += duration;
        while self.total_ms > self.limit_ms
            && let Some((_, oldest)) = self.frames.pop_front()
        {
            self.total_ms -= oldest;
        }
    }
    /// Position of the frame that begins at least this long before the last one ends.
    fn sequence_before(&self, ms: f64) -> Option<u64> {
        let mut covered = 0.0;
        for (sequence, duration) in self.frames.iter().rev() {
            covered += duration;
            if covered >= ms {
                return Some(*sequence);
            }
        }
        self.frames.front().map(|(sequence, _)| *sequence)
    }
}

fn duration_ms(frame: &AudioFrame) -> f64 {
    let second =
        f64::from(frame.sample_rate) * f64::from(frame.channels) * f64::from(frame.sample_width);
    #[expect(
        clippy::cast_precision_loss,
        reason = "a frame holds far fewer bytes than a double counts exactly"
    )]
    let bytes = frame.data.len() as f64;
    bytes * 1000.0 / second
}

#[cfg(test)]
#[path = "wake_tests.rs"]
mod tests;
