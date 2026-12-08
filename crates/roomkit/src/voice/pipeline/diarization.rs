//! Speaker attribution of inbound audio (RFC §12.3.9).
use crate::{
    ChannelError,
    voice::{AudioFrame, SpeakerSegment, TranscriptionResult},
};

/// The speaker identified in the audio examined by the provider.
#[derive(Clone, Debug, PartialEq)]
pub struct DiarizationResult {
    /// Stream-local label; absent if this voice could not be matched.
    pub speaker_id: Option<String>,
    /// Probability in the inclusive range from zero to one.
    pub confidence: f64,
    /// Whether the provider heard this speaker for the first time.
    pub is_new_speaker: bool,
}

impl DiarizationResult {
    /// Keep the raw provider label for comparison. An unattributed frame leaves
    /// the previous speaker in place, including while the provider is buffering.
    pub(in crate::voice) fn changed_label(&self, last: &mut Option<String>) -> Option<&str> {
        let label = self.speaker_id.as_deref()?;
        if label.chars().all(crate::tasks::text::is_python_space) || last.as_deref() == Some(label)
        {
            return None;
        }
        last.clone_from(&self.speaker_id);
        Some(label)
    }
}

/// Analyze frames in capture order, keeping independent state for each stream.
pub trait DiarizationProvider: std::fmt::Debug + Send + Sync {
    /// Provider name for diagnostics.
    fn name(&self) -> &str;

    /// Return the speaker of the audio examined, or no result while buffering.
    ///
    /// # Errors
    /// Reports unsupported audio or an inference failure.
    fn process(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<DiarizationResult>, ChannelError>;
    /// Release transient state for one stream.
    fn reset(&self, _stream: &str) {}
    /// Forget enrolled voices when the provider supports enrollment.
    fn clear_speakers(&self) {}
    /// Release the provider's resources.
    fn close(&self) {}
}

pub(crate) struct PipelineSpeaker(pub(crate) Option<String>);
impl PipelineSpeaker {
    pub(crate) fn mark(speaker: Option<Self>, words: &mut TranscriptionResult) {
        words.segments.clear();
        if let Some(Self(label)) = speaker {
            words.segments.push(SpeakerSegment::new(label, &words.text));
        }
    }
}
