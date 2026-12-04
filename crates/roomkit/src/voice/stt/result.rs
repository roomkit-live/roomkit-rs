use crate::model::Metadata;

/// Part of a transcript attributed to one voice within a single STT stream (RFC §12.2.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeakerSegment {
    /// Opaque label assigned by the provider, when known.
    pub speaker: Option<String>,
    /// Words attributed to this voice.
    pub text: String,
    /// Start relative to the beginning of the stream, when reported.
    pub start_ms: Option<i64>,
    /// End relative to the beginning of the stream, when reported.
    pub end_ms: Option<i64>,
}

impl SpeakerSegment {
    /// A segment without optional time boundaries.
    pub fn new(speaker: Option<String>, text: impl Into<String>) -> Self {
        Self {
            speaker,
            text: text.into(),
            start_ms: None,
            end_ms: None,
        }
    }
}

/// The recognition result passed to callers (RFC §12.2).
#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptionResult {
    /// Words recognized so far.
    pub text: String,
    /// Whether these words are final.
    pub is_final: bool,
    /// Provider confidence, when reported.
    pub confidence: Option<f64>,
    /// Language reported by the provider for these words.
    pub language: Option<String>,
    /// Provider-specific word data in order.
    pub words: Vec<Metadata>,
    /// Whether the provider detected a speech start.
    pub is_speech_start: bool,
    /// Parts attributed to speakers, in spoken order.
    pub segments: Vec<SpeakerSegment>,
    /// The recognizer detected the end of an utterance, possibly without new words.
    pub is_speech_end: bool,
}

impl TranscriptionResult {
    /// A final text result without optional recognition metadata.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_final: true,
            confidence: None,
            language: None,
            words: Vec::new(),
            is_speech_start: false,
            segments: Vec::new(),
            is_speech_end: false,
        }
    }

    /// The label shared by every segment, if all the words were attributed to one speaker.
    pub fn speaker(&self) -> Option<&str> {
        let (first, rest) = self.segments.split_first()?;
        let label = first.speaker.as_deref()?;
        rest.iter()
            .all(|segment| segment.speaker.as_deref() == Some(label))
            .then_some(label)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Python: tests/voice/test_speaker_segments.py::TestTranscriptionResultSpeaker
    #[test]
    fn only_segments_all_attributed_to_one_speaker_name_a_speaker() {
        for (labels, expected) in [
            (vec![], None),
            (vec![Some("A"), Some("A")], Some("A")),
            (vec![Some("A"), Some("B")], None),
            (vec![None], None),
            (vec![Some("A"), None], None),
        ] {
            let mut result = TranscriptionResult::new("hello");
            result.segments = labels
                .into_iter()
                .map(|label| SpeakerSegment::new(label.map(str::to_owned), "hello"))
                .collect();
            assert_eq!(result.speaker(), expected);
        }
    }
}
