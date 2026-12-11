//! Recognize spoken acknowledgements while someone else is speaking.
mod gate;
mod phrases;
mod transport;
use crate::model::Metadata;
use bytes::Bytes;
pub(crate) use gate::{BackchannelGate, SpeechWindow};
pub use phrases::{ENGLISH_BACKCHANNELS, FRENCH_BACKCHANNELS};
use std::collections::HashSet;
pub(crate) use transport::WordReports;

/// Input to a backchannel classifier for one utterance.
#[derive(Clone, Debug)]
pub struct BackchannelContext {
    /// Words recognized so far.
    pub transcript: Option<String>,
    /// Elapsed speech in milliseconds.
    pub speech_duration_ms: f64,
    /// Audio for classifiers using acoustic features.
    pub audio_bytes: Option<Bytes>,
    /// Fraction of the assistant's utterance already played, if known.
    pub bot_speech_progress: f64,
    /// Session whose caller is speaking.
    pub session_id: String,
    /// Additional classifier context.
    pub metadata: Metadata,
    /// Whether the utterance is complete.
    pub is_final: bool,
}

impl Default for BackchannelContext {
    fn default() -> Self {
        Self {
            transcript: None,
            speech_duration_ms: 0.0,
            audio_bytes: None,
            bot_speech_progress: 0.0,
            session_id: String::new(),
            metadata: Metadata::new(),
            is_final: true,
        }
    }
}

/// Result for the current transcript. A pending partial needs more words.
#[derive(Clone, Debug, PartialEq)]
pub struct BackchannelDecision {
    /// Whether the utterance lets the current speaker continue.
    pub is_backchannel: bool,
    /// Confidence in this classification.
    pub confidence: f64,
    /// Detector-specific classification.
    pub label: Option<String>,
    /// Whether a partial transcript could still become an acknowledgement.
    pub pending: bool,
}

impl BackchannelDecision {
    /// Classify an utterance with full confidence.
    pub fn new(is_backchannel: bool) -> Self {
        Self {
            is_backchannel,
            confidence: 1.0,
            label: None,
            pending: false,
        }
    }
}

/// A shared detector. Session-specific evidence is passed to each classification.
pub trait BackchannelDetector: Send + Sync + std::fmt::Debug {
    /// Provider name.
    fn name(&self) -> &str;
    /// Evaluate one provisional or final utterance.
    fn classify(&self, context: &BackchannelContext) -> BackchannelDecision;
    /// Reset detector state.
    fn reset(&self) {}
    /// Release detector resources.
    fn close(&self) {}
}

/// Recognizes utterances made entirely of known phrases, including combinations.
#[derive(Debug)]
pub struct PhraseBackchannelDetector {
    phrases: HashSet<Vec<String>>,
    max_words: usize,
    cut_without_words: bool,
}

/// Vocabulary and decisions used by the phrase detector.
#[derive(Clone, Debug)]
pub struct PhraseBackchannelDetectorOptions {
    /// Recognized phrases, in English and French by default.
    pub phrases: Vec<String>,
    /// Maximum words in an acknowledgement.
    pub max_words: usize,
    /// Whether sustained speech can interrupt before any words are recognized.
    pub cut_without_words: bool,
}

impl Default for PhraseBackchannelDetectorOptions {
    fn default() -> Self {
        Self {
            phrases: ENGLISH_BACKCHANNELS
                .iter()
                .chain(FRENCH_BACKCHANNELS)
                .map(|p| (*p).to_owned())
                .collect(),
            max_words: 4,
            cut_without_words: true,
        }
    }
}

impl Default for PhraseBackchannelDetector {
    fn default() -> Self {
        Self::new(PhraseBackchannelDetectorOptions::default())
    }
}

impl PhraseBackchannelDetector {
    /// Build a detector with the selected vocabulary and interruption behavior.
    pub fn new(options: PhraseBackchannelDetectorOptions) -> Self {
        Self {
            phrases: options
                .phrases
                .into_iter()
                .map(|p| words(&p))
                .filter(|w| !w.is_empty())
                .collect(),
            max_words: options.max_words,
            cut_without_words: options.cut_without_words,
        }
    }

    fn verdict(&self, context: &BackchannelContext) -> (bool, bool, &'static str) {
        let heard = context.transcript.as_deref().unwrap_or_default();
        let words = words(&heard_text(heard));
        if words.is_empty() {
            return (!self.cut_without_words, false, "no words");
        }
        if words.len() > self.max_words {
            return (false, false, "interruption");
        }
        let mut reachable = HashSet::from([0]);
        let mut pending = false;
        let open = heard.ends_with(char::is_alphanumeric);
        let mut rest = words.as_slice();
        while let Some((_, next)) = rest.split_first() {
            let start = words.len() - rest.len();
            if reachable.contains(&start) {
                for phrase in &self.phrases {
                    if rest.starts_with(phrase) {
                        reachable.insert(start + phrase.len());
                    } else if !context.is_final && begins(phrase, rest, open) {
                        pending = true;
                    }
                }
            }
            rest = next;
        }
        if reachable.contains(&words.len()) {
            (true, false, "acknowledgement")
        } else if pending {
            (false, true, "unfinished")
        } else {
            (false, false, "interruption")
        }
    }
}

fn begins(phrase: &[String], words: &[String], open: bool) -> bool {
    let Some((last, whole)) = words.split_last() else {
        return false;
    };
    phrase.starts_with(whole)
        && phrase.get(whole.len()).is_some_and(|end| {
            (end == last && phrase.len() > words.len()) || (open && end.starts_with(last))
        })
}

fn words(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| {
            let mut last = None;
            s.chars().filter(|&c| last.replace(c) != Some(c)).collect()
        })
        .collect()
}

// Recognizers transcribe a hummed refusal as "mm-mm" or "nuh-uh". Splitting
// those at the hyphen would make a refusal sound like a series of acknowledgements.
fn heard_text(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut parts = text
        .split_inclusive(|c: char| !c.is_alphanumeric())
        .peekable();
    while let Some(part) = parts.next() {
        if let Some(left) = part.strip_suffix('-')
            && let Some(right) = parts.peek()
        {
            let right_word = right.trim_end_matches(|c: char| !c.is_alphanumeric());
            let pair = (words(left), words(right_word));
            if matches!(
                (
                    pair.0.first().map(String::as_str),
                    pair.1.first().map(String::as_str)
                ),
                (Some("m"), Some("m")) | (Some("uh" | "huh" | "nuh"), Some("uh"))
            ) {
                result.push_str(" no ");
                result.push_str(right.strip_prefix(right_word).unwrap_or_default());
                parts.next();
                continue;
            }
        }
        result.push_str(part);
    }
    result
}

impl BackchannelDetector for PhraseBackchannelDetector {
    fn name(&self) -> &'static str {
        "PhraseBackchannelDetector"
    }
    fn classify(&self, context: &BackchannelContext) -> BackchannelDecision {
        let (is_backchannel, pending, label) = self.verdict(context);
        BackchannelDecision {
            is_backchannel,
            pending,
            confidence: if pending || label == "no words" {
                0.5
            } else {
                1.0
            },
            label: Some(label.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn classify(
        detector: &PhraseBackchannelDetector,
        text: &str,
        is_final: bool,
    ) -> BackchannelDecision {
        detector.classify(&BackchannelContext {
            transcript: Some(text.into()),
            is_final,
            ..Default::default()
        })
    }

    #[test]
    fn acknowledgements_must_cover_the_whole_utterance() {
        let detector = PhraseBackchannelDetector::default();
        for text in [
            "D’accord",
            "OK, je vois",
            "Mm-hmm",
            "ouiii",
            "merci beaucoup",
        ] {
            assert!(classify(&detector, text, true).is_backchannel, "{text}");
        }
        for text in [
            "D’accord, mais pourquoi ?",
            "attends",
            "mm-mm",
            "uh-uh",
            "yeah yeah yeah yeah yeah",
        ] {
            assert!(!classify(&detector, text, true).is_backchannel, "{text}");
        }
        assert!(classify(&detector, "thank", false).pending);
        assert!(classify(&detector, "Ou", false).pending);
        assert!(!classify(&detector, "Ou.", false).pending);
        assert!(!classify(&detector, "Ou", true).pending);
        let custom = PhraseBackchannelDetector::new(PhraseBackchannelDetectorOptions {
            phrases: vec!["aye".into()],
            max_words: 1,
            cut_without_words: false,
        });
        assert!(classify(&custom, "", true).is_backchannel);
        assert!(classify(&custom, "aye", true).is_backchannel);
        assert!(!classify(&custom, "yeah", true).is_backchannel);
    }
}
