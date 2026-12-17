//! Validation shared by the optional scripted-dialogue synthesis interface.
use crate::ChannelError;
use std::collections::{BTreeMap, BTreeSet};

/// One line in a scripted exchange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DialogueTurn {
    /// Key in the call's map of speakers to voice IDs.
    pub speaker: String,
    /// Words spoken by this speaker.
    pub text: String,
    /// Optional direction for this line.
    pub style: Option<String>,
}
impl DialogueTurn {
    /// A spoken line without a delivery direction.
    pub fn new(speaker: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            speaker: speaker.into(),
            text: text.into(),
            style: None,
        }
    }
}
/// Check a complete script and return distinct speakers in order of appearance (RFC §12.2).
///
/// # Errors
/// Refuse unsupported dialogue, empty input, unmapped speakers and excess speakers.
pub fn check_dialogue<'a>(
    turns: &'a [DialogueTurn],
    voices: &BTreeMap<String, String>,
    max_speakers: usize,
    provider: &str,
) -> Result<Vec<&'a str>, ChannelError> {
    if max_speakers == 0 {
        return Err(super::refusal(
            "NotImplementedError",
            format!("{provider} does not synthesize dialogue"),
        ));
    }
    if turns.is_empty() {
        return Err(super::refusal(
            "ValueError",
            "a dialogue needs at least one turn",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut speakers = Vec::new();
    for turn in turns {
        if !voices.contains_key(&turn.speaker) {
            return Err(super::refusal(
                "ValueError",
                format!(
                    "speaker {} has no voice in the voices map",
                    roomkit_core::rules::python_repr(&turn.speaker)
                ),
            ));
        }
        if seen.insert(turn.speaker.as_str()) {
            speakers.push(turn.speaker.as_str());
        }
    }
    if speakers.len() > max_speakers {
        return Err(super::refusal(
            "ValueError",
            format!(
                "{provider} voices at most {max_speakers} speakers per dialogue, these turns name {}",
                speakers.len()
            ),
        ));
    }
    Ok(speakers)
}

/// Render the transcript of a scripted exchange, without style directions (RFC §12.2).
pub fn dialogue_transcript(turns: &[DialogueTurn]) -> String {
    turns
        .iter()
        .map(|t| format!("{}: {}", t.speaker, t.text))
        .collect::<Vec<_>>()
        .join("\n")
}
