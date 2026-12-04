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
pub(super) fn check(
    turns: &[DialogueTurn],
    voices: &BTreeMap<String, String>,
    max: usize,
    name: &str,
) -> Result<(), ChannelError> {
    if max == 0 {
        return Err(super::refusal(
            "NotImplementedError",
            format!("{name} does not synthesize dialogue"),
        ));
    }
    if turns.is_empty() {
        return Err(super::refusal(
            "ValueError",
            "a dialogue needs at least one turn",
        ));
    }
    let mut speakers = BTreeSet::new();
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
        speakers.insert(&turn.speaker);
    }
    if speakers.len() > max {
        return Err(super::refusal(
            "ValueError",
            format!(
                "{name} voices at most {max} speakers per dialogue, these turns name {}",
                speakers.len()
            ),
        ));
    }
    Ok(())
}
