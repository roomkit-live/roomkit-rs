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
        return Err(format!("{name} does not synthesize dialogue").into());
    }
    if turns.is_empty() {
        return Err("a dialogue needs at least one turn".into());
    }
    let mut speakers = BTreeSet::new();
    for turn in turns {
        if !voices.contains_key(&turn.speaker) {
            return Err(format!("no voice for speaker {:?}", turn.speaker).into());
        }
        speakers.insert(&turn.speaker);
    }
    if speakers.len() > max {
        return Err(format!("{name} supports at most {max} dialogue speakers").into());
    }
    Ok(())
}
