//! Recover an application tool spoken by the model at the end of its final transcript.
mod arguments;
mod spoken;
#[cfg(test)]
mod tests;

use crate::{calls::Call, channel::Inner, lifecycle::Entry, mock::lock, search::name};
use std::sync::Arc;

impl Inner {
    pub(crate) fn remaining_speech(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        text: String,
        role: crate::TranscriptionRole,
        depth: u32,
    ) -> Option<String> {
        if role == crate::TranscriptionRole::Assistant {
            match self.recover_spoken(entry, &text, depth) {
                Some("") => return None,
                Some(speech) => return Some(speech.to_owned()),
                None => {}
            }
        }
        Some(text)
    }

    /// The remaining speech, or None when this transcript contains no recoverable call.
    fn recover_spoken<'a>(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        text: &'a str,
        depth: u32,
    ) -> Option<&'a str> {
        if !lock(&self.options).tool_recovery || !entry.live() || *entry.ending.borrow() {
            return None;
        }
        let spoken = spoken::recognize(text)?;
        let arguments = {
            let catalogue = self.session_catalogue(entry);
            let tool = catalogue
                .tools
                .iter()
                .find(|tool| name(tool) == Some(spoken.name))?;
            arguments::parse(spoken.arguments, &tool["parameters"])
        };
        self.start_call(
            entry,
            Call::recovered(depth, spoken.name.to_owned(), arguments),
        );
        Some(spoken.speech)
    }
}
