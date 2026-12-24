//! Cumulative recognition into append-only text (RFC §12.4.1).
use crate::ChannelError;

/// A separate cursor for each session, speaker and recognition segment.
/// A final seals this segment without deciding whether the speaker stopped.
#[derive(Default)]
pub struct TranscriptCursor {
    committed: String,
    sealed: bool,
}

impl std::fmt::Debug for TranscriptCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TranscriptCursor")
            .field("sealed", &self.sealed)
            .finish_non_exhaustive()
    }
}

impl TranscriptCursor {
    /// Begin a recognition segment with no committed text.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return just the newly confirmed suffix of a cumulative hypothesis (RFC §12.4.1).
    /// An empty suffix sends nothing. Only an explicit stable prefix or a final
    /// advances the cursor. No whitespace or Unicode normalization is applied.
    ///
    /// # Errors
    /// An update after a final, a revision of committed text or an inconsistent
    /// prefix is rejected without changing the cursor.
    pub fn advance(
        &mut self,
        text: &str,
        stable_prefix: Option<&str>,
        is_final: bool,
    ) -> Result<String, ChannelError> {
        if self.sealed {
            return Err("transcript segment is already final".into());
        }
        let confirmed = stable_prefix.unwrap_or(&self.committed);
        if !confirmed.starts_with(&self.committed) || !text.starts_with(confirmed) {
            return Err("inconsistent transcript prefix".into());
        }
        let next = if is_final { text } else { confirmed };
        let delta = next
            .strip_prefix(&self.committed)
            .ok_or("inconsistent transcript prefix")?
            .to_owned();
        self.committed.push_str(&delta);
        self.sealed = is_final;
        Ok(delta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_final_keeps_cursor_open_and_does_not_disclose_text() {
        let mut cursor = TranscriptCursor::new();
        assert_eq!(
            cursor.advance("secret?", Some("secret"), false).unwrap(),
            "secret"
        );
        let err = cursor
            .advance("secret!", Some("secret?"), true)
            .unwrap_err();
        assert!(!err.to_string().contains("secret"));
        assert!(!format!("{cursor:?}").contains("secret"));
        assert_eq!(cursor.advance("secret!", None, true).unwrap(), "!");
    }

    #[test]
    fn empty_final_seals_only_this_segment() {
        let mut cursor = TranscriptCursor::default();
        assert_eq!(cursor.advance("maybe", None, false).unwrap(), "");
        assert_eq!(cursor.advance("", None, true).unwrap(), "");
        assert!(cursor.advance("", None, false).is_err());
        assert_eq!(
            TranscriptCursor::new()
                .advance("maybe", None, true)
                .unwrap(),
            "maybe"
        );
    }
}
