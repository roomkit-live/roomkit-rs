//! Split filtered model tokens into sentences before hooks and fan-out (RFC §12.2).
use super::distribution::send_piece;
use crate::{turns::ChannelTurnHooks, voice::TtsText};
use tokio::sync::mpsc::Sender;

const MIN_CHUNK_CHARS: usize = 20;

pub(super) struct Sentences {
    gate: Option<ChannelTurnHooks>,
    buffer: String,
    spoken: bool,
    remaining: Option<usize>,
}

impl Sentences {
    pub(super) fn new(gate: Option<ChannelTurnHooks>, remaining: Option<usize>) -> Self {
        Self {
            gate,
            remaining,
            buffer: String::new(),
            spoken: false,
        }
    }

    pub(super) fn spent(&self) -> bool {
        self.remaining == Some(0)
    }

    pub(super) async fn send(
        &mut self,
        mut listeners: Vec<Sender<String>>,
        text: &str,
        end: bool,
    ) -> Vec<Sender<String>> {
        // A hook without a budget can review even very short sentences individually.
        let minimum = if self.gate.is_some() && self.remaining.is_none() {
            0
        } else {
            MIN_CHUNK_CHARS
        };
        self.buffer.push_str(text);
        while !listeners.is_empty() {
            if self.spent() && !self.buffer.trim().is_empty() {
                return Vec::new();
            }
            let Some(n) = boundary(&self.buffer, end, minimum) else {
                break;
            };
            let sentence = self.buffer.drain(..n).collect::<String>();
            if let Some(piece) = self.approve(sentence).await {
                listeners = send_piece(listeners, &piece).await;
            }
        }
        listeners
    }

    async fn approve(&mut self, sentence: String) -> Option<String> {
        let text = sentence.trim();
        if text.is_empty() {
            return None;
        }
        // Preserve the original spacing for native streams and transcripts.
        // The adapter trims each sentence before requesting its audio.
        if self.gate.is_none() && self.remaining.is_none() {
            return Some(sentence);
        }
        let spaces = self.buffer.len() - self.buffer.trim_start().len();
        self.buffer.drain(..spaces);
        let mut piece = text.to_owned();
        if let Some(hooks) = &self.gate {
            let decision = hooks.run_if_reachable(TtsText::<true>(piece)).await.ok()?;
            if decision.blocked.is_some() || decision.payload.0.trim().is_empty() {
                return None;
            }
            piece = decision.payload.0;
        }
        if let Some(n) = &mut self.remaining {
            *n -= 1;
        }
        if self.spoken {
            piece.insert(0, ' ');
        }
        self.spoken = true;
        Some(piece)
    }
}

// The Python splitter groups short lines until punctuation at offset 20 or later.
pub(super) fn first(text: &str, limit: usize) -> Option<String> {
    let mut left = text;
    let mut pieces = Vec::new();
    while let Some(n) = boundary(left, true, MIN_CHUNK_CHARS) {
        let (piece, rest) = left.split_at(n);
        if !piece.trim().is_empty() {
            if pieces.len() == limit {
                return Some(pieces.join(" "));
            }
            pieces.push(piece.trim());
        }
        left = rest.trim_start();
    }
    None
}

fn boundary(text: &str, end: bool, minimum: usize) -> Option<usize> {
    for (i, c) in text.char_indices().skip(minimum) {
        if c == '\n' {
            return Some(i + 1);
        }
        if matches!(c, '.' | '?' | '!' | '。' | '！' | '？') {
            let n = i + c.len_utf8();
            if text
                .get(n..)
                .is_some_and(|tail| tail.starts_with(char::is_whitespace))
                || end && n == text.len()
            {
                return Some(n);
            }
        }
    }
    (end && !text.is_empty()).then_some(text.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_first_sentence_is_ready_while_the_next_is_still_being_generated() {
        let mut sentences = Sentences::new(None, None);
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let listeners = sentences
            .send(vec![tx], "Your table by the window", false)
            .await;
        assert!(rx.try_recv().is_err());
        let listeners = sentences
            .send(listeners, " is ready.  The menu", false)
            .await;
        assert_eq!(
            rx.try_recv().as_deref(),
            Ok("Your table by the window is ready.")
        );
        assert!(rx.try_recv().is_err());
        sentences.send(listeners, " is here", true).await;
        assert_eq!(rx.try_recv().as_deref(), Ok("  The menu is here"));
    }

    #[test]
    fn whole_replies_keep_short_phrases_together_and_preserve_exact_fits() {
        let first_line = "Hi. How is your day going?";
        assert_eq!(first(first_line, 1), None);
        assert_eq!(
            first(&format!("{first_line} More."), 1).as_deref(),
            Some(first_line)
        );
    }
    #[test]
    fn a_decimal_point_across_deltas_does_not_end_the_sentence() {
        assert_eq!(boundary("It is 4.", false, 0), None);
        assert_eq!(boundary("It is 4.5. Next", false, 0), Some(10));
        assert_eq!(boundary("Done", true, 0), Some(4));
    }
}
