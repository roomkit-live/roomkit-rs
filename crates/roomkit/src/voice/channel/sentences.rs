//! Run the sentence hook once before fan-out. Without a hook the first token can
//! reach a streaming synthesizer immediately.
use super::distribution::send_piece;
use crate::{turns::ChannelTurnHooks, voice::TtsText};
use tokio::sync::mpsc::Sender;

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
        if self.gate.is_none() && self.remaining.is_none() {
            return send_piece(listeners, text).await;
        }
        self.buffer.push_str(text);
        while !listeners.is_empty() {
            if self.spent() && !self.buffer.trim().is_empty() {
                return Vec::new();
            }
            let Some(n) = boundary(
                &self.buffer,
                end,
                if self.remaining.is_some() { 20 } else { 0 },
            ) else {
                break;
            };
            let sentence = self.buffer.drain(..n).collect::<String>();
            let spaces = self.buffer.len() - self.buffer.trim_start().len();
            self.buffer.drain(..spaces);
            if sentence.trim().is_empty() {
                continue;
            }
            let mut piece = sentence.trim().to_owned();
            if let Some(hooks) = &self.gate {
                let Ok(decision) = hooks.run_if_reachable(TtsText::<true>(piece)).await else {
                    continue;
                };
                if decision.blocked.is_some() || decision.payload.0.trim().is_empty() {
                    continue;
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
            listeners = send_piece(listeners, &piece).await;
        }
        listeners
    }
}

// The Python splitter groups short lines until punctuation at offset 20 or later.
pub(super) fn first(text: &str, limit: usize) -> Option<String> {
    let mut left = text;
    let mut pieces = Vec::new();
    while let Some(n) = boundary(left, true, 20) {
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
