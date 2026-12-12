//! Run the sentence hook once before fan-out. Without a hook the first token can
//! reach a streaming synthesizer immediately.
use super::distribution::send_piece;
use crate::{turns::ChannelTurnHooks, voice::TtsText};
use tokio::sync::mpsc::Sender;

pub(super) struct Sentences {
    gate: Option<ChannelTurnHooks>,
    buffer: String,
    spoken: bool,
}

impl Sentences {
    pub(super) fn new(gate: Option<ChannelTurnHooks>) -> Self {
        Self {
            gate,
            buffer: String::new(),
            spoken: false,
        }
    }

    pub(super) async fn send(
        &mut self,
        mut listeners: Vec<Sender<String>>,
        text: &str,
        end: bool,
    ) -> Vec<Sender<String>> {
        let Some(hooks) = &self.gate else {
            return send_piece(listeners, text).await;
        };
        self.buffer.push_str(text);
        while !listeners.is_empty() {
            let Some(n) = boundary(&self.buffer, end) else {
                break;
            };
            let sentence = self.buffer.drain(..n).collect::<String>();
            if sentence.trim().is_empty() {
                continue;
            }
            let decision = hooks
                .decide(TtsText::<true>(sentence.trim().to_owned()))
                .await;
            if decision.blocked.is_some() || decision.payload.0.trim().is_empty() {
                continue;
            }
            let mut piece = decision.payload.0;
            if self.spoken {
                piece.insert(0, ' ');
            }
            self.spoken = true;
            listeners = send_piece(listeners, &piece).await;
        }
        listeners
    }
}

fn boundary(text: &str, end: bool) -> Option<usize> {
    for (i, c) in text.char_indices() {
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
    fn a_decimal_point_across_deltas_does_not_end_the_sentence() {
        assert_eq!(boundary("It is 4.", false), None);
        assert_eq!(boundary("It is 4.5. Next", false), Some(10));
        assert_eq!(boundary("Done", true), Some(4));
    }
}
