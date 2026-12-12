//! Feed a sentence at a time to providers that accept complete text only.
//! A single interruptible transport write spans the whole answer.
use super::{Bound, VoiceChannel, delivery::send, lock};
use crate::{
    ChannelError, ConversationStore,
    model::RoomEvent,
    voice::{TtsProvider, VoiceBackend},
};
use futures_util::{StreamExt, stream};
use tokio::sync::mpsc;

pub(super) struct SentenceSynthesis<'a, S: ConversationStore> {
    pub(super) channel: &'a VoiceChannel<S>,
    pub(super) bound: &'a Bound,
    pub(super) tts: &'a dyn TtsProvider,
    pub(super) backend: &'a dyn VoiceBackend,
    pub(super) voice: Option<&'a str>,
    pub(super) event: &'a RoomEvent,
}
impl<S: ConversationStore> SentenceSynthesis<'_, S> {
    pub(super) async fn speak(
        self,
        mut buffer: String,
        mut text: mpsc::Receiver<String>,
        context: Option<crate::voice::TtsContext>,
        gate: Option<super::unheard::FirstAudio<'_>>,
    ) -> Result<(), ChannelError> {
        let Self {
            channel,
            bound,
            tts,
            backend,
            voice,
            event,
        } = self;
        let (pcm, rx) = mpsc::channel(2);
        let chunks = stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
        .boxed();
        let synthesize = async move {
            let mut end = false;
            loop {
                let part = if let Some(n) = boundary(&buffer, end) {
                    buffer.drain(..n).collect::<String>()
                } else if end {
                    break;
                } else {
                    if let Some(piece) = text.recv().await {
                        buffer.push_str(&piece);
                    } else {
                        end = true;
                    }
                    continue;
                };
                if part.trim().is_empty() {
                    continue;
                }
                let Some(sentence) = channel.before_tts(event, part.trim()).await else {
                    continue;
                };
                {
                    let mut playing = lock(&bound.playing);
                    if !playing.words.is_empty() {
                        playing.words.push(' ');
                    }
                    playing.words.push_str(&sentence);
                }
                let mut audio = tts.synthesize_stream(&sentence, voice, context.as_ref());
                while let Some(chunk) = audio.next().await {
                    if pcm.send(chunk).await.is_err() {
                        return;
                    }
                }
            }
        };
        let output = send(bound, backend, chunks, gate);
        tokio::pin!(output);
        tokio::select! {
            biased;
            result=&mut output=>result,
            ()=synthesize=>output.await,
        }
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
