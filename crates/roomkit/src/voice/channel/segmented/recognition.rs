//! Run one recognition stream per locally detected utterance (RFC §12.2).
use super::{FinalAudio, StreamingUtterance, Utterance};
use crate::voice::pipeline::backchannel::SpeechWindow;
use crate::{
    ChannelError,
    voice::{AudioChunk, SttAudio, SttProvider, TranscriptionResult, pipeline::Recognition},
};
use futures_util::{StreamExt, TryStreamExt, stream};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

pub(super) async fn transcribe(
    stt: &dyn SttProvider,
    segment: super::Segment,
    tx: &mpsc::Sender<Recognition>,
    semantic_enabled: bool,
    bound: &super::Bound,
) -> Result<(), ChannelError> {
    tx.send(Recognition::SegmentStarted(
        Arc::clone(&segment.window),
        true,
    ))
    .await?;
    let language = bound.language.current();
    let (FinalAudio { frame, speaker }, streamed) = match segment.audio {
        Utterance::Stream(stream) => {
            let Some(result) =
                streaming_result(stt, stream, tx, &segment.window, language.as_deref()).await
            else {
                return Ok(());
            };
            result
        }
        Utterance::Batch(frame) => (frame, None),
    };
    let mut words = if let Some(words) = streamed {
        words
    } else {
        let batch = stt.transcribe(SttAudio::Frame(frame.clone()), language.as_deref());
        if semantic_enabled && !stt.requires_stream_end() {
            // A stalled fallback must release a pending turn after the streaming grace period.
            tokio::time::timeout(Duration::from_secs(5), batch)
                .await
                .map_err(|_| "utterance transcription timed out")??
        } else {
            batch.await?
        }
    };
    if bound.pipeline_speakers {
        crate::voice::pipeline::PipelineSpeaker::mark(speaker, &mut words);
    }
    words.is_speech_end = true;
    words.is_final = true;
    words.is_speech_start = false;
    bound.language.observe(&bound.session.id, &words);
    tx.send(Recognition::LocalFinal(words, Some(frame)))
        .await
        .map_err(|_| "voice route stopped")?;
    Ok(())
}

async fn streaming_result(
    stt: &dyn SttProvider,
    segment: StreamingUtterance,
    tx: &mpsc::Sender<Recognition>,
    window: &SpeechWindow,
    language: Option<&str>,
) -> Option<(FinalAudio, Option<TranscriptionResult>)> {
    let StreamingUtterance {
        audio,
        mut completed,
    } = segment;
    if stt.requires_stream_end() {
        let previews = preview_only(stt, audio, tx, window, language);
        tokio::pin!(previews);
        let (frame, _) = tokio::select! {
            end = &mut completed => {
                let cut = end.ok()?;
                // A normal VAD cut drains the in-flight decode. Cancelling the
                // session or rejecting the segment drops the preview future.
                previews.await;
                cut
            }
            () = &mut previews => completed.await.ok()?,
        };
        return Some((frame, None));
    }
    let stream = collect(stt, audio, tx, window, language);
    tokio::pin!(stream);
    tokio::select! {
        end = &mut completed => {
            let (frame, usable) = end.ok()?;
            let words = if usable {
                tokio::time::timeout(Duration::from_secs(5), stream).await.ok().flatten()
            } else { None };
            Some((frame, words))
        }
        result = &mut stream => {
            let (frame, usable) = completed.await.ok()?;
            Some((frame,result.filter(|_| usable)))
        }
    }
}

// A clean EOF would ask the adapter to recognize the accumulated prefix.
// Interrupt its input instead. Only the VAD frame is authoritative.
async fn preview_only(
    stt: &dyn SttProvider,
    audio: mpsc::Receiver<AudioChunk>,
    tx: &mpsc::Sender<Recognition>,
    window: &SpeechWindow,
    language: Option<&str>,
) {
    let input = stream::unfold(audio, |mut rx| async move {
        let mut chunk = rx.recv().await?;
        if window.finished() {
            return None;
        }
        chunk.is_final = false;
        Some((Ok(chunk), rx))
    })
    .chain(stream::once(async {
        Err("VAD stopped STT previews".into())
    }));
    let mut results = stt.transcribe_stream(input.boxed(), language);
    while let Ok(Some(mut words)) = results.try_next().await {
        if window.finished() || words.text.trim().is_empty() {
            continue;
        }
        words.is_final = false;
        words.is_speech_start = false;
        words.is_speech_end = false;
        if tx.send(Recognition::Words(words)).await.is_err() {
            return;
        }
    }
}

async fn collect(
    stt: &dyn SttProvider,
    mut audio: mpsc::Receiver<AudioChunk>,
    tx: &mpsc::Sender<Recognition>,
    window: &SpeechWindow,
    language: Option<&str>,
) -> Option<TranscriptionResult> {
    let chunks = stream::unfold(&mut audio, |rx| async move {
        rx.recv().await.map(|c| (Ok(c), rx))
    });
    let mut results = stt.transcribe_stream(chunks.boxed(), language);
    let mut stable = Vec::new();
    let mut partial = None;
    while let Some(mut words) = results.try_next().await.ok()? {
        if words.text.trim().is_empty() {
            if words.is_final && !words.is_speech_start {
                // A native blank final withdraws the last preview.
                partial = None;
            }
            continue;
        }
        let stable_words = words.is_final || words.is_speech_end;
        words.is_speech_start = false;
        words.is_speech_end = false;
        let observation = if stable_words {
            words.is_final = true;
            stable.push(words.clone());
            partial = None;
            // Once capture ends, these words belong to the combined final. Sending
            // them as provisional evidence would ask the detector for two verdicts.
            if window.finished() {
                continue;
            }
            Recognition::StableEvidence(words)
        } else {
            partial = Some(words.clone());
            Recognition::Words(words)
        };
        tx.send(observation).await.ok()?;
    }
    drop(results);
    if !audio.is_closed() || !audio.is_empty() {
        return None; // Early provider EOF leaves the full segment for batch STT.
    }
    if let Some(words) = partial {
        stable.push(words);
    }
    (!stable.is_empty()).then(|| crate::voice::pipeline::complete(stable))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::voice::VoiceFuture;
    use futures_util::stream::BoxStream;

    struct Recognizer {
        requires_end: bool,
        sends_empty_final: bool,
    }

    impl SttProvider for Recognizer {
        fn requires_stream_end(&self) -> bool {
            self.requires_end
        }

        fn transcribe<'a>(
            &'a self,
            _: SttAudio,
            _: Option<&'a str>,
        ) -> VoiceFuture<'a, TranscriptionResult> {
            Box::pin(async { Err("unexpected batch pass".into()) })
        }

        fn transcribe_stream<'a>(
            &'a self,
            _: BoxStream<'a, Result<AudioChunk, ChannelError>>,
            _: Option<&'a str>,
        ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
            let mut results = vec![Ok(TranscriptionResult {
                is_final: false,
                ..TranscriptionResult::new("preview")
            })];
            if self.sends_empty_final {
                results.push(Ok(TranscriptionResult::new("")));
            }
            stream::iter(results).boxed()
        }
    }

    #[tokio::test]
    async fn a_native_blank_final_retracts_the_preview() {
        for (sends_empty_final, expected) in [(true, None), (false, Some("preview"))] {
            let stt = Recognizer {
                requires_end: false,
                sends_empty_final,
            };
            let (sender, audio) = mpsc::channel(1);
            drop(sender);
            let (tx, mut events) = mpsc::channel(2);
            let result = collect(&stt, audio, &tx, &SpeechWindow::new(None), None).await;
            assert!(matches!(events.recv().await, Some(Recognition::Words(_))));
            assert_eq!(result.as_ref().map(|r| r.text.as_str()), expected);
        }
    }

    #[tokio::test]
    async fn adapted_results_do_not_supply_the_confirmed_words() {
        for sends_empty_final in [true, false] {
            let stt = Recognizer {
                requires_end: true,
                sends_empty_final,
            };
            let (sender, audio) = mpsc::channel(1);
            drop(sender);
            let (tx, mut events) = mpsc::channel(2);
            let (end, completed) = tokio::sync::oneshot::channel();
            let frame = crate::voice::AudioFrame::new(
                bytes::Bytes::from_static(&[0, 0]),
                crate::voice::AudioFrameOptions::default(),
            )
            .unwrap();
            assert!(
                end.send((
                    FinalAudio {
                        frame: frame.clone(),
                        speaker: None
                    },
                    true
                ))
                .is_ok()
            );
            let (cut, words) = streaming_result(
                &stt,
                StreamingUtterance { audio, completed },
                &tx,
                &SpeechWindow::new(None),
                None,
            )
            .await
            .unwrap();
            assert_eq!(cut.frame.data, frame.data);
            assert!(words.is_none());
            assert!(matches!(events.recv().await, Some(Recognition::Words(_))));
        }
    }
}
