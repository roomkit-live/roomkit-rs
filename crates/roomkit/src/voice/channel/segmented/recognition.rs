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
        if semantic_enabled {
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
