//! Run one recognition stream per locally detected utterance (RFC §12.2).
use super::{StreamingUtterance, Utterance};
use crate::{
    ChannelError,
    voice::{
        AudioChunk, AudioFrame, SttAudio, SttProvider, TranscriptionResult, pipeline::Recognition,
    },
};
use futures_util::{StreamExt, TryStreamExt, stream};
use std::time::Duration;
use tokio::sync::mpsc;

pub(super) async fn transcribe(
    stt: &dyn SttProvider,
    segment: Utterance,
    tx: &mpsc::Sender<Recognition>,
) -> Result<(), ChannelError> {
    let (frame, streamed) = match segment {
        Utterance::Stream(stream) => {
            let Some(result) = streaming_result(stt, stream, tx).await else {
                return Ok(());
            };
            result
        }
        Utterance::Batch(frame) => (frame, None),
    };
    let mut words = match streamed {
        Some(words) => words,
        None => stt.transcribe(SttAudio::Frame(frame), None).await?,
    };
    words.is_speech_end = true;
    words.is_final = true;
    words.is_speech_start = false;
    tx.send(Recognition::Words(words))
        .await
        .map_err(|_| "voice route stopped")?;
    Ok(())
}

async fn streaming_result(
    stt: &dyn SttProvider,
    segment: StreamingUtterance,
    tx: &mpsc::Sender<Recognition>,
) -> Option<(AudioFrame, Option<TranscriptionResult>)> {
    let StreamingUtterance {
        audio,
        mut completed,
    } = segment;
    let stream = collect(stt, audio, tx);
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
) -> Option<TranscriptionResult> {
    let chunks = stream::unfold(&mut audio, |rx| async move {
        rx.recv().await.map(|c| (Ok(c), rx))
    });
    let mut results = stt.transcribe_stream(chunks.boxed(), None);
    let mut stable = Vec::new();
    let mut partial = None;
    while let Some(mut words) = results.try_next().await.ok()? {
        if words.text.trim().is_empty() {
            continue;
        }
        if words.is_final || words.is_speech_end {
            stable.push(words.clone());
            partial = None;
        } else {
            partial = Some(words.clone());
        }
        // A remote boundary cannot commit a local turn. Only actual interim
        // hypotheses fire the partial-transcription hook.
        if !words.is_final && !words.is_speech_end {
            words.is_speech_start = false;
            tx.send(Recognition::Words(words)).await.ok()?;
        }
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
