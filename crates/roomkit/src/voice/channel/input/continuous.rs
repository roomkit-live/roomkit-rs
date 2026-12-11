//! Observe PCM progress while a continuous recognizer supplies speech boundaries.
use super::super::capture::Input;
use super::Bound;
use super::{boundary_hook, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    voice::{
        AudioChunk, AudioFrame, SttProvider, TranscriptionResult,
        pipeline::{Recognition, backchannel::SpeechWindow},
    },
};
use futures_util::{StreamExt, stream};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

pub(super) async fn listen<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    stt: Option<&dyn SttProvider>,
    bound: &Arc<Bound>,
    audio: mpsc::Receiver<Input>,
    tx: mpsc::Sender<Recognition>,
    semantic_enabled: bool,
    wait: Option<Duration>,
) -> Result<(), ChannelError> {
    let listen = |mut input: mpsc::Receiver<Input>| async move {
        if let Some(stt) = stt {
            recognize(kit, stt, bound, input, tx, semantic_enabled, wait).await
        } else {
            while let Some(chunk) = input.recv().await {
                stage(kit, bound, chunk).await?;
            }
            Ok(())
        }
    };
    if bound.filters_audio() && bound.diarization.is_none() {
        let (out, rx) = mpsc::channel(2);
        tokio::try_join!(
            super::super::capture::relay(kit, bound, audio, out),
            listen(rx)
        )?;
        Ok(())
    } else {
        listen(audio).await
    }
}
async fn stage<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    input: Input,
) -> Result<(AudioChunk, Option<AudioFrame>), ChannelError> {
    if input.chunk.data.is_empty() || bound.diarization.is_none() {
        return Ok((input.chunk, None));
    }
    let frame = super::super::capture::frame(kit, bound, &input).await?;
    let mut chunk = input.chunk;
    let frame = super::super::diarization::analyze(kit, bound, frame, None).await?;
    chunk.data = frame.data.clone();
    Ok((chunk, Some(frame)))
}
async fn recognize<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    stt: &dyn SttProvider,
    bound: &Arc<Bound>,
    mut audio: mpsc::Receiver<Input>,
    tx: mpsc::Sender<Recognition>,
    semantic_enabled: bool,
    wait: Option<Duration>,
) -> Result<(), ChannelError> {
    let mut consecutive_failures = 0_u32;
    let mut last_failure = None;
    while let Some(first) = audio.recv().await {
        let current = Mutex::new(None::<Arc<SpeechWindow>>);
        let first = stage(kit, bound, first).await?;
        let input = stream::once(async { Ok::<_, ChannelError>(first) }).chain(stream::unfold(
            &mut audio,
            |rx| async move {
                let next = rx.recv().await?;
                Some((stage(kit, bound, next).await, rx))
            },
        ));
        let input = input.then(|chunk| async {
            let (chunk, frame) = chunk?;
            measure(&current, wait, bound, &chunk, &tx).await?;
            if let (Some(stage), Some(frame)) = (&bound.diarization, frame) {
                stage.delivered(&frame, false)?;
            }
            Ok(chunk)
        });
        let mut results = stt.transcribe_stream(input.boxed(), None);
        while let Some(item) = results.next().await {
            let mut result = match item {
                Ok(words) => {
                    last_failure = None;
                    words
                }
                Err(error)
                    if stt.supports_diarization()
                        && consecutive_failures < 3
                        && !permanent_refusal(&error) =>
                {
                    // The next connection starts a new label namespace. A persistent
                    // outage must still reach the session owner.
                    consecutive_failures += 1;
                    tracing::warn!(attempt = consecutive_failures, %error, "diarizing STT stream failed");
                    tokio::time::sleep(Duration::from_millis(100 << (consecutive_failures - 1)))
                        .await;
                    last_failure = Some(error);
                    break;
                }
                Err(error) => return Err(error),
            };
            if result.is_final && !result.text.trim().is_empty() {
                consecutive_failures = 0;
            }
            if wait.is_some()
                && (result.is_speech_start
                    || (!result.text.trim().is_empty() && lock(&current).is_none()))
            {
                let window = bound.begin_speech(bound.session.playback.id());
                *lock(&current) = Some(Arc::clone(&window));
                tx.send(Recognition::SegmentStarted(window, false)).await?;
            }
            if result.is_speech_start {
                // Let a pending endpoint observe the onset before an awaited user hook.
                if semantic_enabled {
                    let mut onset = TranscriptionResult::new("");
                    onset.is_final = false;
                    onset.is_speech_start = true;
                    tx.send(Recognition::Words(onset)).await?;
                    result.is_speech_start = false;
                }
                boundary_hook::<S, true>(kit, bound).await;
            }
            if bound.pipeline_speakers {
                result.segments.clear();
            }
            let final_words = result.is_final && !result.text.trim().is_empty();
            // A continuous recognizer that defines turns by final transcripts ends one here.
            if !stt.supports_speech_end() && final_words {
                result.is_speech_end = true;
            }
            let boundary = result.is_speech_end;
            if boundary {
                boundary_hook::<S, false>(kit, bound).await;
            }
            let words = if boundary && bound.pipeline_speakers {
                Recognition::PipelineBoundary(
                    result,
                    bound.diarization.as_ref().and_then(|s| s.take()),
                )
            } else {
                Recognition::Words(result)
            };
            if tx.send(words).await.is_err() {
                return Ok(());
            }
            if boundary && let Some(window) = lock(&current).take() {
                window.finish();
            }
            if boundary && !stt.keeps_stream_across_turns() && !stt.supports_diarization() {
                break;
            }
        }
        if tx.send(Recognition::StreamEnded).await.is_err() {
            return Ok(());
        }
    }
    last_failure.map_or(Ok(()), Err)
}

// Recognizers can surface a permanent service refusal using standard I/O error kinds.
fn permanent_refusal(error: &ChannelError) -> bool {
    error.downcast_ref::<std::io::Error>().is_some_and(|e| {
        matches!(
            e.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput
        )
    })
}

async fn measure(
    current: &Mutex<Option<Arc<SpeechWindow>>>,
    wait: Option<Duration>,
    bound: &Bound,
    chunk: &AudioChunk,
    tx: &mpsc::Sender<Recognition>,
) -> Result<(), ChannelError> {
    let window = wait.and_then(|limit| lock(current).clone().map(|w| (w, limit)));
    if let Some((window, limit)) = window
        && let Some(id) = bound.session.playback.id()
        && let Some(width) = super::super::formats::sample_width(&chunk.format)
        && chunk.sample_rate > 0
        && chunk.channels > 0
    {
        let micros = chunk.data.len() as u64 * 1_000_000
            / (u64::from(chunk.sample_rate) * u64::from(chunk.channels) * u64::from(width));
        if window.advance(micros, id, limit) {
            tx.send(Recognition::SpeechDuration(window, id)).await?;
        }
    }
    Ok(())
}
