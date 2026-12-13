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
    if bound.media.bridge.is_some() || bound.filters_audio() && bound.diarization.is_none() {
        let (out, rx) = mpsc::channel(if bound.media.bridge.is_some() { 500 } else { 2 });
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
    // Late media taps can be attached after this stream bypassed the DSP relay.
    if !input.chunk.data.is_empty()
        && !bound.filters_audio()
        && bound.diarization.is_none()
        && bound.media.bridge.is_none()
        && (bound.media.observes() || bound.room_audio.get().is_some())
    {
        super::super::capture::frame(kit, bound, &input).await?;
    }
    if input.chunk.data.is_empty() || bound.diarization.is_none() {
        return Ok((input.chunk, None));
    }
    let frame = if bound.media.bridge.is_some() {
        input.normalized.ok_or("missing processed bridge frame")?
    } else {
        super::super::capture::frame(kit, bound, &input).await?
    };
    let mut chunk = input.chunk;
    let frame = super::super::diarization::analyze(kit, bound, frame, None).await?;
    chunk.data = frame.data.clone();
    Ok((chunk, Some(frame)))
}
mod pacing;

async fn stage_block<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    block: pacing::Block,
) -> Result<pacing::Block<(AudioChunk, Option<AudioFrame>)>, ChannelError> {
    match block {
        pacing::Block::Captured(input) => {
            stage(kit, bound, input).await.map(pacing::Block::Captured)
        }
        pacing::Block::Silence(chunk) => Ok(pacing::Block::Silence(chunk)),
    }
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
    let clock = kit.upgrade().ok_or("voice kit closed")?.inner.sends.clock();
    let mut source = pacing::Source::new(&mut audio);
    let keep = stt.keeps_stream_across_turns() || stt.supports_diarization();
    while let Some(first) = source.first().await {
        let current = Mutex::new(None::<Arc<SpeechWindow>>);
        let energy = Mutex::new(Energy::default());
        // A provider can return a transcript before it polls the input.
        // Apply the first frame's speaker observations before opening it.
        let first = stage(kit, bound, first).await?;
        let mut end = tokio::sync::watch::channel(false);
        let queue = pacing::Cycle::new(
            &mut source,
            &first.0,
            keep.then_some(clock.as_ref()),
            &mut end.1,
        );
        let input = stream::once(async { Ok::<_, ChannelError>(pacing::Block::Captured(first)) })
            .chain(stream::unfold(queue, |mut queue| async move {
                let item = stage_block(kit, bound, queue.next().await?).await;
                Some((item, queue))
            }));
        let input = input.then(|block| async {
            // Keep the recognizer's clock moving during a capture stall without
            // counting generated silence toward a caller interruption.
            let (chunk, frame) = match block? {
                pacing::Block::Silence(chunk) => return Ok(chunk),
                pacing::Block::Captured(frame) => frame,
            };
            measure(&current, &energy, wait, bound, &chunk, &tx).await?;
            if let (Some(stage), Some(frame)) = (&bound.diarization, frame) {
                stage.delivered(&frame, false)?;
            }
            Ok(chunk)
        });
        let mut changes = bound.language.subscribe();
        let language = changes.borrow_and_update().clone();
        let mut results = stt.transcribe_stream(input.boxed(), language.as_deref());
        while let Some(item) = tokio::select! {
            biased;
            _=changes.changed()=>None,
            item=results.next()=>item,
        } {
            let result = match item {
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
            if result.is_final {
                bound.language.observe(&bound.session.id, &result);
            }
            if result.is_final && !result.text.trim().is_empty() {
                consecutive_failures = 0;
            }
            if wait.is_some() {
                start_window(bound, &result, &current, &tx).await?;
            }
            let (boundary, words) = classify(
                kit,
                bound,
                &tx,
                semantic_enabled,
                stt.supports_speech_end(),
                result,
            )
            .await?;
            if tx.send(words).await.is_err() {
                return Ok(());
            }
            if boundary {
                *lock(&energy) = Energy::default();
            }
            if boundary && let Some(window) = lock(&current).take() {
                window.finish();
            }
            if boundary && !keep {
                // Let the provider finish the cycle and return trailing results.
                end.0.send_replace(true);
            }
        }
        if tx.send(Recognition::StreamEnded).await.is_err() {
            return Ok(());
        }
    }
    last_failure.map_or(Ok(()), Err)
}

async fn start_window(
    bound: &Bound,
    result: &TranscriptionResult,
    current: &Mutex<Option<Arc<SpeechWindow>>>,
    tx: &mpsc::Sender<Recognition>,
) -> Result<(), ChannelError> {
    if result.is_speech_start || (!result.text.trim().is_empty() && lock(current).is_none()) {
        let window = bound.begin_speech(bound.session.playback.id());
        *lock(current) = Some(Arc::clone(&window));
        tx.send(Recognition::SegmentStarted(window, false)).await?;
    }
    Ok(())
}

async fn classify<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    tx: &mpsc::Sender<Recognition>,
    semantic_enabled: bool,
    explicit_end: bool,
    mut result: TranscriptionResult,
) -> Result<(bool, Recognition), ChannelError> {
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
    if !explicit_end && final_words {
        result.is_speech_end = true;
    }
    let boundary = result.is_speech_end;
    if boundary {
        boundary_hook::<S, false>(kit, bound).await;
    }
    let words = if boundary && bound.pipeline_speakers {
        Recognition::PipelineBoundary(result, bound.diarization.as_ref().and_then(|s| s.take()))
    } else {
        Recognition::Words(result)
    };
    Ok((boundary, words))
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
    energy: &Mutex<Energy>,
    wait: Option<Duration>,
    bound: &Bound,
    chunk: &AudioChunk,
    tx: &mpsc::Sender<Recognition>,
) -> Result<(), ChannelError> {
    let window = wait.and_then(|limit| lock(current).clone().map(|w| (w, limit)));
    // An explicit onset or transcript already has a speech window and its own verdict.
    if window.is_none() && bound.playback_history.measures_energy() {
        let loud = lock(energy).observe(bound, chunk);
        if let Some((id, duration)) = loud {
            tx.send(Recognition::LoudAudio(id, duration)).await?;
        }
    }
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

// Without a local VAD the channel can still yield the floor to
// sustained loud PCM. A stalled recognizer is never evidence of speech.
#[derive(Default)]
struct Energy {
    playback: Option<u64>,
    frames: usize,
    micros: u64,
}

impl Energy {
    fn observe(&mut self, bound: &Bound, chunk: &AudioChunk) -> Option<(u64, Duration)> {
        let id = bound.session.playback.id();
        let active = id.is_some() && loud(chunk);
        if id != self.playback || !active {
            *self = Self {
                playback: id,
                ..Self::default()
            };
            if !active {
                return None;
            }
        }
        self.frames = self.frames.saturating_add(1);
        self.micros = self.micros.saturating_add(
            chunk.data.len() as u64 * 500_000
                / (u64::from(chunk.sample_rate) * u64::from(chunk.channels)),
        );
        id.filter(|_| self.frames >= 5)
            .map(|id| (id, Duration::from_micros(self.micros)))
    }
}

fn loud(chunk: &AudioChunk) -> bool {
    if chunk.format != "pcm_s16le"
        || chunk.data.is_empty()
        || chunk.sample_rate == 0
        || chunk.channels == 0
    {
        return false;
    }
    let energy = chunk
        .data
        .as_chunks::<2>()
        .0
        .iter()
        .map(|v| f64::from(i16::from_le_bytes(*v)).powi(2))
        .sum::<f64>();
    energy > 200.0 * 200.0 * f64::from(u32::try_from(chunk.data.len() / 2).unwrap_or(u32::MAX))
}
