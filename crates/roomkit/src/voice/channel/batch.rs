//! Caller-delimited transcription after capture processing (RFC §12.3.8).
use super::{Bound, VoiceChannel, VoiceChannelOptions, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    voice::{
        AudioFrame, AudioFrameOptions, SttAudio, TranscriptionResult, VoiceSession,
        pipeline::CompletedTurn,
    },
};
use bytes::BytesMut;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Settings for an explicit flush of the session's batch STT buffer.
#[derive(Clone, Copy, Debug, Default)]
pub struct FlushSttOptions {
    /// Run speech-end and transcription hooks and deliver the result to the room.
    pub route: bool,
}

const MAX_BYTES: usize = 10 * 1024 * 1024;

pub(super) fn validate(options: &VoiceChannelOptions) -> Result<(), ChannelError> {
    if !options.batch_mode {
        return Ok(());
    }
    let stt = options
        .stt
        .as_ref()
        .ok_or("batch_mode requires an STT provider")?;
    if stt.supports_diarization() || options.pipeline_speakers {
        return Err("batch_mode cannot attribute a batch to a speaker".into());
    }
    if options.pipeline.as_ref().is_some_and(|p| p.vad.is_some()) {
        return Err("batch_mode is incompatible with VAD".into());
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Buffer {
    data: BytesMut,
    format: Option<AudioFrameOptions>,
}

impl Buffer {
    fn append(&mut self, frame: &AudioFrame, session: &str) {
        if frame.data.len() > MAX_BYTES - self.data.len() {
            tracing::warn!(session, "batch STT buffer full, dropping frame");
            return;
        }
        let format = self.format.get_or_insert_with(|| AudioFrameOptions {
            sample_rate: frame.sample_rate,
            channels: frame.channels,
            sample_width: frame.sample_width,
            ..Default::default()
        });
        if (frame.sample_rate, frame.channels, frame.sample_width)
            != (format.sample_rate, format.channels, format.sample_width)
        {
            tracing::warn!(session, "batch STT format changed, dropping frame");
            return;
        }
        self.data.extend_from_slice(&frame.data);
    }

    fn take(&mut self) -> Result<Option<AudioFrame>, ChannelError> {
        let batch = std::mem::take(self);
        batch
            .format
            .map(|format| Ok(AudioFrame::new(batch.data.freeze(), format)?))
            .transpose()
    }
}

pub(super) async fn capture<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    mut input: mpsc::Receiver<super::capture::Input>,
    buffer: &Mutex<Buffer>,
) -> Result<(), ChannelError> {
    while let Some(input) = input.recv().await {
        if !input.chunk.data.is_empty() {
            let frame = super::capture::frame(kit, bound, &input).await?;
            let frame = super::diarization::analyze(kit, bound, frame, None).await?;
            if !frame.data.is_empty() {
                let mut buffer = lock(buffer);
                if !*bound.stopped.borrow() {
                    buffer.append(&frame, &bound.session.id);
                }
            }
        }
        if let Some(done) = input.buffered {
            let _ = done.send(());
        }
    }
    Ok(())
}

impl<S: ConversationStore> VoiceChannel<S> {
    fn batch_binding(&self, session: &VoiceSession) -> Option<Arc<Bound>> {
        lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session) && !*b.stopped.borrow())
            .cloned()
    }

    /// Bytes of processed microphone audio awaiting a batch flush in this session.
    pub fn stt_buffer_size(&self, session: &VoiceSession) -> usize {
        self.batch_binding(session)
            .and_then(|b| b.batch.as_ref().map(|v| lock(v).data.len()))
            .unwrap_or(0)
    }

    /// Discard the pending batch and return the number of bytes removed.
    ///
    /// # Errors
    /// The channel is not configured for batch recognition.
    pub fn clear_stt_buffer(&self, session: &VoiceSession) -> Result<usize, ChannelError> {
        if !self.0.options.batch_mode {
            return Err("clear_stt_buffer requires batch_mode".into());
        }
        Ok(self
            .batch_binding(session)
            .and_then(|b| {
                b.batch
                    .as_ref()
                    .map(|v| std::mem::take(&mut *lock(v)).data.len())
            })
            .unwrap_or(0))
    }

    /// Recognize one snapshot of the buffered audio. Set `route` to true to send
    /// its transcript through the room hooks and inbound path. An empty batch
    /// returns an empty final result without calling the recognizer.
    ///
    /// # Errors
    /// The channel is not in batch mode, or transcription or room delivery failed.
    pub async fn flush_stt(
        &self,
        session: &VoiceSession,
        options: FlushSttOptions,
    ) -> Result<TranscriptionResult, ChannelError> {
        if !self.0.options.batch_mode {
            return Err("flush_stt requires batch_mode".into());
        }
        let Some(bound) = self.batch_binding(session) else {
            return Ok(TranscriptionResult::new(""));
        };
        let Some(frame) = bound
            .batch
            .as_ref()
            .map(|v| lock(v).take())
            .transpose()?
            .flatten()
        else {
            return Ok(TranscriptionResult::new(""));
        };
        let stt = self
            .0
            .options
            .stt
            .as_ref()
            .ok_or("batch_mode requires an STT provider")?;
        let language = bound.language.current();
        let words = stt
            .transcribe(SttAudio::Frame(frame), language.as_deref())
            .await?;
        bound.language.observe(&bound.session.id, &words);
        if options.route
            && !words.text.trim().is_empty()
            && let Some(kit) = self.0.kit.get()
        {
            let mut stopped = bound.stopped.subscribe();
            tokio::select! {
                biased;
                _ = stopped.wait_for(|stopped| *stopped) => {}
                result = route_words(kit, &bound, &words) => result?,
            }
        }
        Ok(words)
    }
}

async fn route_words<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Bound,
    words: &TranscriptionResult,
) -> Result<(), ChannelError> {
    super::input::boundary_hook::<S, false>(kit, bound).await;
    if let Some(kit) = kit.upgrade() {
        let turn = CompletedTurn {
            words: TranscriptionResult {
                language: words.language.clone(),
                ..TranscriptionResult::new(&words.text)
            },
            epoch: None,
            attribution: None,
            audio: None,
        };
        if let Some((_, delivery, _)) = super::input::submit(&kit, bound, turn).await? {
            super::input::wait(&delivery).await?;
        }
    }
    Ok(())
}
