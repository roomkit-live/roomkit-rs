//! Session and lane capture, including notification before the audio filters.
use super::{
    AudioFrame, AudioPipeline, ChannelError, DtmfCallback, InboundResult, RecordingMode, Stream,
    VoiceSession,
};
use crate::voice::pipeline::{
    capture_stages::CaptureStages,
    dtmf::{DtmfEvent, ObservedTone},
    echo::EchoCapture,
    vad,
};
use std::sync::{Arc, Mutex, PoisonError};

type Receipt = Arc<Mutex<Option<Result<InboundResult, ChannelError>>>>;

enum SessionInput {
    Processed(InboundResult),
    Tone(ObservedTone, Vec<Arc<DtmfCallback>>, Receipt),
}

pub(super) struct PendingFrame {
    frame: AudioFrame,
    receipt: Receipt,
}
impl AudioPipeline {
    /// Process a lane's frame and return the final audio and VAD observation.
    ///
    /// # Errors
    /// The pipeline is closed, an audio frame is invalid, or a detector fails.
    pub fn process_inbound_stream(
        &self,
        stream: &str,
        frame: &AudioFrame,
    ) -> Result<InboundResult, ChannelError> {
        self.streams.with(stream, |slot, _| {
            let state = slot.get_or_insert_with(Stream::default);
            let (frame, _) = self.prepare_input(state, stream, frame)?;
            self.finish_input(state, stream, frame)
        })
    }

    /// Working capture rate for decoded input at `transport_rate`.
    pub fn inbound_sample_rate(&self, transport_rate: u32) -> u32 {
        self.config
            .contract
            .as_ref()
            .map_or(transport_rate, |contract| {
                contract.internal_format.sample_rate
            })
    }

    /// Process a session frame through the inbound stages.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
    pub fn process_frame(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        self.process_inbound(session, frame)
    }

    /// Submit one captured frame from a standalone session.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
    pub fn process_inbound(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        let step = self.streams.with(&session.id, |slot, ended| {
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&session.id)
                .is_some()
            {
                return Ok(None);
            }
            let state = slot.get_or_insert_with(Stream::default);
            let step = self.session_input(state, &session.id, frame)?;
            Ok(Some((Arc::clone(&state.ended), step)))
        })?;
        let Some((ended, step)) = step else {
            return Ok(());
        };
        let result = match step {
            SessionInput::Processed(result) => Some(result),
            SessionInput::Tone(tone, callbacks, receipt) => {
                self.notify_tone(session, &tone, &callbacks, &receipt)?
            }
        };
        if let Some(result) = result {
            self.processed_callbacks
                .notify(session, &result.frame, &ended);
        }
        Ok(())
    }

    fn session_input(
        &self,
        state: &mut Stream,
        stream: &str,
        input: &AudioFrame,
    ) -> Result<SessionInput, ChannelError> {
        let (frame, tone) = self.prepare_input(state, stream, input)?;
        if let Some(tone) = tone {
            let callbacks = self
                .dtmf_callbacks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if !callbacks.is_empty() {
                let receipt = Receipt::default();
                state.pending_input = Some(PendingFrame {
                    frame,
                    receipt: Arc::clone(&receipt),
                });
                return Ok(SessionInput::Tone(tone, callbacks, receipt));
            }
        }
        self.finish_input(state, stream, frame)
            .map(SessionInput::Processed)
    }

    fn notify_tone(
        &self,
        session: &VoiceSession,
        tone: &ObservedTone,
        callbacks: &[Arc<DtmfCallback>],
        receipt: &Receipt,
    ) -> Result<Option<InboundResult>, ChannelError> {
        for callback in callbacks {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                callback(session, &tone.event);
            }))
            .is_err()
            {
                tracing::warn!("DTMF callback panicked");
            }
        }
        // A listener can close, release or re-enter this stream. Only resume our
        // own frame. A later caller on the same stream finishes it before its own.
        drop(self.streams.with(&session.id, |slot, _| {
            if let Some(state) = slot
                && state
                    .pending_input
                    .as_ref()
                    .is_some_and(|p| Arc::ptr_eq(&p.receipt, receipt))
            {
                self.flush_pending(state, &session.id);
            }
            Ok(())
        }));
        receipt
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .transpose()
    }

    /// Observe raw keypad events for session input. Lane-only processing has no session to report.
    pub fn on_dtmf(&self, callback: impl Fn(&VoiceSession, &DtmfEvent) + Send + Sync + 'static) {
        self.dtmf_callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(callback));
    }

    fn flush_pending(&self, state: &mut Stream, stream: &str) {
        if let Some(pending) = state.pending_input.take() {
            let result = self.finish_input(state, stream, pending.frame);
            *pending
                .receipt
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(result);
        }
    }

    fn prepare_input(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: &AudioFrame,
    ) -> Result<(AudioFrame, Option<ObservedTone>), ChannelError> {
        self.flush_pending(state, stream);
        frame.validate()?;
        self.ensure_echo(state, stream);
        let capture = state.capture.get_or_insert_with(|| {
            CaptureStages::new(
                Some(&self.config),
                self.options.backend_capabilities,
                stream,
                state.echo.clone().map(|e| -> Arc<dyn EchoCapture> { e }),
            )
        });
        let mut frame = if self.config.contract.is_some() {
            capture.normalize(frame.clone())?
        } else {
            frame.clone()
        };
        if let (Some(handle), Some(recorder), Some(settings)) = (
            &state.recorder,
            &self.config.recorder,
            &self.config.recording_config,
        ) && settings.mode != RecordingMode::OutboundOnly
            && let Err(error) = recorder.tap_inbound(handle, &frame)
        {
            tracing::warn!(%error,"recording standalone pipeline input");
        }
        let tone = capture.detect(stream, &mut frame)?;
        Ok((frame, tone))
    }

    fn finish_input(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: AudioFrame,
    ) -> Result<InboundResult, ChannelError> {
        let capture = state.capture.as_mut().ok_or("capture stream has ended")?;
        let mut frame = capture.process(stream, frame);
        let vad_event = self
            .config
            .vad
            .as_ref()
            .map(|vad| vad.process(&frame, stream))
            .transpose()?
            .flatten();
        vad::annotate(&mut frame, &mut state.speaking, vad_event.as_ref());
        if let Some(provider) = &self.config.diarization
            && let Some(label) = provider.process(&frame, stream)?
        {
            frame.metadata.insert(
                "diarization".into(),
                serde_json::json!({"speaker_id":label.speaker_id,"confidence":label.confidence}),
            );
        }
        Ok(InboundResult { frame, vad_event })
    }
}
