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
use std::sync::{Arc, PoisonError, atomic::AtomicBool};

enum SessionInput {
    Done,
    Processed(InboundResult),
    Tone(ObservedTone, Vec<Arc<DtmfCallback>>, AudioFrame),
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
        self.with_stream(stream, |slot, _| {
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
    /// Audio processing failed, or an off-runtime callback needs a shared session.
    pub fn process_inbound(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        self.submit(session, None, frame)
    }

    /// Submit a frame from a DSP worker. A session runtime receives callbacks in
    /// stream order, and the shared session may outlive this call. Without a
    /// runtime the callbacks run directly on the submitting thread.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
    pub fn process_inbound_from_worker(
        &self,
        session: &Arc<VoiceSession>,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        self.submit(session, Some(session), frame)
    }

    fn submit(
        &self,
        session: &VoiceSession,
        owner: Option<&Arc<VoiceSession>>,
        frame: &AudioFrame,
    ) -> Result<(), ChannelError> {
        let step = self.with_stream(&session.id, |slot, ended| {
            let mut admission = ended.lock().unwrap_or_else(PoisonError::into_inner);
            if admission.get(&session.id).is_some() {
                return Ok(None);
            }
            let state = slot.get_or_insert_with(Stream::default);
            admission.observe(&session.id, &state.ended);
            drop(admission);
            if let Some(owner) = owner {
                state.session = Arc::downgrade(owner);
            }
            let step = self.session_input(state, session, frame, owner.is_some())?;
            Ok(Some((Arc::clone(&state.ended), step)))
        })?;
        let Some((ended, step)) = step else {
            return Ok(());
        };
        let result = match step {
            SessionInput::Done => None,
            SessionInput::Processed(result) => Some(result),
            SessionInput::Tone(tone, callbacks, frame) => {
                self.notify_tone(session, &tone, &callbacks, frame, &ended)?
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
        session: &VoiceSession,
        input: &AudioFrame,
        from_worker: bool,
    ) -> Result<SessionInput, ChannelError> {
        let tone_listeners = self
            .dtmf_callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let has_frames = !self.processed_callbacks.is_empty();
        let worker = if has_frames || !tone_listeners.is_empty() {
            super::dispatch::Worker::for_frame(
                state,
                session,
                self.callback_home.as_ref(),
                from_worker,
            )?
        } else {
            None
        };
        let (frame, tone) = self.prepare_input(state, &session.id, input)?;
        if let Some(tone) = tone
            && !tone_listeners.is_empty()
        {
            let Some(worker) = &worker else {
                return Ok(SessionInput::Tone(tone, tone_listeners, frame));
            };
            worker.send(move |s| Self::call_tone_listeners(s, &tone, &tone_listeners));
        }
        let result = self.finish_input(state, &session.id, frame)?;
        if !has_frames {
            return Ok(SessionInput::Done);
        }
        let Some(worker) = worker else {
            return Ok(SessionInput::Processed(result));
        };
        let listeners = Arc::clone(&self.processed_callbacks);
        let ended = Arc::clone(&state.ended);
        worker.send(move |s| listeners.notify(s, &result.frame, &ended));
        Ok(SessionInput::Done)
    }

    fn call_tone_listeners(
        session: &VoiceSession,
        tone: &ObservedTone,
        callbacks: &[Arc<DtmfCallback>],
    ) {
        for callback in callbacks {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                callback(session, &tone.event);
            }))
            .is_err()
            {
                tracing::warn!("DTMF callback panicked");
            }
        }
    }

    fn notify_tone(
        &self,
        session: &VoiceSession,
        tone: &ObservedTone,
        callbacks: &[Arc<DtmfCallback>],
        frame: AudioFrame,
        generation: &Arc<AtomicBool>,
    ) -> Result<Option<InboundResult>, ChannelError> {
        Self::call_tone_listeners(session, tone, callbacks);
        // A listener can immediately submit another frame. Let its DSP finish
        // first, then resume our frame only if its original stream still exists.
        let result = self.with_stream(&session.id, |slot, _| {
            if let Some(state) = slot
                && Arc::ptr_eq(&state.ended, generation)
            {
                return self.finish_input(state, &session.id, frame).map(Some);
            }
            Ok(None)
        });
        if generation.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(None);
        }
        result
    }

    /// Observe raw keypad events for session input. Lane-only processing has no session to report.
    pub fn on_dtmf(&self, callback: impl Fn(&VoiceSession, &DtmfEvent) + Send + Sync + 'static) {
        self.dtmf_callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(callback));
    }

    fn prepare_input(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: &AudioFrame,
    ) -> Result<(AudioFrame, Option<ObservedTone>), ChannelError> {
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
