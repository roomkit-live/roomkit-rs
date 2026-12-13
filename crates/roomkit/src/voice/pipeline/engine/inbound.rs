//! Session and lane capture, including notification before the audio filters.
use super::activity::Delivery;
use super::{
    AudioFrame, AudioPipeline, ChannelError, DtmfCallback, InboundResult, RecordingMode, Stream,
    VoiceSession,
};
use crate::voice::pipeline::dtmf::{DtmfEvent, ObservedTone};
use std::sync::{Arc, PoisonError, atomic::AtomicBool};

enum SessionInput {
    Ready(Delivery),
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
        if self.preparing_here(stream) {
            return Ok(InboundResult {
                frame: frame.clone(),
                vad_event: None,
            });
        }
        self.with_stream(stream, |slot, ended| {
            let state = slot.get_or_insert_with(|| self.new_lane(stream));
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pending(stream)
            {
                return Ok(InboundResult {
                    frame: frame.clone(),
                    vad_event: None,
                });
            }
            self.capture_input(state, stream, frame, 0)
                .map(|result| result.input)
        })
    }

    /// The realtime worker hands one complete result to its async sender. A late job
    /// may neither create a new lane nor inject raw audio into a closed session.
    #[doc(hidden)]
    pub fn process_realtime_input(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
        epoch: u64,
    ) -> Result<Option<(InboundResult, Option<super::super::DiarizationResult>)>, ChannelError>
    {
        let stream = &session.id;
        self.with_stream(stream, |slot, ended| {
            let Some(state) = slot.as_mut() else {
                return Ok(None);
            };
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .rejects_input(stream)
            {
                return Ok(None);
            }
            let result = self.capture_input(state, stream, frame, epoch)?;
            Ok(Some((result.input, result.change)))
        })
    }

    fn capture_input(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: &AudioFrame,
        epoch: u64,
    ) -> Result<super::activity::ProcessedInput, ChannelError> {
        let (frame, _) = self.prepare_input(state, stream, frame, epoch)?;
        let detected = self.detect_speech(state, stream, frame)?;
        detected.tap_segment(state.taps.as_ref());
        self.finish_input(state, stream, detected)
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

    /// Submit a frame and notify listeners synchronously. For a DSP worker, use
    /// [`Self::process_inbound_from_worker`] to deliver notifications on the session runtime.
    ///
    /// # Errors
    /// Propagates errors from processing the frame.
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
        if self.preparing_here(&session.id) {
            return Ok(());
        }
        let step = self.with_stream(&session.id, |slot, ended| {
            let admission = ended.lock().unwrap_or_else(PoisonError::into_inner);
            if admission.rejects_input(&session.id) {
                return Ok(None);
            }
            drop(admission);
            let state = slot.get_or_insert_with(|| self.new_lane(&session.id));
            let mut admission = ended.lock().unwrap_or_else(PoisonError::into_inner);
            if admission.rejects_input(&session.id) {
                return Ok(None);
            }
            admission.observe(&session.id, &state.ended);
            drop(admission);
            let step = self.session_input(state, session, frame, owner)?;
            Ok(Some((Arc::clone(&state.ended), step)))
        })?;
        let Some((ended, step)) = step else {
            return Ok(());
        };
        let delivery = match step {
            SessionInput::Ready(delivery) => delivery,
            SessionInput::Tone(tone, callbacks, frame) => {
                Self::call_tone_listeners(session, &tone, &callbacks, &ended);
                self.resume(session, &ended, |state| {
                    self.session_speech(state, &session.id, frame, None)
                })?
                .unwrap_or(Delivery::Done)
            }
        };
        self.deliver(session, delivery, &ended)?;
        Ok(())
    }

    fn session_input(
        &self,
        state: &mut Stream,
        session: &VoiceSession,
        input: &AudioFrame,
        owner: Option<&Arc<VoiceSession>>,
    ) -> Result<SessionInput, ChannelError> {
        let tone_listeners = self
            .dtmf_callbacks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        // A session with no detector or listeners should never queue its PCM.
        // A queued detector event may install listeners before delivery.
        let worker = owner
            .filter(|_| {
                self.config.vad.is_some()
                    || self.config.diarization.is_some()
                    || !tone_listeners.is_empty()
                    || !self.processed_listeners.is_empty()
            })
            .and_then(|owner| {
                state
                    .dispatch
                    .worker(owner, &state.ended, self.callback_home.as_ref())
            });
        let (frame, tone) = self.prepare_input(state, &session.id, input, 0)?;
        if let Some(tone) = tone
            && !tone_listeners.is_empty()
        {
            let Some(worker) = &worker else {
                return Ok(SessionInput::Tone(tone, tone_listeners, frame));
            };
            worker
                .send(move |s, ended| Self::call_tone_listeners(s, &tone, &tone_listeners, ended));
        }
        self.session_speech(state, &session.id, frame, worker.as_ref())
            .map(SessionInput::Ready)
    }

    fn call_tone_listeners(
        session: &VoiceSession,
        tone: &ObservedTone,
        callbacks: &[Arc<DtmfCallback>],
        ended: &AtomicBool,
    ) {
        for callback in callbacks {
            if ended.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                callback(session, &tone.event);
            }))
            .is_err()
            {
                tracing::warn!("DTMF callback panicked");
            }
        }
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
        epoch: u64,
    ) -> Result<(AudioFrame, Option<ObservedTone>), ChannelError> {
        frame.validate()?;
        let recording = state.recorder.as_deref().filter(|r| r.admitted());
        let capture = state.capture.get_or_insert_with(|| {
            super::super::capture_stages::CaptureStages::new(
                Some(&self.config),
                self.options.backend_capabilities,
                stream,
                state
                    .echo
                    .clone()
                    .map(|e| -> Arc<dyn super::super::echo::EchoCapture> { e }),
                state.taps.clone(),
            )
        });
        let mut frame = if self.config.contract.is_some() {
            capture.normalize_capture(frame.clone(), epoch, recording.is_some())?
        } else {
            frame.clone()
        };
        if let (Some(handle), Some(recorder), Some(settings)) = (
            recording.and_then(|r| r.handle_in(self.recordings.generation())),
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
}

#[cfg(test)]
mod tests {
    use super::super::tests::{frame, session};
    use super::*;
    use crate::voice::{
        AudioPipelineOptions,
        pipeline::{AudioPipelineConfig, PipelineDebugTaps},
    };

    #[test]
    fn a_first_capture_cannot_reopen_taps_after_teardown() -> Result<(), ChannelError> {
        let root = std::env::temp_dir().join(format!("roomkit-taps-{}", uuid::Uuid::new_v4()));
        let pipeline = AudioPipeline::new(
            AudioPipelineConfig {
                debug_taps: Some(PipelineDebugTaps {
                    output_dir: root.to_string_lossy().into_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            AudioPipelineOptions::default(),
        )?;
        let session = session("caller");
        pipeline.on_session_active(&session)?;
        // End the session just after admission, while the first frame still owns the slot.
        pipeline.with_stream(&session.id, |slot, _| {
            pipeline.on_session_ended(&session);
            pipeline.session_input(slot.as_mut().unwrap(), &session, &frame(1), None)?;
            Ok(())
        })?;
        assert!(!root.exists());
        Ok(())
    }
}
