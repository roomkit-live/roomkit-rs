//! Deliver VAD observations at the detector boundary, before diarization.
use super::{
    AudioFrame, AudioPipeline, ChannelError, InboundResult, Stream, VoiceSession, dispatch::Worker,
};
use crate::voice::pipeline::{DiarizationResult, vad};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub(super) enum Delivery {
    Done,
    Processed(ProcessedInput),
    Speech(InboundResult, Option<super::super::DebugTapSession>),
}

pub(super) struct ProcessedInput {
    pub(super) input: InboundResult,
    pub(super) change: Option<DiarizationResult>,
}

impl InboundResult {
    pub(super) fn tap_segment(&self, taps: Option<&super::super::DebugTapSession>) {
        if let (Some(event), Some(taps)) = (&self.vad_event, taps) {
            taps.speech_end(event, &self.frame);
        }
    }
}

impl AudioPipeline {
    // A synchronous listener may release the stream or submit another frame.
    // Only resume DSP on the same generation after returning from its callback.
    pub(super) fn resume<T>(
        &self,
        session: &VoiceSession,
        generation: &Arc<AtomicBool>,
        action: impl FnOnce(&mut Stream) -> Result<T, ChannelError>,
    ) -> Result<Option<T>, ChannelError> {
        if generation.load(Ordering::Acquire) {
            return Ok(None);
        }
        let value = self.with_stream(&session.id, |slot, _| {
            if let Some(state) = slot
                && Arc::ptr_eq(&state.ended, generation)
            {
                return action(state).map(Some);
            }
            Ok(None)
        });
        if generation.load(Ordering::Acquire) {
            return Ok(None);
        }
        value
    }

    pub(super) fn session_speech(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: AudioFrame,
        worker: Option<&Worker>,
    ) -> Result<Delivery, ChannelError> {
        let detected = self.detect_speech(state, stream, frame)?;
        let listeners = &self.speech_listeners;
        if let Some(worker) = worker {
            detected.tap_segment(state.taps.as_ref());
            let result = self.worker_speech(state, stream, detected, worker, listeners)?;
            return Ok(self.processed_delivery(result, Some(worker)));
        }
        if listeners.observes(detected.vad_event.as_ref(), state.speaking) {
            return Ok(Delivery::Speech(detected, state.taps.clone()));
        }
        detected.tap_segment(state.taps.as_ref());
        let result = self.finish_input(state, stream, detected)?;
        Ok(self.processed_delivery(result, worker))
    }

    fn worker_speech(
        &self,
        state: &mut Stream,
        stream: &str,
        mut detected: InboundResult,
        worker: &Worker,
        listeners: &Arc<super::callbacks::SpeechListeners>,
    ) -> Result<ProcessedInput, ChannelError> {
        if let Some(event) = detected.vad_event.clone() {
            let listeners = Arc::clone(listeners);
            worker.send(move |s, ended| listeners.event(s, &event, ended, || {}));
        }
        vad::mark_activity(
            &mut detected.frame,
            state.speaking,
            detected.vad_event.as_ref(),
        );
        // A worker can still be inside diarization when its listener runs, or
        // the runtime can pick up the frame after the stage added its label.
        let completed = if state.speaking {
            let completed = self
                .config
                .diarization
                .as_ref()
                .map(|_| Arc::new(std::sync::OnceLock::new()));
            let available = completed.clone();
            let at_vad = detected.frame.clone();
            let listeners = Arc::clone(listeners);
            worker.send(move |s, ended| {
                listeners.frames.notify_with(
                    s,
                    || {
                        available
                            .as_ref()
                            .and_then(|value| value.get())
                            .unwrap_or(&at_vad)
                    },
                    ended,
                    "speech frame",
                );
            });
            completed
        } else {
            None
        };
        let result = self.diarize(state, stream, detected)?;
        if let Some(completed) = completed {
            completed.get_or_init(|| result.input.frame.clone());
        }
        Ok(result)
    }

    fn processed_delivery(&self, result: ProcessedInput, worker: Option<&Worker>) -> Delivery {
        let Some(worker) = worker else {
            return if self.processed_listeners.is_empty() {
                Delivery::Done
            } else {
                Delivery::Processed(result)
            };
        };
        let listeners = Arc::clone(&self.processed_listeners);
        worker.send(move |s, ended| {
            listeners.notify(s, &result.input.frame, result.change.as_ref(), ended);
        });
        Delivery::Done
    }

    pub(super) fn deliver(
        &self,
        session: &VoiceSession,
        delivery: Delivery,
        generation: &Arc<AtomicBool>,
    ) -> Result<(), ChannelError> {
        let result = match delivery {
            Delivery::Done => return Ok(()),
            Delivery::Processed(result) => result,
            Delivery::Speech(detected, taps) => {
                let listeners = &self.speech_listeners;
                if let Some(event) = &detected.vad_event {
                    listeners.event(session, event, generation, || {
                        detected.tap_segment(taps.as_ref());
                    });
                }
                if !listeners.frames.is_empty()
                    && self.resume(session, generation, |state| Ok(state.speaking))? == Some(true)
                {
                    listeners
                        .frames
                        .notify(session, &detected.frame, generation, "speech frame");
                }
                let Some(result) = self.resume(session, generation, |state| {
                    self.finish_input(state, &session.id, detected)
                })?
                else {
                    return Ok(());
                };
                result
            }
        };
        self.processed_listeners.notify(
            session,
            &result.input.frame,
            result.change.as_ref(),
            generation,
        );
        Ok(())
    }

    pub(super) fn detect_speech(
        &self,
        state: &mut Stream,
        stream: &str,
        frame: AudioFrame,
    ) -> Result<InboundResult, ChannelError> {
        let capture = state.capture.as_mut().ok_or("capture stream has ended")?;
        let mut frame = capture.process(stream, frame, None);
        let vad_event = self
            .config
            .vad
            .as_ref()
            .map(|vad| capture.metrics.timed("vad", || vad.process(&frame, stream)))
            .transpose()?
            .flatten();
        // A reset can invalidate this slot while the detector is running.
        // Its owner will cancel the segment when it releases the slot.
        if vad_event.is_some()
            && capture.metrics.enabled()
            && !super::operation::changing_here(self)
            && !self.streams.teardown_pending(stream)
        {
            capture
                .metrics
                .boundary(vad_event.as_ref(), state.parent_span.as_deref());
        }
        vad::observe_event(&mut frame, &mut state.speaking, vad_event.as_ref());
        Ok(InboundResult { frame, vad_event })
    }

    pub(super) fn finish_input(
        &self,
        state: &mut Stream,
        stream: &str,
        mut detected: InboundResult,
    ) -> Result<ProcessedInput, ChannelError> {
        let frame = &mut detected.frame;
        vad::mark_activity(frame, state.speaking, detected.vad_event.as_ref());
        self.diarize(state, stream, detected)
    }

    fn diarize(
        &self,
        state: &mut Stream,
        stream: &str,
        mut input: InboundResult,
    ) -> Result<ProcessedInput, ChannelError> {
        let mut change = None;
        if let Some(provider) = &self.config.diarization
            && let Some(capture) = &state.capture
            && let Some(result) = capture
                .metrics
                .timed("diarization", || provider.process(&input.frame, stream))?
        {
            input.frame.metadata.insert(
                "diarization".into(),
                serde_json::json!({"speaker_id":result.speaker_id,"confidence":result.confidence}),
            );
            if result.changed_label(&mut state.last_speaker).is_some() {
                change = Some(result);
            }
        }
        Ok(ProcessedInput { input, change })
    }
}
