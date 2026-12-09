//! Session listeners run outside the registration and DSP locks.
use super::{AudioFrame, AudioPipeline, VoiceSession};
use crate::voice::pipeline::{DiarizationResult, VadEvent, VadEventType};
use bytes::Bytes;
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};

type Listener<T> = dyn Fn(&VoiceSession, &T) + Send + Sync;

pub(super) struct Listeners<T>(Mutex<Vec<Arc<Listener<T>>>>);

impl<T> Default for Listeners<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Listeners<T> {
    fn add(&self, callback: impl Fn(&VoiceSession, &T) + Send + Sync + 'static) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(callback));
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    pub(super) fn notify(&self, session: &VoiceSession, value: &T, ended: &AtomicBool, kind: &str) {
        self.notify_with(session, || value, ended, kind);
    }

    pub(super) fn notify_with<'a>(
        &self,
        session: &VoiceSession,
        value: impl Fn() -> &'a T,
        ended: &AtomicBool,
        kind: &str,
    ) where
        T: 'a,
    {
        let mut index = 0;
        while let Some(listener) = self.listener(index) {
            if ended.load(Ordering::Acquire) {
                return;
            }
            index += 1;
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(session, value())))
                .is_err()
            {
                tracing::warn!(kind, "capture callback panicked");
            }
        }
    }

    fn listener(&self, index: usize) -> Option<Arc<Listener<T>>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(index)
            .cloned()
    }
}

#[derive(Default)]
pub(super) struct SpeechListeners {
    events: Listeners<VadEvent>,
    pub(super) frames: Listeners<AudioFrame>,
    ends: Listeners<Bytes>,
}

impl SpeechListeners {
    pub(super) fn observes(&self, event: Option<&VadEvent>, speaking: bool) -> bool {
        (speaking && !self.frames.is_empty())
            || event.is_some_and(|e| {
                !self.events.is_empty()
                    || (e.r#type == VadEventType::SpeechEnd
                        && e.audio_bytes.is_some()
                        && !self.ends.is_empty())
            })
    }

    pub(super) fn event(
        &self,
        session: &VoiceSession,
        event: &VadEvent,
        ended: &AtomicBool,
        before_end: impl FnOnce(),
    ) {
        self.events.notify(session, event, ended, "VAD event");
        if event.r#type == VadEventType::SpeechEnd
            && let Some(audio) = &event.audio_bytes
            && !ended.load(Ordering::Acquire)
        {
            before_end();
            self.ends.notify(session, audio, ended, "speech end");
        }
    }
}

#[derive(Default)]
pub(super) struct ProcessedListeners {
    frames: Listeners<AudioFrame>,
    speakers: Listeners<DiarizationResult>,
}

impl ProcessedListeners {
    pub(super) fn is_empty(&self) -> bool {
        self.frames.is_empty() && self.speakers.is_empty()
    }

    pub(super) fn notify(
        &self,
        session: &VoiceSession,
        frame: &AudioFrame,
        change: Option<&DiarizationResult>,
        ended: &AtomicBool,
    ) {
        if let Some(speaker) = change {
            self.speakers
                .notify(session, speaker, ended, "speaker change");
        }
        self.frames.notify(session, frame, ended, "processed frame");
    }
}

impl AudioPipeline {
    /// Observe the first identified speaker in a session and subsequent label changes.
    /// A diarizer's unattributed frames leave the last identified speaker in place.
    pub fn on_speaker_change(
        &self,
        callback: impl Fn(&VoiceSession, &DiarizationResult) + Send + Sync + 'static,
    ) {
        self.processed_listeners.speakers.add(callback);
    }

    /// Observe each processed session input frame, including silence.
    /// A lane obtains the same audio from `process_inbound_stream` directly.
    pub fn on_processed_frame(
        &self,
        callback: impl Fn(&VoiceSession, &AudioFrame) + Send + Sync + 'static,
    ) {
        self.processed_listeners.frames.add(callback);
    }

    /// Observe every VAD event emitted for a session.
    pub fn on_vad_event(
        &self,
        callback: impl Fn(&VoiceSession, &VadEvent) + Send + Sync + 'static,
    ) {
        self.speech_listeners.events.add(callback);
    }

    /// Observe session audio while the latest VAD boundary indicates speech.
    pub fn on_speech_frame(
        &self,
        callback: impl Fn(&VoiceSession, &AudioFrame) + Send + Sync + 'static,
    ) {
        self.speech_listeners.frames.add(callback);
    }

    /// Observe accumulated audio when the detector supplies it at speech end.
    pub fn on_speech_end(&self, callback: impl Fn(&VoiceSession, &Bytes) + Send + Sync + 'static) {
        self.speech_listeners.ends.add(callback);
    }
}
