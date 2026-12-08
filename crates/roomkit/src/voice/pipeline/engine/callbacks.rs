//! Final capture frames are delivered after the stream releases its DSP state.
use super::{AudioFrame, AudioPipeline, VoiceSession};
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};

type ProcessedCallback = dyn Fn(&VoiceSession, &AudioFrame) + Send + Sync;

#[derive(Default)]
pub(super) struct ProcessedCallbacks(Mutex<Vec<Arc<ProcessedCallback>>>);

impl ProcessedCallbacks {
    pub(super) fn is_empty(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    pub(super) fn notify(&self, session: &VoiceSession, frame: &AudioFrame, ended: &AtomicBool) {
        let mut index = 0;
        while let Some(listener) = self.listener(index) {
            if ended.load(Ordering::Acquire) {
                return;
            }
            index += 1;
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener(session, frame)))
                .is_err()
            {
                tracing::warn!("processed frame callback panicked");
            }
        }
    }

    fn listener(&self, index: usize) -> Option<Arc<ProcessedCallback>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(index)
            .cloned()
    }
}

impl AudioPipeline {
    /// Observe each processed session input frame, including silence.
    /// A lane obtains the same audio from `process_inbound_stream` directly.
    pub fn on_processed_frame(
        &self,
        callback: impl Fn(&VoiceSession, &AudioFrame) + Send + Sync + 'static,
    ) {
        self.processed_callbacks
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(callback));
    }
}
