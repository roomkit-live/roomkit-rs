//! Native reports awaiting classification on the recognition worker.
use super::SpeechWindow;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering},
};

pub(crate) struct WordReports {
    pub(crate) playback: u64,
    window: Weak<SpeechWindow>,
    // One counter for this stretch avoids queuing a transcript copy per signal.
    pending: AtomicUsize,
    valid: std::sync::atomic::AtomicBool,
}
impl WordReports {
    pub(crate) fn new(window: &Arc<SpeechWindow>, playback: u64) -> Arc<Self> {
        Arc::new(Self {
            playback,
            window: Arc::downgrade(window),
            pending: AtomicUsize::new(1),
            valid: true.into(),
        })
    }
    pub(crate) fn matches(&self, window: &Arc<SpeechWindow>, playback: u64) -> bool {
        self.playback == playback
            && self.window.ptr_eq(&Arc::downgrade(window))
            && self.valid.load(Ordering::Acquire)
    }
    pub(crate) fn revoke(&self) {
        self.valid.store(false, Ordering::Release);
    }
    pub(crate) fn add(&self) {
        self.pending.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn pending(&self) -> bool {
        self.pending.load(Ordering::Relaxed) != 0
    }
    pub(crate) fn consume(&self) {
        self.pending.fetch_sub(1, Ordering::Relaxed);
    }
}
