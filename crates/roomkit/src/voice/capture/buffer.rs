use super::{AudioFrame, CaptureFrameCallback, CaptureMark, CaptureOptions};
use crate::ChannelError;
use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;

#[derive(Default)]
struct State {
    ring: VecDeque<AudioFrame>,
    bytes: usize,
    sequence: u64,
    subscribers: Vec<Attachment>,
}
struct Attachment {
    subscriber: Arc<Subscriber>,
    // Live input queues here until the last replay callback returns.
    pending: Option<VecDeque<AudioFrame>>,
}
struct Subscriber {
    callback: CaptureFrameCallback,
    active: AtomicBool,
    name: Option<String>,
    slow_threshold: Duration,
    last_warning: Mutex<Option<Instant>>,
}
impl Subscriber {
    fn invoke(&self, frame: &AudioFrame) {
        if !self.active.load(Ordering::Acquire) {
            return;
        }
        let start = Instant::now();
        let name = self.name.as_deref().unwrap_or("<unnamed>");
        if catch_unwind(AssertUnwindSafe(|| (self.callback)(frame))).is_err() {
            tracing::error!(name, "capture subscriber panicked");
        }
        let elapsed = start.elapsed();
        if elapsed > self.slow_threshold {
            let mut last = self
                .last_warning
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if last.is_none_or(|time| time.elapsed() >= Duration::from_secs(5)) {
                *last = Some(Instant::now());
                tracing::warn!(name, ?elapsed, "slow capture subscriber");
            }
        }
    }
}

/// Reusable backlog and fan-out for hardware and application-defined sources.
#[derive(Clone)]
pub struct CaptureBuffer {
    id: [u8; 16],
    options: CaptureOptions,
    limit: usize,
    state: Arc<Mutex<State>>,
}
/// Handle to a single attachment. Unsubscribing leaves the device running.
pub struct CaptureSubscription {
    state: Weak<Mutex<State>>,
    subscriber: Arc<Subscriber>,
    /// Bytes delivered from the backlog before switching to live delivery.
    pub replayed_bytes: usize,
    /// True when audio between the mark and the oldest available frame was lost.
    pub truncated: bool,
}
impl std::fmt::Debug for CaptureBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureBuffer")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for CaptureSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureSubscription")
            .field("name", &self.name())
            .field("active", &self.active())
            .field("replayed_bytes", &self.replayed_bytes)
            .field("truncated", &self.truncated)
            .finish_non_exhaustive()
    }
}
impl CaptureSubscription {
    /// Diagnostic label supplied at subscription time.
    pub fn name(&self) -> Option<&str> {
        self.subscriber.name.as_deref()
    }
    /// Whether this attachment is still receiving frames.
    pub fn active(&self) -> bool {
        self.state.strong_count() != 0 && self.subscriber.active.load(Ordering::Acquire)
    }
    /// Detach this subscriber. Safe to call repeatedly.
    pub fn unsubscribe(&self) {
        self.subscriber.active.store(false, Ordering::Release);
        if let Some(state) = self.state.upgrade() {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .subscribers
                .retain(|s| !Arc::ptr_eq(&s.subscriber, &self.subscriber));
        }
    }
}
impl CaptureBuffer {
    /// Construct the backlog for a source.
    ///
    /// # Errors
    /// The PCM format or retention limits are invalid.
    pub fn new(options: CaptureOptions) -> Result<Self, ChannelError> {
        if options.sample_rate == 0 || options.channels == 0 || options.sample_width == 0 {
            return Err("capture format values must be positive".into());
        }
        if options.block_duration_ms == 0
            || !options.backlog_seconds.is_finite()
            || options.backlog_seconds <= 0.0
            || options.max_backlog_bytes == Some(0)
        {
            return Err(
                "capture block duration and backlog limits must be positive and finite".into(),
            );
        }
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "truncate the positive PCM duration to a whole byte, saturating at the platform limit"
        )]
        let by_duration = (options.backlog_seconds
            * f64::from(options.sample_rate)
            * f64::from(options.channels)
            * f64::from(options.sample_width)) as usize;
        Ok(Self {
            id: *uuid::Uuid::new_v4().as_bytes(),
            limit: by_duration.min(options.max_backlog_bytes.unwrap_or(usize::MAX)),
            options,
            state: Arc::default(),
        })
    }
    /// Configured format and retention limits.
    pub fn options(&self) -> &CaptureOptions {
        &self.options
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Name the next frame.
    pub fn mark(&self) -> CaptureMark {
        CaptureMark {
            sequence: self.lock().sequence,
            source_id: self.id,
        }
    }
    /// Emit a frame from the capture thread, outside any device or application lock.
    pub fn dispatch(&self, frame: &AudioFrame) {
        let mut state = self.lock();
        state.sequence += 1;
        state.bytes += frame.data.len();
        state.ring.push_back(frame.clone());
        while state.bytes > self.limit {
            if let Some(old) = state.ring.pop_front() {
                state.bytes -= old.data.len();
            }
        }
        let mut live = Vec::new();
        for attachment in &mut state.subscribers {
            if let Some(pending) = &mut attachment.pending {
                pending.push_back(frame.clone());
            } else {
                live.push(Arc::clone(&attachment.subscriber));
            }
        }
        drop(state);
        for subscriber in live {
            subscriber.invoke(frame);
        }
    }
    /// Attach a callback and replay the retained frames starting at the mark.
    ///
    /// # Errors
    /// The mark belongs to another source.
    pub fn subscribe(
        &self,
        callback: CaptureFrameCallback,
        options: super::CaptureSubscribeOptions,
    ) -> Result<CaptureSubscription, ChannelError> {
        let super::CaptureSubscribeOptions { since, name } = options;
        if since.is_some_and(|mark| mark.source_id != self.id) {
            return Err("CaptureMark was issued by a different capture source".into());
        }
        let subscriber = Arc::new(Subscriber {
            callback,
            active: AtomicBool::new(true),
            name,
            slow_threshold: Duration::from_millis(u64::from(self.options.block_duration_ms)) / 2,
            last_warning: Mutex::default(),
        });
        let mut state = self.lock();
        let oldest = state.sequence - state.ring.len() as u64;
        let truncated = since.is_some_and(|mark| mark.sequence < oldest);
        let backlog: Vec<_> = since
            .map(|mark| {
                let skip =
                    usize::try_from(mark.sequence.saturating_sub(oldest)).unwrap_or(usize::MAX);
                state.ring.iter().skip(skip).cloned().collect()
            })
            .unwrap_or_default();
        state.subscribers.push(Attachment {
            subscriber: Arc::clone(&subscriber),
            pending: since.map(|_| VecDeque::new()),
        });
        drop(state);
        if truncated {
            tracing::warn!(
                name = subscriber.name.as_deref(),
                "capture mark was evicted"
            );
        }
        let mut replayed_bytes = 0;
        for frame in backlog {
            if !subscriber.active.load(Ordering::Acquire) {
                break;
            }
            replayed_bytes += frame.data.len();
            subscriber.invoke(&frame);
        }
        if since.is_some() {
            self.drain(&subscriber);
        }
        Ok(CaptureSubscription {
            state: Arc::downgrade(&self.state),
            subscriber,
            replayed_bytes,
            truncated,
        })
    }
    fn drain(&self, subscriber: &Arc<Subscriber>) {
        loop {
            let batch = {
                let mut state = self.lock();
                let Some(attachment) = state
                    .subscribers
                    .iter_mut()
                    .find(|s| Arc::ptr_eq(&s.subscriber, subscriber))
                else {
                    return;
                };
                let batch = attachment.pending.take().unwrap_or_default();
                if batch.is_empty() {
                    return;
                }
                attachment.pending = Some(VecDeque::new());
                batch
            };
            for frame in batch {
                subscriber.invoke(&frame);
            }
        }
    }
    /// Release the retained audio and detach every subscriber.
    pub fn clear(&self) {
        let mut state = self.lock();
        state.ring.clear();
        state.bytes = 0;
        let subscribers = std::mem::take(&mut state.subscribers);
        for attachment in &subscribers {
            attachment.subscriber.active.store(false, Ordering::Release);
        }
        drop(state);
    }
}
