//! A recorder opens immediately, but its taps wait for the start listeners.
use super::{AudioPipeline, VoiceSession};
use crate::voice::{AudioRecorder, RecordingHandle, RecordingResult, VoiceFuture};
use futures_util::FutureExt;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::runtime::Handle;

type Work = Option<VoiceFuture<'static>>;
type Listener<T> = dyn Fn(Arc<VoiceSession>, T) -> Work + Send + Sync;

struct Subscribers<T>(Mutex<Vec<Arc<Listener<T>>>>);

impl<T: Clone> Subscribers<T> {
    fn is_empty(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    fn add(&self, listener: impl Fn(Arc<VoiceSession>, T) -> Work + Send + Sync + 'static) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::new(listener));
    }

    fn call(&self, session: &Arc<VoiceSession>, value: &T) -> (Vec<VoiceFuture<'static>>, bool) {
        let listeners = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut pending = Vec::new();
        let mut heard = true;
        for listener in listeners {
            match catch_unwind(AssertUnwindSafe(|| {
                listener(Arc::clone(session), value.clone())
            })) {
                Ok(Some(future)) => pending.push(future),
                Ok(None) => {}
                Err(_) => {
                    tracing::warn!("recording callback panicked");
                    heard = false;
                }
            }
        }
        (pending, heard)
    }
}

impl<T> Default for Subscribers<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

async fn hear(future: VoiceFuture<'static>) -> bool {
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            tracing::warn!(%error, "recording callback failed");
            false
        }
        Err(_) => {
            tracing::warn!("recording callback panicked");
            false
        }
    }
}

#[derive(Default)]
pub(super) struct Listeners {
    started: Subscribers<RecordingHandle>,
    stopped: Subscribers<RecordingResult>,
}

impl Listeners {
    pub(super) fn has_observers(&self) -> bool {
        !self.started.is_empty() || !self.stopped.is_empty()
    }
}

impl AudioPipeline {
    /// Subscribe to a session's recording handle. Return `None` for inline work or
    /// a future to withhold both audio taps until the announcement succeeds.
    pub fn on_recording_started(
        &self,
        callback: impl Fn(Arc<VoiceSession>, RecordingHandle) -> Option<VoiceFuture<'static>>
        + Send
        + Sync
        + 'static,
    ) {
        self.recording_listeners.started.add(callback);
    }

    /// Subscribe to the recorder's final result at session end, pipeline reset or close.
    /// Activate observed recordings with a shared session, including when adding
    /// this listener after activation.
    pub fn on_recording_stopped(
        &self,
        callback: impl Fn(Arc<VoiceSession>, RecordingResult) -> Option<VoiceFuture<'static>>
        + Send
        + Sync
        + 'static,
    ) {
        self.recording_listeners.stopped.add(callback);
    }
}

/// Closing the pipeline releases its owner. A provider already stopping a handle
/// keeps its own owner until its synchronous stop call returns.
pub(super) struct Provider(pub(super) Arc<dyn AudioRecorder>, pub(super) bool);

impl Drop for Provider {
    fn drop(&mut self) {
        if self.1 {
            self.0.close();
        }
    }
}

pub(super) struct Recording {
    handle: RecordingHandle,
    pub(super) epoch: u64,
    session: Option<Arc<VoiceSession>>,
    listeners: Arc<Listeners>,
    home: Option<Handle>,
    admitted: AtomicBool,
    state: Mutex<State>,
}

struct State {
    announcing: bool,
    provider: Option<Arc<Provider>>,
    result: Option<RecordingResult>,
}

pub(super) struct Report(Arc<Recording>, RecordingResult);

impl Report {
    pub(super) fn deliver(self) {
        let Self(recording, result) = self;
        if let Some(session) = &recording.session {
            let (pending, _) = recording.listeners.stopped.call(session, &result);
            let home = Handle::try_current()
                .ok()
                .or_else(|| recording.home.clone());
            for future in pending {
                if let Some(home) = &home {
                    home.spawn(hear(future));
                } else {
                    tracing::warn!("async recording stop callback has no runtime");
                }
            }
        } else if !recording.listeners.stopped.is_empty() {
            tracing::warn!(
                "recording stop callback needs a session activated with &Arc<VoiceSession>"
            );
        }
    }
}

impl Recording {
    pub(super) fn new(
        handle: RecordingHandle,
        epoch: u64,
        provider: Arc<Provider>,
        session: Option<Arc<VoiceSession>>,
        listeners: Arc<Listeners>,
        home: Option<Handle>,
    ) -> Arc<Self> {
        Arc::new(Self {
            handle,
            epoch,
            session,
            listeners,
            home,
            admitted: AtomicBool::new(false),
            state: Mutex::new(State {
                announcing: true,
                provider: Some(provider),
                result: None,
            }),
        })
    }

    pub(super) fn admitted(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }

    // A provider can request a reset while converting the frame. The old
    // handle stops accepting PCM immediately, even if DSP still owns its slot.
    pub(super) fn handle_in(&self, epoch: u64) -> Option<&RecordingHandle> {
        (epoch == self.epoch).then_some(&self.handle)
    }

    pub(super) fn announce(self: &Arc<Self>) {
        let (pending, heard) = self.session.as_ref().map_or((Vec::new(), true), |s| {
            self.listeners.started.call(s, &self.handle)
        });
        if pending.is_empty() {
            self.complete_start(heard);
        } else if let Some(home) = &self.home {
            let mut consent = Consent(Some(Arc::clone(self)));
            home.spawn(async move {
                let mut heard = heard;
                for future in pending {
                    heard &= hear(future).await;
                }
                consent.finish(heard);
            });
        } else {
            tracing::warn!("recording disabled because its async start callback has no runtime");
            self.complete_start(false);
        }
    }

    fn complete_start(self: &Arc<Self>, heard: bool) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.announcing = false;
        let result = state.result.take();
        let discard = if heard {
            self.admitted
                .store(state.provider.is_some(), Ordering::Release);
            None
        } else {
            state.provider.take()
        };
        drop(state);
        if let Some(provider) = discard {
            self.stop_provider(&provider);
        }
        if let Some(result) = result {
            Report(Arc::clone(self), result).deliver();
        }
    }

    fn stop_provider(&self, provider: &Provider) -> Option<RecordingResult> {
        provider
            .0
            .stop(&self.handle)
            .map_err(|error| {
                tracing::warn!(%error, "finalizing standalone pipeline recording");
            })
            .ok()
    }

    pub(super) fn finish(self: &Arc<Self>, report: bool) -> Option<Report> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let provider = state.provider.take()?;
        self.admitted.store(false, Ordering::Release);
        drop(state);
        let result = self.stop_provider(&provider)?;
        if !report {
            return None;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.announcing {
            state.result = Some(result);
            None
        } else {
            Some(Report(Arc::clone(self), result))
        }
    }
}

// Dropping an unpolled or cancelled start task must also revoke consent.
struct Consent(Option<Arc<Recording>>);

impl Consent {
    fn finish(&mut self, heard: bool) {
        if let Some(recording) = self.0.take() {
            recording.complete_start(heard);
        }
    }
}

impl Drop for Consent {
    fn drop(&mut self) {
        self.finish(false);
    }
}
