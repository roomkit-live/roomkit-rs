//! A bounded FIFO per recording keeps codec and storage calls off the
//! audio path. A stalled writer owns its provider until the last call exits.
mod registration;
use super::{
    MediaRecorder, MediaRecordingConfig, MediaRecordingHandle, MediaRecordingResult,
    RecordingTrack,
    audio::{Mix, Source},
};
use crate::{ChannelError, RoomKitError, model::RoomId};
pub(super) use registration::Declarations;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

const WAIT: Duration = Duration::from_secs(1);
const CAPACITY: usize = 256;

#[derive(Debug)]
pub(super) struct Provider {
    pub recorder: Arc<dyn MediaRecorder>,
    release: Mutex<Option<mpsc::Sender<()>>>,
}
impl Provider {
    pub(super) fn new(recorder: Arc<dyn MediaRecorder>) -> Self {
        Self {
            recorder,
            release: Mutex::default(),
        }
    }
    pub(super) fn release(self: Arc<Self>) -> mpsc::Receiver<()> {
        let (tx, rx) = mpsc::channel();
        *self
            .release
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(tx);
        rx
    }
}
impl Drop for Provider {
    fn drop(&mut self) {
        let Some(tx) = self
            .release
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let recorder = Arc::clone(&self.recorder);
        if let Err(error) = std::thread::Builder::new()
            .name("room-recorder-close".into())
            .spawn(move || {
                recorder.close();
                let _ = tx.send(());
            })
        {
            tracing::warn!(%error,"room recorder could not be released");
        }
    }
}
pub(super) fn release(providers: Vec<Arc<Provider>>) {
    let pending: Vec<_> = providers.into_iter().map(Provider::release).collect();
    for done in pending {
        if let Err(error) = done.recv_timeout(WAIT) {
            tracing::warn!(%error,"room recorder still in use or unreleased at shutdown");
        }
    }
}

type Job = Box<dyn FnOnce(&mut Sink) + Send>;
type Outcome = Result<MediaRecordingResult, ChannelError>;

pub(super) struct Sink {
    pub recorder: Arc<dyn MediaRecorder>,
    pub handle: MediaRecordingHandle,
    mixes: HashMap<String, (Arc<RecordingTrack>, Mix)>,
}

impl Sink {
    pub(super) fn audio(
        &mut self,
        track: &Arc<RecordingTrack>,
        frame: &crate::voice::AudioFrame,
        source: Source,
        at: f64,
    ) -> Result<(), ChannelError> {
        let rate = track.sample_rate.ok_or("missing recording rate")?;
        let (_, mix) = self
            .mixes
            .entry(track.id.clone())
            .or_insert_with(|| (Arc::clone(track), Mix::new(rate)));
        if let Some(data) = mix.convert(frame, source)?
            && !data.is_empty()
        {
            self.recorder
                .on_data(&self.handle, track, &data, Some(at))?;
        }
        Ok(())
    }
    fn flush(&mut self, track: &RecordingTrack) {
        if let Some((_, mix)) = self.mixes.remove(&track.id) {
            for result in mix.finish() {
                let written = result
                    .and_then(|bytes| self.recorder.on_data(&self.handle, track, &bytes, None));
                if let Err(error) = written {
                    tracing::warn!(%error,"room recording tail lost");
                }
            }
        }
    }
    fn finish(mut self) -> Outcome {
        let tracks: Vec<_> = self.mixes.values().map(|(t, _)| Arc::clone(t)).collect();
        for track in tracks {
            self.flush(&track);
        }
        self.recorder.on_recording_stop(&self.handle)
    }
}

/// A synchronous publisher can observe its write error. Live channels
/// enqueue without waiting and report errors in the worker.
pub(super) struct Receipt(mpsc::Receiver<Result<(), ChannelError>>);
impl Receipt {
    pub(super) fn wait(self) -> Result<(), RoomKitError> {
        self.0.recv_timeout(WAIT).map_err(failed)?.map_err(failed)
    }
}

fn failed(error: impl std::fmt::Display) -> RoomKitError {
    RoomKitError::Runtime(format!("room recorder: {error}"))
}

#[derive(Debug)]
pub(super) struct Writer {
    pub handle: MediaRecordingHandle,
    pub epoch: u64,
    jobs: Arc<mpsc::Sender<Job>>,
    capacity: Arc<tokio::sync::Semaphore>,
    done: mpsc::Receiver<Outcome>,
}

impl Writer {
    pub(super) fn open(
        provider: Arc<Provider>,
        room: &RoomId,
        config: MediaRecordingConfig,
    ) -> Result<Self, RoomKitError> {
        let (opening, ready) = mpsc::channel();
        let (jobs, rx) = mpsc::channel::<Job>();
        let (finish, done) = mpsc::channel();
        let id = room.to_string();
        std::thread::Builder::new()
            .name("room-recording".into())
            .spawn(move || {
                let mut handle = match provider.recorder.on_recording_start(&config) {
                    Ok(handle) => handle,
                    Err(error) => {
                        drop(opening.send(Err(error)));
                        return;
                    }
                };
                handle.room_id = id;
                drop(opening.send(Ok(handle.clone())));
                let mut sink = Sink {
                    recorder: Arc::clone(&provider.recorder),
                    handle,
                    mixes: HashMap::new(),
                };
                for job in rx {
                    job(&mut sink);
                }
                let result = sink.finish();
                drop(provider);
                if finish.send(result).is_err() {
                    tracing::warn!("room recording finalized after its caller stopped waiting");
                }
            })
            .map_err(failed)?;
        let handle = ready.recv_timeout(WAIT).map_err(failed)?.map_err(failed)?;
        Ok(Self {
            handle,
            jobs: Arc::new(jobs),
            capacity: Arc::new(tokio::sync::Semaphore::new(CAPACITY)),
            done,
            epoch: 0,
        })
    }

    pub(super) fn post(
        &self,
        job: impl FnOnce(&mut Sink) + Send + 'static,
    ) -> Result<(), RoomKitError> {
        // Bound ordinary jobs, leaving one removal per accepted declaration
        // available even when a track fills the entire audio budget.
        let slot = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(failed)?;
        self.jobs
            .send(Box::new(move |sink| {
                drop(slot);
                job(sink);
            }))
            .map_err(failed)
    }
    pub(super) fn send(
        &self,
        job: impl FnOnce(&mut Sink) -> Result<(), ChannelError> + Send + 'static,
    ) -> Result<Receipt, RoomKitError> {
        let (tx, rx) = mpsc::channel();
        self.post(move |sink| {
            drop(tx.send(job(sink)));
        })?;
        Ok(Receipt(rx))
    }

    fn finish(self) -> (String, mpsc::Receiver<Outcome>) {
        drop(self.jobs);
        (self.handle.id, self.done)
    }
}

pub(super) fn stop(writers: Vec<Writer>) -> Vec<MediaRecordingResult> {
    // Close every queue before waiting so unrelated handles drain concurrently.
    let pending: Vec<_> = writers.into_iter().map(Writer::finish).collect();
    pending
        .into_iter()
        .filter_map(|(id, rx)| finalized(&id, &rx))
        .collect()
}

fn finalized(id: &str, rx: &mpsc::Receiver<Outcome>) -> Option<MediaRecordingResult> {
    match rx.recv_timeout(WAIT) {
        Ok(Ok(result)) => Some(result),
        Ok(Err(error)) => {
            tracing::warn!(id,%error,"room recording finalization failed");
            None
        }
        Err(error) => {
            tracing::warn!(id,%error,"room recording finalization did not settle, output unknown");
            None
        }
    }
}
