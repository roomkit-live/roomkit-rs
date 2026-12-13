//! A bounded FIFO per recording keeps codec and storage calls off the
//! audio path. A stalled writer owns its provider until the last call exits.
use super::{
    MediaRecorder, MediaRecordingConfig, MediaRecordingHandle, MediaRecordingResult,
    RecordingTrack,
    audio::{Mix, Source},
};
use crate::{ChannelError, RoomKitError, model::RoomId};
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
    jobs: mpsc::SyncSender<Job>,
    done: mpsc::Receiver<Outcome>,
}

impl Writer {
    pub(super) fn open(
        provider: Arc<Provider>,
        room: &RoomId,
        config: MediaRecordingConfig,
    ) -> Result<Self, RoomKitError> {
        let (opening, ready) = mpsc::channel();
        let (jobs, rx) = mpsc::sync_channel::<Job>(CAPACITY);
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
            jobs,
            done,
            epoch: 0,
        })
    }

    pub(super) fn post(
        &self,
        job: impl FnOnce(&mut Sink) + Send + 'static,
    ) -> Result<(), RoomKitError> {
        self.jobs.try_send(Box::new(job)).map_err(failed)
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

    pub(super) fn add(&self, track: &Arc<RecordingTrack>) -> Result<(), RoomKitError> {
        let track = Arc::clone(track);
        self.send(move |s| s.recorder.on_track_added(&s.handle, &track))?
            .wait()
    }
    pub(super) fn remove(&self, track: &Arc<RecordingTrack>) -> Result<Receipt, RoomKitError> {
        let track = Arc::clone(track);
        self.send(move |s| {
            s.flush(&track);
            s.recorder.on_track_removed(&s.handle, &track)
        })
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
