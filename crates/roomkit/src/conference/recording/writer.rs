//! Only a writer's own task waits for its synchronous recorder.
use super::{
    Arc, AtomicU64, AudioChunk, ConferenceChannel, ConferenceTrack, ConversationStore,
    RecordingTrack, Recordings, Unit, watch,
};
use crate::{
    ChannelError,
    recorder::{MediaRecordingHandle, MediaRecordingResult},
    tasks::Marks,
};
use std::{
    collections::VecDeque,
    sync::{Mutex, PoisonError, atomic::Ordering},
};
use tokio::sync::{Notify, oneshot};

type Samples = (bytes::Bytes, f64);
#[derive(Default)]
struct Backlog {
    pending: VecDeque<Samples>,
    closing: bool,
    refused: bool,
    reported: bool,
}
struct Queue {
    backlog: Mutex<Backlog>,
    notify: Notify,
    idle: watch::Sender<bool>,
    dropped: Arc<AtomicU64>,
    capacity: usize,
}
impl Queue {
    fn stop(&self) {
        self.backlog
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .closing = true;
        self.notify.notify_one();
    }
    fn discard(&self) {
        let mut q = self.backlog.lock().unwrap_or_else(PoisonError::into_inner);
        q.refused = true;
        self.dropped
            .fetch_add(q.pending.len() as u64, Ordering::Relaxed);
        q.pending.clear();
        self.idle.send_replace(true);
    }
    async fn next(&self) -> Option<VecDeque<Samples>> {
        loop {
            {
                let mut q = self.backlog.lock().unwrap_or_else(PoisonError::into_inner);
                if !q.pending.is_empty() {
                    return Some(std::mem::take(&mut q.pending));
                }
                self.idle.send_replace(true);
                if q.closing {
                    return None;
                }
            }
            self.notify.notified().await;
        }
    }
}
pub(in crate::conference) struct Writer {
    queue: Arc<Queue>,
    spec: Arc<RecordingTrack>,
    done: oneshot::Receiver<bool>,
}
impl Drop for Writer {
    fn drop(&mut self) {
        self.queue.stop();
    }
}
impl Writer {
    pub(super) fn start<S: ConversationStore>(
        ch: &ConferenceChannel<S>,
        unit: Unit,
        track: ConferenceTrack,
        spec: RecordingTrack,
        provider: &Arc<Recordings>,
        dropped: Arc<AtomicU64>,
    ) -> Self {
        let queue = Arc::new(Queue {
            backlog: Mutex::default(),
            notify: Notify::new(),
            idle: watch::Sender::new(false),
            dropped,
            capacity: ch.0.options.max_queued_frames,
        });
        let spec = Arc::new(spec);
        let worker = Worker {
            provider: Arc::clone(provider),
            queue: Arc::clone(&queue),
            spec: Arc::clone(&spec),
        };
        let running = provider.running.subscribe();
        let weak = Arc::downgrade(&ch.0);
        let (completed, done) = oneshot::channel();
        tokio::spawn(Marks::current().with(unit).scoped(async move {
            let success = worker.run(unit, track, weak).await;
            worker.queue.discard();
            drop(running);
            let _sent = completed.send(success);
        }));
        Self { queue, spec, done }
    }
    pub(super) fn idle(&self) -> watch::Receiver<bool> {
        self.queue.idle.subscribe()
    }
    pub(super) fn submit(&self, frame: AudioChunk) {
        let mut q = self
            .queue
            .backlog
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if q.refused
            || q.closing
            || self.spec.codec != frame.format
            || self.spec.sample_rate != Some(frame.sample_rate)
            || self.spec.channels != Some(frame.channels)
        {
            if !q.reported {
                tracing::warn!("conference recorder refused audio or track format changed");
                q.reported = true;
            }
            self.queue.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if q.pending.len() >= self.queue.capacity {
            q.pending.pop_front();
            self.queue.dropped.fetch_add(1, Ordering::Relaxed);
        }
        q.pending
            .push_back((frame.data, super::super::lane::now() * 1000.0));
        self.queue.idle.send_replace(false);
        self.queue.notify.notify_one();
    }
    pub(in crate::conference) async fn finish<S: ConversationStore>(
        mut self,
        ch: &ConferenceChannel<S>,
    ) -> bool {
        self.queue.stop();
        let mut success = false;
        if !ch
            .within_budget(async {
                success = (&mut self.done).await.unwrap_or(false);
            })
            .await
        {
            self.queue.discard();
            if !ch.state().closed {
                ch.background(async move {
                    let _settled = tokio::time::timeout(super::DRAIN, &mut self.done).await;
                });
            }
            tracing::warn!("conference recording exceeded its shutdown budget");
        }
        success
    }
}

#[derive(Clone)]
struct Worker {
    provider: Arc<Recordings>,
    spec: Arc<RecordingTrack>,
    queue: Arc<Queue>,
}
impl Worker {
    fn open(&self, room_id: String) -> Result<MediaRecordingHandle, ChannelError> {
        let recorder = &self.provider.provider;
        let mut handle = recorder.on_recording_start(
            &self
                .provider
                .settings(self.spec.sample_rate.unwrap_or_default()),
        )?;
        handle.room_id = room_id;
        if let Err(error) = recorder.on_track_added(&handle, &self.spec) {
            if recorder.on_recording_stop(&handle).is_err() {
                tracing::warn!("unused conference recording failed to close");
            }
            return Err(error);
        }
        Ok(handle)
    }
    fn finalize(
        &self,
        handle: &MediaRecordingHandle,
    ) -> Result<(MediaRecordingResult, bool), ChannelError> {
        let recorder = &self.provider.provider;
        let flushed = recorder.on_track_removed(handle, &self.spec).is_ok();
        if !flushed {
            tracing::warn!("conference recording track flush failed");
        }
        recorder.on_recording_stop(handle).map(|r| (r, flushed))
    }
    async fn write(&self, handle: &MediaRecordingHandle) {
        while let Some(batch) = self.queue.next().await {
            let pending = batch.len() as u64;
            let worker = self.clone();
            let h = handle.clone();
            let written = tokio::task::spawn_blocking(move || {
                let mut count = 0;
                for (data, at) in batch {
                    if worker
                        .provider
                        .provider
                        .on_data(&h, &worker.spec, &data, Some(at))
                        .is_err()
                    {
                        break;
                    }
                    count += 1;
                }
                count
            })
            .await
            .unwrap_or_default();
            if pending > written {
                self.queue
                    .dropped
                    .fetch_add(pending - written, Ordering::Relaxed);
                tracing::warn!("conference recorder lost audio");
            }
        }
    }
    async fn run<S: ConversationStore>(
        &self,
        unit: Unit,
        track: ConferenceTrack,
        weak: std::sync::Weak<super::super::Inner<S>>,
    ) -> bool {
        let room_id = track.room_id.to_string();
        let worker = self.clone();
        let Ok(Ok(handle)) = tokio::task::spawn_blocking(move || worker.open(room_id)).await else {
            tracing::warn!("conference recording failed to open");
            return false;
        };
        if let Some(ch) = weak.upgrade().map(ConferenceChannel) {
            ch.recording_opened(unit, &track, &self.spec, &handle.id)
                .await;
        }
        self.write(&handle).await;
        let worker = self.clone();
        let Ok(Ok((result, flushed))) =
            tokio::task::spawn_blocking(move || worker.finalize(&handle)).await
        else {
            tracing::warn!("conference recording finalization failed");
            return false;
        };
        if let Some(ch) = weak.upgrade().map(ConferenceChannel) {
            ch.recording_finished(unit, &track, result).await;
        }
        flushed
    }
}
