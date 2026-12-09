//! A native transport delivers its diagnostic callbacks before the processed PCM.
//! File I/O stays on the writer, so a slow disk cannot stall that delivery.
use super::{AudioFrame, Tracks};
use std::{
    sync::{Mutex, PoisonError, mpsc},
    thread::{self, JoinHandle},
};

enum Write {
    Frames(Vec<(&'static str, AudioFrame)>),
    Segment(AudioFrame),
}

pub(super) struct Writer {
    sender: Mutex<Option<mpsc::SyncSender<Write>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Writer {
    pub(super) fn start(mut tracks: Tracks) -> Option<Self> {
        let (tx, rx) = mpsc::sync_channel::<Write>(128);
        let worker = thread::Builder::new()
            .name("roomkit-capture-wav".into())
            .spawn(move || {
                for request in rx {
                    match request {
                        Write::Frames(batch) => {
                            let frames: Vec<_> =
                                batch.iter().map(|(stage, frame)| (*stage, frame)).collect();
                            tracks.frames(&frames);
                            if tracks.is_empty() {
                                break;
                            }
                        }
                        Write::Segment(frame) => tracks.segment(&frame),
                    }
                }
            })
            .inspect_err(|e| tracing::warn!(%e, "cannot start microphone WAV writer"))
            .ok()?;
        Some(Self {
            sender: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(worker)),
        })
    }

    pub(super) fn submit(&self, frames: &[(&'static str, &AudioFrame)]) {
        self.send(|| {
            Write::Frames(
                frames
                    .iter()
                    .map(|&(stage, frame)| (stage, frame.clone()))
                    .collect(),
            )
        });
    }

    pub(super) fn segment(&self, frame: AudioFrame) {
        self.send(|| Write::Segment(frame));
    }

    fn send(&self, request: impl FnOnce() -> Write) {
        let mut sender = self.sender.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(tx) = sender.as_ref() else { return };
        if let Err(error) = tx.try_send(request()) {
            tracing::warn!(%error, "stopping diagnostic WAV capture for this session; voice continues");
            sender.take();
        }
    }

    pub(super) fn close(&self) {
        self.sender
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(worker) = self
            .worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            && worker.join().is_err()
        {
            tracing::warn!("microphone WAV writer stopped unexpectedly");
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.close();
    }
}
