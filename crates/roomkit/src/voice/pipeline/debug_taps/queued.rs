//! A native transport delivers its diagnostic callbacks before the processed PCM.
//! File I/O stays on the writer, so a slow disk cannot stall that delivery.
use super::{AudioFrame, Tap, write_frames};
use std::{
    sync::{Mutex, PoisonError, mpsc},
    thread::{self, JoinHandle},
};

type Batch = Vec<(&'static str, AudioFrame)>;

pub(super) struct Writer {
    sender: Mutex<Option<mpsc::SyncSender<Batch>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Writer {
    pub(super) fn start(mut taps: Vec<Tap>) -> Option<Self> {
        let (tx, rx) = mpsc::sync_channel::<Batch>(128);
        let worker = thread::Builder::new()
            .name("roomkit-aec-wav".into())
            .spawn(move || {
                for batch in rx {
                    let frames: Vec<_> =
                        batch.iter().map(|(stage, frame)| (*stage, frame)).collect();
                    if let Err(error) = write_frames(&mut taps, &frames) {
                        tracing::warn!(%error, "disabling microphone WAV capture for this session");
                        break;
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
        let mut sender = self.sender.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(tx) = sender.as_ref() else { return };
        let batch = frames
            .iter()
            .map(|&(stage, frame)| (stage, frame.clone()))
            .collect();
        if let Err(error) = tx.try_send(batch) {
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
