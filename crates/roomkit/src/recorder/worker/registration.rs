//! A failed or cancelled declaration has a matching removal on the same FIFO,
//! even if storage only accepts the track after the caller has timed out.
use super::{Job, Receipt, RecordingTrack, Writer, failed};
use crate::RoomKitError;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
    mpsc,
};

struct Pending {
    jobs: Weak<mpsc::Sender<Job>>,
    accepted: Arc<AtomicBool>,
    track: Arc<RecordingTrack>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        let Some(jobs) = self.jobs.upgrade() else {
            return;
        };
        let accepted = Arc::clone(&self.accepted);
        let track = Arc::clone(&self.track);
        if jobs
            .send(Box::new(move |sink| {
                if accepted.load(Ordering::Acquire)
                    && let Err(error) = sink.recorder.on_track_removed(&sink.handle, &track)
                {
                    tracing::warn!(%error, "could not roll back recording track");
                }
            }))
            .is_err()
        {
            tracing::warn!("recording worker gone before track rollback");
        }
    }
}

#[derive(Default)]
pub(in crate::recorder) struct Declarations {
    pending: Vec<Pending>,
    receipts: Vec<Receipt>,
}
impl Declarations {
    pub(in crate::recorder) fn queue(
        &mut self,
        writers: &[Writer],
        track: &Arc<RecordingTrack>,
    ) -> Result<(), RoomKitError> {
        for writer in writers {
            let accepted = Arc::new(AtomicBool::new(false));
            let success = Arc::clone(&accepted);
            let declaration = Arc::clone(track);
            let receipt = writer.send(move |sink| {
                sink.recorder.on_track_added(&sink.handle, &declaration)?;
                success.store(true, Ordering::Release);
                Ok(())
            })?;
            self.pending.push(Pending {
                jobs: Arc::downgrade(&writer.jobs),
                accepted,
                track: Arc::clone(track),
            });
            self.receipts.push(receipt);
        }
        Ok(())
    }
    pub(in crate::recorder) async fn wait(&mut self) -> Result<(), RoomKitError> {
        let receipts = std::mem::take(&mut self.receipts);
        if receipts.is_empty() {
            return Ok(());
        }
        tokio::task::spawn_blocking(move || receipts.into_iter().try_for_each(Receipt::wait))
            .await
            .map_err(failed)?
    }
    pub(in crate::recorder) fn commit(self, tracks: &[Arc<RecordingTrack>]) {
        // A publisher can leave while a new recorder replays track declarations.
        for mut pending in self.pending {
            if tracks
                .iter()
                .any(|track| Arc::ptr_eq(track, &pending.track))
            {
                pending.jobs = Weak::new();
            }
        }
    }
}

impl Writer {
    pub(in crate::recorder) fn remove(
        &self,
        track: &Arc<RecordingTrack>,
    ) -> Result<Receipt, RoomKitError> {
        let (tx, rx) = mpsc::channel();
        let track = Arc::clone(track);
        self.jobs
            .send(Box::new(move |s| {
                s.flush(&track);
                drop(tx.send(s.recorder.on_track_removed(&s.handle, &track)));
            }))
            .map_err(failed)?;
        Ok(Receipt(rx))
    }
}
