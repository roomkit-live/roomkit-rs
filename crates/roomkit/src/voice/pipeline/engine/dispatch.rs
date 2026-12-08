//! A DSP worker hands owned notifications to one ordered receiver per stream.
use super::VoiceSession;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::{runtime::Handle, sync::mpsc};

type Callback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
pub(super) struct Dispatch {
    home: Option<Handle>,
    sender: Option<mpsc::UnboundedSender<Callback>>,
}

impl Dispatch {
    pub(super) fn activate(&mut self) {
        self.home = Handle::try_current().ok();
    }

    /// The caller holds the stream's DSP lock while sending. The receiver
    /// invokes application code outside that lock, in the same stream order.
    pub(super) fn worker(
        &mut self,
        session: &Arc<VoiceSession>,
        ended: &Arc<AtomicBool>,
        fallback: Option<&Handle>,
    ) -> Option<Worker> {
        let home = self.home.as_ref().or(fallback)?;
        let sender = self.sender.get_or_insert_with(|| {
            let (sender, mut receiver) = mpsc::unbounded_channel::<Callback>();
            home.spawn(async move {
                while let Some(callback) = receiver.recv().await {
                    callback();
                }
            });
            sender
        });
        Some(Worker {
            sender: sender.clone(),
            session: Arc::clone(session),
            ended: Arc::clone(ended),
        })
    }
}

pub(super) struct Worker {
    sender: mpsc::UnboundedSender<Callback>,
    session: Arc<VoiceSession>,
    ended: Arc<AtomicBool>,
}

impl Worker {
    pub(super) fn send(&self, callback: impl FnOnce(&VoiceSession, &AtomicBool) + Send + 'static) {
        let session = Arc::clone(&self.session);
        let ended = Arc::clone(&self.ended);
        let job = move || {
            if !ended.load(Ordering::Acquire) {
                callback(&session, &ended);
            }
        };
        if self.sender.send(Box::new(job)).is_err() {
            tracing::warn!("capture callback dropped because the session runtime has closed");
        }
    }
}
