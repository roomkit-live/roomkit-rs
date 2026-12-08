//! Deliver capture notifications in submission order on a session's async runtime.
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, ThreadId},
};
use tokio::{runtime::Handle, sync::mpsc, task};

tokio::task_local! {
    static DELIVERING: Arc<AtomicBool>;
}

#[derive(Clone)]
pub(super) struct Home {
    runtime: Handle,
    thread: ThreadId,
    task: Option<task::Id>,
}

impl Home {
    pub(super) fn current() -> Option<Self> {
        Some(Self {
            runtime: Handle::try_current().ok()?,
            thread: thread::current().id(),
            task: task::try_id(),
        })
    }

    fn is_here(&self) -> bool {
        // A blocking worker also carries the runtime's handle. Only the
        // activation thread or its Tokio task is known to be a direct caller.
        (thread::current().id() == self.thread
            || self.task.is_some() && self.task == task::try_id())
            && Handle::try_current().is_ok_and(|current| current.id() == self.runtime.id())
    }
}

type Callback = Box<dyn FnOnce() + Send>;
struct Queued {
    call: Callback,
    pending: Arc<AtomicUsize>,
}

impl Queued {
    fn deliver(self) {
        (self.call)();
        self.pending.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Clone)]
struct Mailbox {
    tx: mpsc::UnboundedSender<Queued>,
    pending: Arc<AtomicUsize>,
}

impl Mailbox {
    fn new(home: &Home) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Queued>();
        home.runtime.spawn(async move {
            while let Some(job) = rx.recv().await {
                job.deliver();
            }
        });
        Self {
            tx,
            pending: Arc::default(),
        }
    }

    fn send(&self, call: impl FnOnce() + Send + 'static) {
        self.pending.fetch_add(1, Ordering::AcqRel);
        if self
            .tx
            .send(Queued {
                call: Box::new(call),
                pending: Arc::clone(&self.pending),
            })
            .is_err()
        {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            tracing::warn!("capture callback dropped because the session runtime has closed");
        }
    }
}

#[derive(Default)]
pub(super) struct Dispatch {
    home: Option<Home>,
    mailbox: Option<Mailbox>,
}

impl Dispatch {
    pub(super) fn activate(&mut self, fallback: Option<&Home>) {
        self.home = Home::current()
            .filter(|active| fallback.is_none_or(|home| active.runtime.id() != home.runtime.id()));
    }

    /// Enqueue under the stream's DSP lock so concurrent workers cannot reverse
    /// the order of completed frames. Application listeners run outside it.
    fn mailbox(&mut self, fallback: Option<&Home>, from_worker: bool) -> Option<&Mailbox> {
        let home = self.home.as_ref().or(fallback)?;
        if !from_worker
            && home.is_here()
            && self
                .mailbox
                .as_ref()
                .is_none_or(|m| m.pending.load(Ordering::Acquire) == 0)
        {
            return None;
        }
        Some(self.mailbox.get_or_insert_with(|| Mailbox::new(home)))
    }
}

/// Owning the original session permits listeners to outlive a capture submission.
pub(super) struct Worker {
    mailbox: Mailbox,
    session: Arc<super::VoiceSession>,
    ended: Arc<AtomicBool>,
}

impl Worker {
    pub(super) fn for_frame(
        stream: &mut super::Stream,
        session: &super::VoiceSession,
        fallback: Option<&Home>,
        from_worker: bool,
    ) -> Result<Option<Self>, super::ChannelError> {
        // A listener can synchronously submit another frame for its own stream.
        if !from_worker
            && DELIVERING
                .try_with(|active| Arc::ptr_eq(active, &stream.ended))
                .unwrap_or(false)
        {
            return Ok(None);
        }
        let Some(mailbox) = stream.dispatch.mailbox(fallback, from_worker) else {
            return Ok(None);
        };
        Ok(Some(Self {
            mailbox: mailbox.clone(),
            session: stream.session.upgrade().filter(|candidate| std::ptr::eq(candidate.as_ref(), session))
                .ok_or("call process_inbound_from_worker with an Arc<VoiceSession> for deferred capture")?,
            ended: Arc::clone(&stream.ended),
        }))
    }

    pub(super) fn send(&self, call: impl FnOnce(&super::VoiceSession) + Send + 'static) {
        let session = Arc::clone(&self.session);
        let ended = Arc::clone(&self.ended);
        self.mailbox.send(move || {
            if !ended.load(Ordering::Acquire) {
                DELIVERING.sync_scope(ended, || call(&session));
            }
        });
    }
}
