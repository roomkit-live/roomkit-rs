//! An execution outlives its provider id, which an abandonment or a send releases.
use super::{Call, Entry, Inner, lock};
use roomkit::voice::VoiceBackend;
use std::collections::{HashMap, VecDeque};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;

pub(super) const ENDED: &str = "The session ended";
const ABANDONED: &str = "The provider abandoned this call";
mod admission;
mod endings;

#[derive(Default)]
pub(crate) struct Book {
    tasks: watch::Sender<usize>,
    mute_changes: VecDeque<bool>,
    notifying_mute: bool,
    owners: HashMap<String, Arc<Execution>>,
    running: Vec<Arc<Execution>>,
    awaiting: usize,
    generation: u64,
}

impl Book {
    pub(crate) fn tasks(&self) -> watch::Receiver<usize> {
        self.tasks.subscribe()
    }
    /// Whether a call is in flight.
    pub(crate) fn busy(&self) -> bool {
        self.running.iter().any(|call| call.booked)
    }
    pub(crate) fn settled(&self) -> bool {
        !self.busy() && self.awaiting == 0
    }
    pub(crate) fn answer_started(&mut self) -> bool {
        self.generation = self.generation.wrapping_add(1);
        std::mem::take(&mut self.awaiting) != 0
    }
    pub(crate) fn expect_answer(&mut self) -> u64 {
        self.awaiting += 1;
        self.generation
    }
    pub(crate) fn withdraw(&mut self, generation: u64) {
        if self.generation == generation {
            self.awaiting = self.awaiting.saturating_sub(1);
        }
    }
    fn muting(&self) -> bool {
        self.running.iter().any(|c| c.mutes)
    }

    fn queue_mute(&mut self, muted: bool) -> bool {
        self.mute_changes.push_back(muted);
        !std::mem::replace(&mut self.notifying_mute, true)
    }
    fn release(&mut self, call: &Arc<Execution>) -> bool {
        if self
            .owners
            .get(&call.id)
            .is_some_and(|owner| Arc::ptr_eq(owner, call))
        {
            self.owners.remove(&call.id);
            true
        } else {
            false
        }
    }

    pub(crate) fn abandon(&mut self, ids: &[String]) {
        for id in ids {
            if let Some(call) = self.owners.remove(id)
                && !call.is_caller()
                && !call.reported.load(Ordering::Acquire)
            {
                call.cut(ABANDONED);
            }
        }
    }
}

pub(crate) struct Execution {
    ticket: Option<admission::Ticket>,
    id: String,
    session_id: String,
    mutes: bool,
    booked: bool,
    pub(super) kind: super::CallKind,
    pub(super) origin: roomkit_ai::ToolCallOrigin,
    pub(super) reported: AtomicBool,
    pub(super) report_interrupts: watch::Sender<()>,
    stop: watch::Sender<Option<&'static str>>,
    done: watch::Sender<bool>,
    spared: AtomicBool,
    joining_close: watch::Sender<bool>,
}

impl Execution {
    pub(super) fn spared(&self) -> bool {
        self.spared.load(Ordering::Acquire)
    }
    fn is_caller(&self) -> bool {
        self.origin.is_current()
    }
    fn mark_closing_handler(&self) {
        if self.is_caller() {
            self.joining_close.send_replace(true);
        }
    }
    pub(super) fn cut(&self, reason: &'static str) {
        self.report_interrupts.send_replace(());
        self.stop.send_if_modified(|stop| {
            if stop.is_some() {
                false
            } else {
                *stop = Some(reason);
                true
            }
        });
    }
    pub(super) async fn interrupted(&self) -> &'static str {
        let mut stop = self.stop.subscribe();
        // The sender belongs to this execution for the entire wait.
        stop.wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|reason| *reason)
            .unwrap_or(ENDED)
    }
    async fn wait_at_close(&self) {
        let mut callers = roomkit::shutdown_caller_changes();
        let mut joined = self.joining_close.subscribe();
        while !*joined.borrow_and_update() && !self.is_caller() {
            let changed = async {
                match &mut callers {
                    Some(rx) => {
                        let _ = rx.changed().await;
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                () = self.wait() => return,
                _ = joined.changed() => {},
                () = changed => {},
            }
        }
    }
    pub(super) async fn wait(&self) {
        let mut done = self.done.subscribe();
        drop(done.wait_for(|finished| *finished).await);
    }
}

// Deliver mute transitions in admission order, outside the book lock: a
// transport can synchronously notify the channel while changing its input.
fn publish_mute(entry: &Entry, transport: &dyn VoiceBackend) {
    loop {
        let mut book = lock(&entry.calls);
        let Some(muted) = book.mute_changes.pop_front() else {
            book.notifying_mute = false;
            return;
        };
        drop(book);
        transport.set_input_muted(&entry.session, muted);
    }
}

pub(super) struct Reservation {
    entry: Arc<Entry>,
    transport: Arc<dyn VoiceBackend>,
    pub(super) call: Arc<Execution>,
}

impl Reservation {
    pub(super) fn take(inner: &Inner, entry: &Arc<Entry>, call: &mut Call) -> Self {
        let mutes = lock(&inner.options).mute_on_tool_call;
        let mut book = lock(&entry.calls);
        let booked = !call.id.is_empty() && !book.owners.contains_key(&call.id);
        let ticket = if booked {
            admission::Ticket::reserve(&inner.schedule, &book, call)
        } else {
            None
        };
        let execution = Arc::new(Execution {
            ticket,
            id: call.id.clone(),
            session_id: entry.session.id.clone(),
            booked,
            kind: call.destination.kind(),
            mutes: booked
                && mutes
                && call.mute_input
                && call.destination.kind() == super::CallKind::Provider,
            origin: roomkit_ai::ToolCallOrigin::default(),
            reported: AtomicBool::new(false),
            spared: AtomicBool::new(false),
            joining_close: watch::Sender::new(false),
            report_interrupts: watch::Sender::default(),
            stop: watch::Sender::new(None),
            done: watch::Sender::new(false),
        });
        if booked {
            book.owners.insert(call.id.clone(), Arc::clone(&execution));
        } else {
            call.refuse_id();
        }
        let notify = execution.mutes && !book.muting() && book.queue_mute(true);
        book.running.push(Arc::clone(&execution));
        book.tasks.send_modify(|count| *count += 1);
        if *entry.ending.borrow()
            || entry.session.state() == roomkit::voice::VoiceSessionState::Ended
        {
            execution.cut(ENDED);
        }
        drop(book);
        if notify {
            publish_mute(entry, inner.transport.as_ref());
        }
        entry.flows.update_idle(entry);
        Self {
            entry: Arc::clone(entry),
            transport: Arc::clone(&inner.transport),
            call: execution,
        }
    }

    pub(super) fn begin_send(&self) -> Option<u64> {
        let mut book = lock(&self.entry.calls);
        if *self.entry.ending.borrow()
            || self.entry.session.state() == roomkit::voice::VoiceSessionState::Ended
            || !book.release(&self.call)
        {
            return None;
        }
        Some(book.expect_answer())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.release_ticket();
        let mut book = lock(&self.entry.calls);
        book.release(&self.call);
        book.running.retain(|c| !Arc::ptr_eq(c, &self.call));
        let notify = self.call.mutes && !book.muting() && book.queue_mute(false);
        drop(book);
        // The call counts as done once the input it held is released: a
        // drain that sees no call left sees the input unmuted, as Python's
        // call releases it before the channel is idle (RFC §12.4). A change
        // handed to a thread already publishing goes out before that
        // thread's own call counts done, so the drain waits for it too.
        let _ended = Ended {
            entry: &self.entry,
            call: &self.call,
        };
        if notify {
            publish_mute(&self.entry, self.transport.as_ref());
        }
    }
}

/// Ends a call when dropped, after its unmute or the transport's panic in
/// it: updates idle, then counts the call done and tells its waiters.
struct Ended<'a> {
    entry: &'a Entry,
    call: &'a Execution,
}

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.entry.flows.update_idle(self.entry);
        lock(&self.entry.calls)
            .tasks
            .send_modify(|count| *count -= 1);
        self.call.done.send_replace(true);
    }
}
