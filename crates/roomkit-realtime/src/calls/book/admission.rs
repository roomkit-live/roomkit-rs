//! Per-session admission before the gate and model projection after it (RFC §12.4).
//! Reservation order is known synchronously, before the runtime polls the handlers.

use super::{Book, Call, Reservation, lock};
use crate::calls::execute::Answer;
use roomkit::model::ToolCallOutcome;
use roomkit_ai::{
    ToolConcurrency,
    execution::{Relay, STALE_TOOL_RESULT, ToolSchedule},
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

pub(super) struct Ticket {
    name: String,
    relay: Option<Relay>,
    groups: Vec<Arc<tokio::sync::Mutex<()>>>,
    earlier: Vec<watch::Receiver<bool>>,
    finished: watch::Sender<bool>,
    active: AtomicBool,
    stale: AtomicBool,
}

impl Ticket {
    pub(super) fn reserve(schedule: &ToolSchedule, book: &Book, call: &Call) -> Option<Self> {
        let relay = if matches!(call.destination, super::super::Destination::Backend(_)) {
            Relay::take()
        } else {
            None
        };
        if relay.is_none() && schedule.concurrency.is_empty() && schedule.invalidation.is_empty() {
            return None;
        }
        let name = &call.name;
        let mut groups = Vec::new();
        if let Some(ToolConcurrency::Exclusive(group)) = schedule.concurrency.get(name) {
            groups.push(Arc::clone(group));
        }
        if let Some(group) = relay.as_ref().and_then(|r| r.group.as_ref()) {
            groups.push(Arc::clone(group));
        }
        // Two sessions may need the same two locks in opposite roles.
        groups.sort_unstable_by_key(Arc::as_ptr);
        groups.dedup_by(|a, b| Arc::ptr_eq(a, b));
        let earlier = book
            .running
            .iter()
            .filter_map(|run| run.ticket.as_ref())
            .filter(|prior| {
                schedule.barrier(name)
                    || schedule.barrier(&prior.name)
                    || groups
                        .iter()
                        .any(|group| prior.groups.iter().any(|held| Arc::ptr_eq(group, held)))
            })
            .map(|prior| prior.finished.subscribe())
            .collect();
        Some(Self {
            name: name.clone(),
            groups,
            relay,
            earlier,
            finished: watch::Sender::new(false),
            active: AtomicBool::new(false),
            stale: AtomicBool::new(false),
        })
    }

    async fn enter(&self) -> Vec<tokio::sync::MutexGuard<'_, ()>> {
        // Do not hold a lock needed by a call ahead of this one.
        for mut earlier in self.earlier.iter().cloned() {
            drop(earlier.wait_for(|done| *done).await);
        }
        let mut held = Vec::new();
        for group in &self.groups {
            held.push(group.lock().await);
        }
        held
    }

    pub(super) fn release(&self) {
        self.active.store(false, Ordering::Release);
        self.finished.send_replace(true);
    }
}

impl Reservation {
    /// Cancellation drops the handler future. Release its ticket before delivery,
    /// including when it never reached the gate.
    pub(in crate::calls) fn release_ticket(&self) {
        if let Some(ticket) = &self.call.ticket {
            ticket.release();
        }
    }

    pub(in crate::calls) async fn execute(
        &self,
        schedule: &ToolSchedule,
        words: impl Future<Output = ()>,
        run: impl Future<Output = Result<Answer, roomkit::ChannelError>>,
    ) -> Result<Option<Answer>, roomkit::ChannelError> {
        let Some(ticket) = &self.call.ticket else {
            words.await;
            return run.await.map(Some);
        };
        let enter = async {
            words.await;
            ticket.enter().await
        };
        let _held = if let Some(relay) = &ticket.relay {
            tokio::select! {
                biased;
                () = relay.cancelled() => return Ok(None),
                held = enter => held,
            }
        } else {
            enter.await
        };
        {
            // The same lock linearizes a reader's start and a writer's completion.
            let _book = lock(&self.entry.calls);
            if ticket.relay.as_ref().is_some_and(Relay::is_cancelled) {
                return Ok(None);
            }
            ticket.active.store(true, Ordering::Release);
        }
        let mut answer = run.await?;
        let book = lock(&self.entry.calls);
        ticket.active.store(false, Ordering::Release);
        if answer.outcome == ToolCallOutcome::Served {
            if let Some(targets) = schedule.invalidation.get(&ticket.name) {
                for read in book.running.iter().filter_map(|run| run.ticket.as_ref()) {
                    if read.active.load(Ordering::Acquire) && targets.contains(&read.name) {
                        read.stale.store(true, Ordering::Release);
                    }
                }
            }
            if ticket.stale.load(Ordering::Acquire) {
                // The hooks judged the original. Replace only the outgoing copy.
                answer.text = STALE_TOOL_RESULT.into();
                answer.parts = None;
                answer.whole = false;
            }
        }
        Ok(Some(answer))
    }
}
