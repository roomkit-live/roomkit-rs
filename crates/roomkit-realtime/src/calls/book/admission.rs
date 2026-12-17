//! Per-session admission before the gate and model projection after it (RFC §12.4).
//! Reservation order is known synchronously, before the runtime polls the handlers.

use super::{Book, Call, Reservation, lock};
use crate::calls::execute::Answer;
use roomkit::model::ToolCallOutcome;
use roomkit_ai::execution::{STALE_TOOL_RESULT, ToolSchedule};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

pub(super) struct Ticket {
    name: String,
    earlier: Vec<watch::Receiver<bool>>,
    finished: watch::Sender<bool>,
    active: AtomicBool,
    stale: AtomicBool,
}

impl Ticket {
    pub(super) fn reserve(schedule: &ToolSchedule, book: &Book, call: &Call) -> Option<Self> {
        if schedule.concurrency.is_empty() && schedule.invalidation.is_empty() {
            return None;
        }
        let name = &call.name;
        let earlier = book
            .running
            .iter()
            .filter_map(|run| run.ticket.as_ref())
            .filter(|prior| {
                schedule.barrier(name)
                    || schedule.barrier(&prior.name)
                    || schedule.shares_group(name, &prior.name)
            })
            .map(|prior| prior.finished.subscribe())
            .collect();
        Some(Self {
            name: name.clone(),
            earlier,
            finished: watch::Sender::new(false),
            active: AtomicBool::new(false),
            stale: AtomicBool::new(false),
        })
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
        run: impl Future<Output = Result<Answer, roomkit::ChannelError>>,
    ) -> Result<Answer, roomkit::ChannelError> {
        let Some(ticket) = &self.call.ticket else {
            return run.await;
        };
        for mut earlier in ticket.earlier.iter().cloned() {
            drop(earlier.wait_for(|done| *done).await);
        }
        let _permit = schedule.admission(&ticket.name).await;
        {
            // The same lock linearizes a reader's start and a writer's completion.
            let _book = lock(&self.entry.calls);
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
        Ok(answer)
    }
}
