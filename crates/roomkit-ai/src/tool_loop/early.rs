//! Leading read-only calls can overlap the provider's stream (RFC §6.4).
//! Their futures belong to the reader, so dropping a stream drops every
//! pending handler. The same futures join the ordinary first batch.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::Arc;

use super::generation::{Called, MAX_CALLS_PER_ROUND};
use super::tool_events::Running;
use super::{Loop, ToolEnd, TurnItem};
use crate::provider::{ProviderError, StreamToolCall};
use crate::steering::Steering;
use crate::stream::Yielder;
use crate::tools::AiTool;

type Outcome = Result<ToolEnd, ProviderError>;
type Output = Yielder<Result<TurnItem, ProviderError>>;

pub(super) enum Read {
    Pending(Pin<Box<dyn Future<Output = Outcome> + Send>>),
    Done(Box<Outcome>),
}

#[derive(Default)]
pub(super) struct Early {
    pub(super) round: u32,
    pub(super) calls: Vec<Called>,
    pub(super) reads: Vec<Read>,
    pub(super) running: Option<Running>,
}

impl Loop {
    pub(super) fn early_declarations<'a>(&self, round: u32, tools: &'a [AiTool]) -> &'a [AiTool] {
        if !self.schedule.early.is_empty()
            && self.budget.is_none()
            && round < self.bounds.max_rounds
            && !self.repeat_guard.force_stopped()
            && self.provider.dyn_supports_structured_streaming()
        {
            tools
        } else {
            &[]
        }
    }
}

impl Early {
    pub(super) fn new(round: u32) -> Self {
        Self {
            round,
            ..Self::default()
        }
    }

    /// Poll each handler as the provider advances, even when the next event
    /// is already available. Keep finished outcomes until the batch joins.
    pub(super) async fn during<F: Future>(&mut self, work: F) -> F::Output {
        if self.reads.is_empty() {
            return work.await;
        }
        let mut work = pin!(work);
        poll_fn(|cx| {
            for (index, read) in self.reads.iter_mut().enumerate() {
                if let Read::Pending(task) = read
                    && let std::task::Poll::Ready(end) = task.as_mut().poll(cx)
                {
                    if let (Some(running), Ok(done)) = (&mut self.running, &end) {
                        running.finished_early(index, done);
                    }
                    *read = Read::Done(Box::new(end));
                }
            }
            work.as_mut().poll(cx)
        })
        .await
    }

    pub(super) async fn offer(
        &mut self,
        (owner, declared): (&Arc<Loop>, &[AiTool]),
        call: &StreamToolCall,
        position: usize,
        (steering, out, limits): (&Steering, &Output, &super::Limits),
    ) {
        if declared.is_empty()
            || limits.passed().is_some()
            || position != self.reads.len()
            || position >= MAX_CALLS_PER_ROUND
            || call.partial
            || call.garbled
            || call.served.is_some()
            || steering.cancelled()
            || owner.repeat_guard.force_stopped()
            || !owner.schedule.early.contains(&call.name)
            || owner
                .schedule
                .invalidation
                .get(&call.name)
                .is_some_and(|targets| !targets.is_empty())
            || !matches!(
                owner.schedule.concurrency.get(&call.name),
                None | Some(crate::ToolConcurrency::Parallel)
            )
            || self.calls.iter().any(|prior| prior.call.id == call.id)
            || !declared
                .iter()
                .any(|tool| tool.name == call.name && !tool.changes_state)
        {
            return;
        }
        let mut called = Called::announce(call.clone(), false);
        if called.duplicate {
            self.calls.push(called);
            return;
        }
        owner.take_intents(std::slice::from_mut(&mut called));
        self.calls.push(called.clone());
        out.give(Ok(TurnItem::ToolStart(called.call.clone()))).await;
        if steering.cancelled() {
            return;
        }
        let single = std::iter::once(&called.call);
        if let Some(running) = &mut self.running {
            running.extend(single);
        } else {
            self.running = Some(Running::start(owner.tool_events(self.round, true), single));
        }
        let lifetime = steering.lifetime();
        let owner = Arc::clone(owner);
        self.reads.push(Read::Pending(Box::pin(async move {
            let mut ran = called.call.clone();
            owner.serve(&called, 0, lifetime, &mut ran).await
        })));
    }

    /// Keep completed outcomes and close any calls still running when the
    /// generation failed or the turn was cut.
    pub(super) async fn abort(mut self, owner: &Loop, out: &Output) {
        // A provider-owned call may have claimed the last id. Its duplicate
        // still awaits the ordinary boundary and has no start row to close.
        self.calls.retain(|called| !called.duplicate);
        for end in owner.unstarted_calls(&self.calls, self.reads).await {
            out.give(Ok(TurnItem::ToolEnd(end))).await;
        }
    }
}
