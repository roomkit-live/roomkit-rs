//! A pass's hooks and what follows them (RFC §10.1 steps 9 to 12): the
//! `BEFORE_BROADCAST` chain, the room read again as the hooks left it, the
//! next index, the source check, the commit and its broadcast plan.
//!
//! A hook runs under the room lock, and code it runs may take the lock
//! again (RFC §13.5): commit an event ahead of this one, close the room,
//! mute the source. So once a chain that ran a hook under the lock is over,
//! the pass reads the room again (gap G-070); with no such hook, the room
//! is as the gate read it, the lock held since. A room that no longer
//! accepts events refuses the event, as step 6 would have, with nothing
//! stored. Otherwise the event takes the room's next index, which its hooks
//! saw provisionally, and its source is checked against the bindings as the
//! hooks left them (RFC §7.5 rule 2).

use super::super::cascade::entry_result;
use super::super::commit::{self, Committing, Write};
use super::super::delivery::Placement;
use super::super::edits::Rewrite;
use super::super::greeting;
use super::super::queues::Lineage;
use super::super::stamp;
use super::{CommitPass, Observed, PassOrigin, PassResult, RowHooks, State, Verdict};
use crate::model::{
    ChannelBinding, ChannelId, EventStatus, EventType, RoomContext, RoomEvent, Visibility,
};
use crate::ops::protocol::{
    AnswerOf, DiscussionRequest, HoldOutcome, HoldRequest, Outcome, StoreRequest,
};
use crate::ops::rooting::{Rooted, Rooting};
use crate::ops::{Abort, Cx};
use crate::rules::authors;
use crate::rules::discussion;
use crate::rules::edits::EditRefusal;
use crate::rules::hook_chain::{ChainDecision, ChainVerdict};
use crate::rules::hook_registry::HookTrigger;
use crate::rules::permissions::{self, DeliveryPlan, WriteRefusal};

use super::super::chain::HookRun;

/// An event the pass decided to deliver, before its author is recorded.
#[derive(Debug)]
pub(super) struct Unrecorded {
    event: RoomEvent,
    plan: DeliveryPlan,
    context: Box<RoomContext>,
    written: Option<Rewrite>,
}

impl CommitPass {
    /// Step 9: the chain the off-lock check left goes on with the hooks
    /// that need the lock, its outcome applied first (RFC §9.5.1); with no
    /// check, the whole chain runs here.
    pub(super) fn start_hooks(&mut self, cx: &mut Cx<'_>, context: Box<RoomContext>) -> State {
        if let RowHooks::Decided(verdict) =
            std::mem::replace(&mut self.row_hooks, RowHooks::Ordinary)
        {
            return self.apply(cx, *verdict, context, true);
        }
        self.run_hooks(cx, context)
    }

    pub(super) fn run_hooks(&mut self, cx: &mut Cx<'_>, context: Box<RoomContext>) -> State {
        if self.greeting {
            // No hook sees a greeting: it is committed by a path of its own
            // (RFC §7.5 rule 2).
            let event = self.event.clone();
            return self.decide(cx, event, context);
        }
        let run = match self.checked.take() {
            Some(chain) => HookRun::new(cx.config.hooks.locked_chain(&self.event), *chain),
            None => HookRun::of(
                cx.config
                    .hooks
                    .chain(HookTrigger::BeforeBroadcast, &self.event),
                &self.event,
            ),
        };
        self.next_hook(cx, Box::new(run), context)
    }

    /// Runs the next hook of the chain or concludes it
    /// (RFC §10.1 step 9).
    fn next_hook(
        &mut self,
        cx: &mut Cx<'_>,
        mut run: Box<HookRun>,
        context: Box<RoomContext>,
    ) -> State {
        let locked = self.held_room();
        if let Some(effect) = run.ask_next(cx, &self.event, &context, self.bound, locked) {
            if matches!(self.row_hooks, RowHooks::BeforeLock) {
                cx.io.lend_to_row_hook(effect);
            }
            if self.in_lane_round {
                cx.io.in_lane_round(effect);
            }
            return State::RunningHook {
                effect,
                run,
                context,
            };
        }
        let asked = run.asked();
        self.conclude_chain(cx, run.into_chain().finish(), context, asked)
    }

    pub(super) fn on_hook(
        &mut self,
        cx: &mut Cx<'_>,
        mut run: Box<HookRun>,
        context: Box<RoomContext>,
        outcome: Outcome,
    ) -> State {
        run.apply(cx, outcome, &context.bindings);
        self.next_hook(cx, run, context)
    }

    /// The chain is over: its side effects are kept, the hooks registered
    /// ASYNC on the trigger will observe the event it allowed, as the SYNC
    /// hooks left it, once the pass is over (RFC §9.2, §9.3), and the room is read again before its
    /// decision applies when a hook ran under the lock, `asked` (gap G-070);
    /// `context`, the room the hooks were handed, is as the gate read it
    /// otherwise.
    fn conclude_chain(
        &mut self,
        cx: &mut Cx<'_>,
        verdict: ChainVerdict<RoomEvent>,
        context: Box<RoomContext>,
        asked: bool,
    ) -> State {
        super::super::report::hook_incidents(cx, &self.event, &verdict.incidents);
        self.injected_events.extend(verdict.injected_events);
        self.tasks.extend(verdict.tasks);
        self.observations.extend(verdict.observations);
        let payload = stamp::keep_identity(&self.event, verdict.payload, &context.bindings);
        let blocked = match verdict.decision {
            ChainDecision::Blocked { by, reason } => Some((by, reason)),
            ChainDecision::Allowed => None,
        };
        if blocked.is_none() {
            self.observed = Some(Box::new(Observed::new(cx, &payload, &context)));
        }
        let unchanged = (!asked).then_some(context);
        let verdict = Verdict { payload, blocked };
        if matches!(self.row_hooks, RowHooks::BeforeLock) {
            self.row_hooks = RowHooks::Decided(Box::new(verdict));
            return self.lock(cx);
        }
        match unchanged {
            Some(context) => self.apply(cx, verdict, context, false),
            None => State::Rereading {
                effect: self.load_context(cx),
                verdict: Box::new(verdict),
            },
        }
    }

    /// The room read again, as the hooks left it.
    pub(super) fn on_reread(
        &mut self,
        cx: &mut Cx<'_>,
        verdict: Verdict,
        outcome: Outcome,
    ) -> State {
        match outcome.into_context() {
            Ok(Some(context)) => self.apply(cx, verdict, context, true),
            Ok(None) => self.on_missing_room(cx),
            Err(error) => self.release(cx, Err(Abort::Store(error))),
        }
    }

    /// The target of an edit or a delete read again, as the hooks left it:
    /// step 8a checks it once more, so a change committed ahead of this one
    /// (a delete of the target, nested in a hook) is never undone by it
    /// (RFC §10.1 step 8a, gap G-070).
    pub(super) fn on_target_reread(
        &mut self,
        cx: &mut Cx<'_>,
        payload: RoomEvent,
        context: Box<RoomContext>,
        outcome: Outcome,
    ) -> State {
        let target = match outcome.into_event() {
            Ok(target) => target.map(|target| *target),
            Err(error) => return self.release(cx, Err(Abort::Store(error))),
        };
        let checked =
            super::super::edits::check(&self.event, &self.origin, target, &context.participants);
        match checked {
            Ok(accepted) => {
                self.accepted = Some(accepted);
                self.decide(cx, payload, context)
            }
            Err(refusal) => self.refuse_edit(cx, refusal),
        }
    }

    /// The hooks' decision on the room as they left it, `reread` when the
    /// pass read it again: its status refuses the event when it no longer
    /// accepts any; otherwise a thread parent a hook set is rooted first
    /// (RFC §10.1 step 9), then the verdict applies.
    fn apply(
        &mut self,
        cx: &mut Cx<'_>,
        verdict: Verdict,
        context: Box<RoomContext>,
        reread: bool,
    ) -> State {
        let status = context.room.status;
        if !status.accepts_events() {
            super::super::report::room_refused(cx, &self.event, &self.origin, status);
            return self.release(
                cx,
                Ok(PassResult::Refused {
                    status: Some(status),
                }),
            );
        }
        let set_by_a_hook = verdict
            .payload
            .parent_event_id
            .clone()
            .filter(|parent| self.event.parent_event_id.as_ref() != Some(parent));
        let rooting = set_by_a_hook.and_then(|_| Rooting::of(&verdict.payload));
        match rooting {
            Some((rooting, request)) => State::RootingHookParent {
                effect: self.issue(cx, request),
                verdict: Box::new(verdict),
                context,
                reread,
                rooting: Box::new(rooting),
            },
            None => self.apply_verdict(cx, verdict, context, reread),
        }
    }

    /// A read of the rooting of the thread parent a hook set is answered:
    /// the next one goes out, or the event keeps its thread's root, or
    /// none, as at step 8 (RFC §10.1 step 9).
    pub(super) fn on_hook_parent(
        &mut self,
        cx: &mut Cx<'_>,
        mut verdict: Verdict,
        context: Box<RoomContext>,
        reread: bool,
        mut rooting: Box<Rooting>,
        outcome: Outcome,
    ) -> State {
        match rooting.on_read(outcome) {
            Ok(Rooted::Read(request)) => State::RootingHookParent {
                effect: self.issue(cx, *request),
                verdict: Box::new(verdict),
                context,
                reread,
                rooting,
            },
            Ok(Rooted::Parent(parent)) => {
                verdict.payload.parent_event_id = parent;
                self.apply_verdict(cx, verdict, context, reread)
            }
            Err(error) => self.release(cx, Err(Abort::Store(error))),
        }
    }

    /// The verdict on a room that accepts events: the event takes the
    /// room's next index and is committed, blocked or delivered (RFC §10.1
    /// steps 10 to 12). An accepted edit or delete reads its target again
    /// first when the room was read again.
    fn apply_verdict(
        &mut self,
        cx: &mut Cx<'_>,
        verdict: Verdict,
        context: Box<RoomContext>,
        reread: bool,
    ) -> State {
        self.event.index = context.room.event_count;
        let Verdict {
            mut payload,
            blocked,
        } = verdict;
        payload.index = self.event.index;
        let mut payload = self.within_its_scope(payload, &context);
        match blocked {
            Some((by, reason)) => {
                // A blocked record is stored as step 12 would have stored it
                // when its source is bound (gap G-036).
                payload.visibility = self.stored_visibility(&payload, &context);
                let blocked = commit::blocked(cx, payload, by, reason, &context);
                self.committing(cx, blocked)
            }
            None => match self.accepted.as_ref().filter(|_| reread) {
                Some(accepted) => {
                    let event_id = accepted.target_id().clone();
                    State::RereadingTarget {
                        effect: self.issue(cx, StoreRequest::GetEvent { event_id }),
                        payload: Box::new(payload),
                        context,
                    }
                }
                None => self.decide(cx, payload, context),
            },
        }
    }

    /// The source check, then the commit and its broadcast plan (RFC §10.1
    /// steps 11 and 12).
    fn decide(
        &mut self,
        cx: &mut Cx<'_>,
        mut event: RoomEvent,
        context: Box<RoomContext>,
    ) -> State {
        match self.plan(cx, &mut event, &context) {
            Ok(_) if queued_by_discussion(&event, &context) => {
                Self::queue_instruction(cx, event, context)
            }
            Ok(plan) => {
                let written = match self.accepted.take().map(|accepted| accepted.write(&event)) {
                    Some(None) => return self.refuse_edit(cx, EditRefusal::TargetNotFound),
                    Some(Some(written)) => Some(written),
                    None => None,
                };
                let unrecorded = Unrecorded {
                    event,
                    plan,
                    context,
                    written,
                };
                self.record_author(cx, unrecorded, None)
            }
            Err(refusal) => {
                let blocked_by = refusal.blocked_by().to_owned();
                event.visibility = self.stored_visibility(&event, &context);
                let blocked =
                    commit::blocked(cx, event, blocked_by.clone(), Some(blocked_by), &context);
                self.committing(cx, blocked)
            }
        }
    }

    /// Records the event's author, then commits it (RFC §10.1 step 12, gap
    /// G-089); a room that holds no register, and whose timeline its
    /// context's window does not hold whole, has its timeline read first,
    /// under the lock, to rebuild one.
    fn record_author(
        &mut self,
        cx: &mut Cx<'_>,
        unrecorded: Unrecorded,
        timeline: Option<&[RoomEvent]>,
    ) -> State {
        let Unrecorded {
            mut event,
            plan,
            context,
            written,
        } = unrecorded;
        if let Ok(register) = authors::with_author(&mut event, &context, timeline) {
            let policy_aware = !matches!(self.origin, PassOrigin::Injected { .. });
            let delivered =
                commit::delivered(cx, event, plan, context, written, register, policy_aware);
            return self.committing(cx, delivered);
        }
        // The room holds no register, and its window not its timeline whole.
        let room_id = event.room_id.clone();
        let request = StoreRequest::ListEvents {
            room_id: room_id.clone(),
        };
        State::ReadingTimeline {
            effect: cx.io.issue_locked(request, room_id),
            pending: Box::new(Unrecorded {
                event,
                plan,
                context,
                written,
            }),
        }
    }

    /// The room's timeline is read: the author is recorded with the register
    /// it rebuilds.
    pub(super) fn on_timeline(
        &mut self,
        cx: &mut Cx<'_>,
        unrecorded: Unrecorded,
        outcome: Outcome,
    ) -> State {
        match outcome.into_events() {
            Ok(timeline) => self.record_author(cx, unrecorded, Some(&timeline)),
            Err(error) => self.release(cx, Err(Abort::Store(error))),
        }
    }

    /// `event`, a response as its hooks left it, back within where the
    /// answers of the message its cascade derives from may go (RFC §5.12,
    /// gap G-073): a hook may change its visibility as on any event, never
    /// past that scope. Any other pass's event is left as it is.
    fn within_its_scope(&self, event: RoomEvent, context: &RoomContext) -> RoomEvent {
        match &self.origin {
            PassOrigin::Response { answers_within } => {
                stamp::answer_within(event, answers_within.as_ref(), &context.bindings)
            }
            PassOrigin::Trigger | PassOrigin::Adopted(_) | PassOrigin::Injected { .. } => event,
        }
    }

    /// The visibility a record the pass stores blocked keeps: what step 12
    /// would have given it, its own intersected with its source binding's,
    /// when its source is bound; its own otherwise. An event a hook
    /// injected is no channel's: it keeps the targets the room binds, as
    /// its hooks narrowed them (gaps G-031, G-036).
    fn stored_visibility(&self, event: &RoomEvent, context: &RoomContext) -> Visibility {
        match &self.origin {
            PassOrigin::Injected { targets, .. } => {
                self.injected_visibility(event, targets.as_deref(), &context.bindings)
            }
            PassOrigin::Trigger | PassOrigin::Adopted(_) | PassOrigin::Response { .. } => {
                commit::stored_visibility(event, context)
            }
        }
    }

    /// The visibility of `event`, a hook's injected event for `targets`, as
    /// its hooks left it: within the targets the room bound when they were
    /// given it, and binds now (RFC §9.4, gap G-031).
    fn injected_visibility(
        &self,
        event: &RoomEvent,
        targets: Option<&[ChannelId]>,
        bindings: &[ChannelBinding],
    ) -> Visibility {
        permissions::injected_visibility(
            &event.visibility,
            &self.event.visibility,
            targets,
            bindings,
        )
    }

    /// Whom the event reaches, once its source may write; the event is
    /// committed with the visibility its source binding allows (RFC §7.5
    /// rules 2 and 4, gap G-009), within its target's for an edit or a
    /// delete (gap G-062).
    fn plan(
        &self,
        cx: &Cx<'_>,
        event: &mut RoomEvent,
        context: &RoomContext,
    ) -> Result<DeliveryPlan, WriteRefusal> {
        if self.greeting {
            return Ok(greeting::plan(cx, event, context));
        }
        let bindings = &context.bindings;
        // An injected event is the hook's, not a channel's: it takes no source
        // check and reaches the transport targets its visibility admits only
        // (gaps G-021, G-031).
        if let PassOrigin::Injected { targets, .. } = &self.origin {
            event.visibility = self.injected_visibility(event, targets.as_deref(), bindings);
            if let Some(accepted) = &self.accepted {
                accepted.narrow(event, bindings);
            }
            return Ok(permissions::plan_targets(
                event,
                targets.as_deref(),
                bindings,
            ));
        }
        let source = context
            .get_binding(&event.source.channel_id)
            .ok_or(WriteRefusal::Unbound)?;
        if let Some(refusal) = permissions::write_refusal(source) {
            return Err(refusal);
        }
        event.visibility = permissions::committed_visibility(event, source, bindings);
        if let Some(accepted) = &self.accepted {
            accepted.narrow(event, bindings);
        }
        Ok(permissions::plan_in_room(
            event,
            context,
            cx.config.max_chain_depth,
        ))
    }

    /// Waits for the commit to be durable, the trigger's marked as the one
    /// that decides the call (`Effect::decides`); an instruction, which
    /// writes nothing, goes on at once (RFC §10.1.1 rule 5), and so does an
    /// event the kit's persistence policy keeps out, once what it changes is
    /// written (RFC §14.3).
    fn committing(&mut self, cx: &mut Cx<'_>, committing: Committing) -> State {
        let effect = match committing.write {
            None => return self.place(cx, committing.result),
            Some(Write::Unstored(effect)) => {
                return State::WritingUnstored {
                    effect,
                    result: committing.result,
                };
            }
            Some(Write::Commit(effect)) => effect,
        };
        if self.origin == PassOrigin::Trigger {
            cx.io.decides(effect, entry_result(&committing.result));
        }
        // A response delivered is one of the `response_events` of the call
        // whose cascade it belongs to, the call's own or an adopted entry's
        // (`Effect::answers`).
        if matches!(self.origin, PassOrigin::Response { .. })
            && matches!(committing.result, PassResult::Delivered { .. })
        {
            let of = match self.lineage {
                Lineage::Call => AnswerOf::Call,
                Lineage::Entry(entry) => AnswerOf::Entry(entry),
            };
            cx.io.answers(effect, of);
        }
        State::Committing {
            effect,
            result: committing.result,
        }
    }

    pub(super) fn on_committed(
        &mut self,
        cx: &mut Cx<'_>,
        mut result: PassResult,
        outcome: Outcome,
    ) -> State {
        match outcome.into_committed() {
            Ok(stored) => {
                result.adopt(*stored);
                self.place(cx, result)
            }
            Err(error) => self.release(cx, Err(Abort::Store(error))),
        }
    }

    /// What an event the kit's persistence policy keeps out changes is
    /// written: the event takes its place, as a committed one does.
    pub(super) fn on_unstored_written(
        &mut self,
        cx: &mut Cx<'_>,
        result: PassResult,
        outcome: Outcome,
    ) -> State {
        match outcome.into_written() {
            Ok(()) => self.place(cx, result),
            Err(error) => self.release(cx, Err(Abort::Store(error))),
        }
    }

    /// An event delivered, committed or, for an instruction, decided, takes
    /// its place in the room's delivery lane before the lock is released
    /// (RFC §10.1 step 12), with no deadline: it is the room's already. A
    /// record stored blocked has no delivery set, and no place: its hooks'
    /// side effects are written instead, before the lock is released (RFC
    /// §10.1 steps 10 and 11).
    fn place(&mut self, cx: &mut Cx<'_>, result: PassResult) -> State {
        let result = if self.greeting {
            greeting::stored_when_unbound(result)
        } else {
            result
        };
        if matches!(result, PassResult::Blocked { .. }) {
            return self.store_hook_effects(cx, result);
        }
        let PassResult::Delivered { event, .. } = &result else {
            return self.release(cx, Ok(result));
        };
        let room_id = event.room_id.clone();
        let request = HoldRequest::EnterLane {
            room_id: room_id.clone(),
            event_id: event.id.clone(),
        };
        State::Placing {
            effect: cx.io.issue_locked(request, room_id),
            result,
        }
    }

    /// The event's place is taken. A failure answered for it is one the
    /// driver met once the place was taken, reading the anchor of a set
    /// with no index (RFC §13.5): the set keeps its place, and the failure
    /// goes on the result, the event decided (RFC §10.1.1 rule 5).
    pub(super) fn on_placed(
        &mut self,
        cx: &mut Cx<'_>,
        result: PassResult,
        outcome: Outcome,
    ) -> State {
        if outcome == Outcome::Hold(HoldOutcome::LaneClosed) {
            self.placement = Placement::Closed;
            return self.tell_discussion(cx, result);
        }
        self.placement = Placement::Taken;
        self.place_error = outcome.into_entered().err();
        self.tell_discussion(cx, result)
    }

    /// A message delivered, once its place is taken: the discussion holding
    /// the room queues whom it asks for, still under the lock (RFC §19.7.5
    /// rule 8).
    fn tell_discussion(&mut self, cx: &mut Cx<'_>, result: PassResult) -> State {
        let PassResult::Delivered {
            event,
            plan,
            context,
            ..
        } = &result
        else {
            return self.release(cx, Ok(result));
        };
        if event.r#type != EventType::Message || !discussion::holds(&context.room.metadata) {
            return self.release(cx, Ok(result));
        }
        let room_id = event.room_id.clone();
        let request = DiscussionRequest::Committed {
            room_id: room_id.clone(),
            event: event.clone(),
            reach: permissions::reach(plan),
            context: context.clone(),
        };
        State::TellingDiscussion {
            effect: cx.io.issue_locked(request, room_id),
            result,
        }
    }

    /// An instruction to agents of the discussion holding the room: it gives
    /// each its turn, and the instruction has no delivery set (rule 7).
    fn queue_instruction(
        cx: &mut Cx<'_>,
        mut event: RoomEvent,
        context: Box<RoomContext>,
    ) -> State {
        event.status = EventStatus::Delivered;
        let room_id = event.room_id.clone();
        let request = DiscussionRequest::Instruction {
            room_id: room_id.clone(),
            event: Box::new(event.clone()),
        };
        State::TellingDiscussion {
            effect: cx.io.issue_locked(request, room_id),
            result: PassResult::Stored {
                event: Box::new(event),
                context,
            },
        }
    }

    /// The discussion has been told. A failure of its own on a committed
    /// event is logged, and never leaves it undelivered; an instruction it
    /// did not take is lost, which its caller is told (RFC §19.7.5). An
    /// instruction it took, with no delivery set, has its hooks' side
    /// effects written before the lock is released (RFC §10.1.1 rule 4).
    pub(super) fn on_told(
        &mut self,
        cx: &mut Cx<'_>,
        result: PassResult,
        outcome: Outcome,
    ) -> State {
        if let Outcome::Failed(error) = outcome {
            if matches!(result, PassResult::Stored { .. }) {
                return self.release(cx, Err(Abort::Store(error)));
            }
            tracing::warn!(
                target: "roomkit::core::inbound",
                room_id = %self.event.room_id,
                event_id = %self.event.id,
                error_type = %error.error_type,
                message = %error.message,
                "the room's discussion did not read the event"
            );
        }
        if matches!(result, PassResult::Stored { .. }) {
            return self.store_hook_effects(cx, result);
        }
        self.release(cx, Ok(result))
    }
}

/// Whether `event` is an instruction the discussion holding the room takes,
/// addressed to one of its agents, rather than its delivery set (rule 7).
fn queued_by_discussion(event: &RoomEvent, context: &RoomContext) -> bool {
    event.r#type == EventType::Instruction
        && event
            .addressed_to
            .as_deref()
            .is_some_and(|to| discussion::addresses_an_agent(&context.room.metadata, to))
}
