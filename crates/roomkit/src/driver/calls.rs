//! The calls the driver runs as tasks, one handler per family of request:
//! the store's, a channel's, hooks' and the router's, each within its
//! execution context; and the notices it performs without answering.

mod detached;

use std::convert::Infallible;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use roomkit_core::model::hook::AllowOptions;
use roomkit_core::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, DeliveryError, ErrorRecord, EventId,
    EventUpdates, HookResult, IdentificationStatus, IdentityResult, InboundMessage, Metadata,
    ModelError, Observation, Room, RoomContext, RoomEvent, RoomId, RoomUpdates, Task, Timestamp,
};
use roomkit_core::ops::{
    AfterDelivery, CHANNEL_NOT_REGISTERED, ChannelOutcome, ChannelRequest, DiscussionOutcome,
    DiscussionRequest, EffectId, FrameworkEvent as CoreEvent, HookAnswer, HookRequest,
    IdentityAnswer, IdentityRequest, KIT_CLOSED, NextTurn, Notice, Outcome, Raised, RecentEvents,
    StoreOutcome, StoreRequest, Unpersisted,
};
use roomkit_core::rules::hook_chain::HookOutcome;
use roomkit_core::rules::hook_registry::{HookExecution, HookId, HookTrigger};
use roomkit_core::rules::routing::RouteQuery;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::channel::{ChannelError, DynChannel};
use crate::classed::ClassedError;
use crate::context::{ExecutionContext, HookBody, RunShared};
use crate::error::RoomKitError;
use crate::events::Handled;
use crate::hooks;
use crate::kit::{
    Inner, RoomKit, end_identity_span, named_correspondent, run_identity_hooks,
    verification_inbound as verification,
};
use crate::room_turns::{self, Queued, Started};
use crate::router;
use crate::sends::CIRCUIT_OPEN;
use crate::store::{
    CommitEventOptions, ConversationStore, DeleteEventOptions, GetConversationOptions,
    PatchRoomMetadataOptions, ResolveIdentityOptions, StoreError, written,
};
use crate::stream::{self, KeptStream, Stops};
use crate::tasks::{Kind, Marks, TaskCut};
use crate::telemetry::{SpanKind, end_hook_span, end_observer_span};
use crate::turn::TurnKit;
use crate::turn_runners::{Answering, FirstPass, Next, Passes, Taken, TurnRunner};
use crate::turns::{self, Answer};
use crate::unwind::{self, unwinding};

/// The key of a room's private state holding its register of authors (RFC
/// §10.1 step 12, §14.1), Python's `AUTHOR_REGISTER`.
const AUTHOR_REGISTER: &str = "author_register";

/// Carries out a request on the store (RFC §14), through Python's store
/// calls.
#[expect(
    clippy::too_many_lines,
    reason = "a dispatch: one arm per store request, each a call of the store"
)]
pub(super) async fn store<S: ConversationStore>(store: &S, request: StoreRequest) -> Outcome {
    let answer = match request {
        StoreRequest::LoadContext {
            room_id,
            recent_events,
        } => {
            return match load_context(store, &room_id, recent_events).await {
                Ok(Some(context)) => StoreOutcome::Context(Box::new(context)).into(),
                Ok(None) => StoreOutcome::RoomNotFound.into(),
                Err(error) => Outcome::Failed(error.to_record()),
            };
        }
        StoreRequest::GetEventByIdempotencyKey {
            room_id,
            channel_id,
            key,
        } => key_held(store, &room_id, &key, channel_id.as_ref()).await,
        StoreRequest::GetEvent { event_id } => store
            .get_event(&event_id)
            .await
            .map(|event| StoreOutcome::Event(event.map(Box::new))),
        StoreRequest::ListEvents { room_id } => crate::store::whole_timeline(store, &room_id)
            .await
            .map(StoreOutcome::Events),
        StoreRequest::ListEventsPage {
            room_id,
            channel_id,
            offset,
            limit,
        } => store
            .list_events(&room_id, router::received_page(&channel_id, offset, limit))
            .await
            .map(StoreOutcome::Events),
        StoreRequest::RecordDeliveryResults {
            room_id,
            event_id,
            results,
        } => store
            .record_delivery_results(&room_id, &event_id, results)
            .await
            .map(|()| StoreOutcome::Stored),
        StoreRequest::Commit {
            event,
            target,
            activity,
            author_register,
        } => commit(
            store,
            *event,
            target.map(|target| *target),
            activity,
            author_register,
        )
        .await
        .map(|stored| StoreOutcome::Committed(Box::new(stored))),
        StoreRequest::UpdateEvent { event_id, updates } => update_event(store, &event_id, updates)
            .await
            .map(|()| StoreOutcome::Stored),
        StoreRequest::WriteUnstored {
            room_id,
            target,
            author_register,
        } => write_unstored(
            store,
            &room_id,
            target.map(|target| *target),
            author_register,
        )
        .await
        .map(|()| StoreOutcome::Stored),
        StoreRequest::DeleteEvent {
            room_id,
            event_id,
            cascade_replies,
        } => store
            .delete_event(&room_id, &event_id, DeleteEventOptions { cascade_replies })
            .await
            .map(StoreOutcome::Deleted),
        StoreRequest::PersistSideEffects {
            tasks,
            observations,
            ..
        } => Ok(StoreOutcome::Persisted(
            persist_side_effects(store, tasks, observations).await,
        )),
        // A room the pipeline creates for its router's id is refused one
        // holding a NUL character, as `create_room` refuses it (RFC §13.5).
        StoreRequest::CreateRoom { room } if room.id.as_str().contains('\0') => Err(
            StoreError::Value("A room id holds no NUL character".to_owned()),
        ),
        StoreRequest::CreateRoom { room } => {
            store.create_room(room).await.map(|_| StoreOutcome::Stored)
        }
        StoreRequest::UpdateRoom { room_id, updates } => update_room(store, &room_id, updates)
            .await
            .map(|()| StoreOutcome::Stored),
        StoreRequest::UpdateRoomIf {
            room,
            status,
            paused_at,
            last_activity_at,
        } => store
            .update_room_if(*room, status, paused_at, last_activity_at)
            .await
            .map(|room| StoreOutcome::RoomUpdated(room.map(Box::new))),
        StoreRequest::StoreBinding { binding } => store_binding(store, binding)
            .await
            .map(|()| StoreOutcome::Stored),
        StoreRequest::DeleteBinding {
            room_id,
            channel_id,
        } => store
            .remove_binding(&room_id, &channel_id)
            .await
            .map(|_| StoreOutcome::Stored),
        StoreRequest::ResolveIdentity {
            channel_type,
            address,
            organization_id,
        } => store
            .resolve_identity(
                &channel_type,
                &address,
                ResolveIdentityOptions { organization_id },
            )
            .await
            .map(StoreOutcome::Resolved),
        StoreRequest::AddParticipant { participant } => store
            .add_participant(*participant)
            .await
            .map(|_| StoreOutcome::Stored),
        StoreRequest::UpdateParticipant { participant } => store
            .update_participant(*participant)
            .await
            .map(|_| StoreOutcome::Stored),
    };
    answer.map_or_else(|error| Outcome::Failed(error.to_record()), Outcome::from)
}

/// Carries out identity resolution's request (RFC §10.1 step 5, §11): the
/// kit's resolver asked within its timeout, or its identity hooks run.
/// `deferred` is the call's `defer_delivery`: a code reply's attempt then
/// goes on apart from it (RFC §11.7.4).
pub(super) async fn identity<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    request: IdentityRequest,
    deferred: bool,
) -> Outcome {
    match request {
        IdentityRequest::Resolve {
            message,
            context,
            timeout,
        } => resolve_sender(inner, &message, &context, timeout).await,
        IdentityRequest::RunHooks {
            trigger,
            event,
            context,
            result,
        } => {
            let answer = run_identity_hooks(inner, trigger, &event, &context, &result).await;
            IdentityAnswer::Hooked(answer.map(Box::new)).into()
        }
        IdentityRequest::Verification {
            identity_id,
            organization_id,
        } => verification::read(inner, &identity_id, organization_id).await,
        IdentityRequest::TryCode {
            request_id,
            room_id,
            code,
        } => verification::try_code(inner, &request_id, &room_id, &code, deferred).await,
    }
}

/// Asks the kit's resolver who sent `message` (RFC §11.1), within
/// `timeout`: past it, the answer is `TimedOut` (RFC §11.5); what the
/// resolver raised, or a panic in it, fails the message.
async fn resolve_sender<S>(
    inner: &Inner<S>,
    message: &InboundMessage,
    context: &RoomContext,
    timeout: Duration,
) -> Outcome {
    let Some(resolver) = inner.identity_resolver.clone() else {
        // The core asks only a kit with a resolver.
        let unknown = IdentityResult::new(IdentificationStatus::Unknown);
        return IdentityAnswer::Resolved(Box::new(unknown)).into();
    };
    let span = inner.identity_span(&context.room.id, &message.channel_id);
    let answered = unwinding(resolver.resolve(message, context));
    match tokio::time::timeout(timeout, answered).await {
        Err(_) => {
            span.fail("timeout", Metadata::new());
            IdentityAnswer::TimedOut.into()
        }
        Ok(Ok(Ok(result))) => {
            end_identity_span(span, &result);
            IdentityAnswer::Resolved(Box::new(result)).into()
        }
        Ok(Ok(Err(error))) => {
            span.fail_error(IDENTITY_ERROR, error.to_string(), Metadata::new());
            Outcome::Failed(crate::raised::record(&*error, IDENTITY_ERROR))
        }
        Ok(Err(panic)) => {
            let message = unwind::message(&*panic);
            span.fail_error(IDENTITY_ERROR, message.clone(), Metadata::new());
            Outcome::Failed(ErrorRecord::new(IDENTITY_ERROR, message))
        }
    }
}

/// The class name a resolver's failure carries, as a router's carries
/// `RouterError`: a boxed Rust error has none of its own.
const IDENTITY_ERROR: &str = "IdentityError";

/// Carries out `request` on the store, a context read followed by the
/// discussion its room stores (RFC §19.7.5 rule 16): Python's
/// `_build_context`, which follows it for every context the kit builds. A
/// room this process holds a discussion of once read goes to `held`: the
/// run's operation takes the room's hooks it lacks before the context, one
/// a run of this process joined meanwhile included (RMK-1476).
pub(super) async fn store_followed<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    request: StoreRequest,
    held: &std::sync::Mutex<Vec<RoomId>>,
) -> Outcome {
    let outcome = store(&*inner.store, request).await;
    if let Outcome::Store(StoreOutcome::Context(context)) = &outcome {
        let kit = RoomKit {
            inner: Arc::clone(inner),
        };
        // The room's hooks of an earlier room of its id, created again in
        // another process, are forgotten (RFC §9.1, §17.2).
        kit.settle_room(&context.room);
        follow_discussion(inner, &context.room);
        if inner.discussions.get(&context.room.id).is_some() {
            held.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(context.room.id.clone());
        }
    }
    outcome
}

/// Joins, follows or leaves the discussion `room` stores (rule 16).
pub(crate) fn follow_discussion<S: ConversationStore>(inner: &Arc<Inner<S>>, room: &Room) {
    let kit = RoomKit {
        inner: Arc::clone(inner),
    };
    kit.follow_discussion(room);
}

/// The room's context (RFC §10.1 step 3), as the Python implementation's
/// kit builds it: the room, its bindings and participants, its latest
/// messages, as many as `recent_events` settles for its bindings, a blocked
/// one included (`get_conversation`),
/// and its register of authors, its private state (gap G-089); `None` for
/// a room the store lacks.
pub(crate) fn load_context<'a, S: ConversationStore>(
    store: &'a S,
    room_id: &'a RoomId,
    recent_events: RecentEvents,
) -> impl Future<Output = Result<Option<RoomContext>, StoreError>> + Send + 'a {
    load_context_carrying(store, room_id, recent_events, None)
}

/// Refresh the room and members, reusing the history of the same snapshot when
/// it covers the current window (RFC §10.1).
pub(crate) fn load_context_carrying<'a, S: ConversationStore>(
    store: &'a S,
    room_id: &'a RoomId,
    recent_events: RecentEvents,
    carrying: Option<&'a RoomContext>,
) -> impl Future<Output = Result<Option<RoomContext>, StoreError>> + Send + 'a {
    load_context_with_window(
        store,
        room_id,
        move |bindings| recent_events.limit(bindings),
        carrying,
    )
}

/// Group the context reads for an explicit or binding-dependent history window.
pub(crate) fn load_context_with_window<'a, S: ConversationStore>(
    store: &'a S,
    room_id: &'a RoomId,
    history_limit: impl Fn(&[ChannelBinding]) -> usize + Send + 'a,
    carrying: Option<&'a RoomContext>,
) -> impl Future<Output = Result<Option<RoomContext>, StoreError>> + Send + 'a {
    let reads: crate::channel::BoxFuture<'a, Result<Option<RoomContext>, StoreError>> =
        Box::pin(read_context(store, room_id, history_limit, carrying));
    store.connection(reads)
}

/// The sequential reads only: hooks, delivery and writes do not retain the
/// connection used to construct their context.
async fn read_context<S: ConversationStore>(
    store: &S,
    room_id: &RoomId,
    history_limit: impl Fn(&[ChannelBinding]) -> usize,
    carrying: Option<&RoomContext>,
) -> Result<Option<RoomContext>, StoreError> {
    let (room, bindings, participants) = store.load_room_context(room_id).await?;
    let Some(room) = room else {
        return Ok(None);
    };
    // Nothing bound reads history and no hook is registered: no read.
    let limit = history_limit(&bindings);
    let (recent_events, history_start_index) = if limit == 0 {
        (Vec::new(), None)
    } else if let Some(carried) = carrying.filter(|ctx| {
        ctx.room.id == room.id
            && ctx.room.created_at == room.created_at
            && ctx.room.organization_id == room.organization_id
            && ctx.room.event_count == room.event_count
            && limit <= history_limit(&ctx.bindings)
    }) {
        crate::history::window::bounded_from(
            carried.recent_events.clone(),
            limit,
            carried.history_start_index,
        )
    } else {
        let options = GetConversationOptions {
            limit: u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1),
            after_index: None,
        };
        crate::history::window::bounded(store.get_conversation(room_id, options).await?, limit)
    };
    let author_register = store.get_private_state(room_id, AUTHOR_REGISTER).await?;
    Ok(Some(RoomContext {
        room,
        bindings,
        participants,
        recent_events,
        author_register,
        history_start_index,
    }))
}

/// What the room holds under `key`, from `channel_id` when it names one, as
/// Python's pipeline reads it (RFC §13.4): `check_idempotency`, then the
/// event the key committed; a key held whose event the store cannot read
/// back is answered `KeySeen`, which the pipeline reads as a blocked
/// duplicate, never processed again.
async fn key_held<S: ConversationStore>(
    store: &S,
    room_id: &RoomId,
    key: &str,
    channel_id: Option<&ChannelId>,
) -> Result<StoreOutcome, StoreError> {
    if !store.check_idempotency(room_id, key, channel_id).await? {
        return Ok(StoreOutcome::Idempotent(None));
    }
    let event = store
        .get_event_by_idempotency_key(room_id, key, channel_id)
        .await?;
    Ok(event.map_or(StoreOutcome::KeySeen, |event| {
        StoreOutcome::Idempotent(Some(Box::new(event)))
    }))
}

/// Writes what an event the kit's persistence policy keeps out changes
/// (RFC §14.3), as the Python implementation writes it: the target of an
/// edit or a delete alone (`write_change_target`), then the room's register
/// of authors the event's record extended.
async fn write_unstored<S: ConversationStore>(
    store: &S,
    room_id: &RoomId,
    target: Option<RoomEvent>,
    author_register: Option<Metadata>,
) -> Result<(), StoreError> {
    if let Some(target) = target {
        store.write_change_target(room_id, target).await?;
    }
    if let Some(register) = author_register {
        store
            .set_private_state(room_id, AUTHOR_REGISTER, Some(register))
            .await?;
    }
    Ok(())
}

/// Commits `event` (RFC §10.1 step 12): the room's register of authors its
/// record changed written first, as the Python implementation writes it,
/// then the commit, the room's activity at `activity` when it is one.
async fn commit<S: ConversationStore>(
    store: &S,
    event: RoomEvent,
    target: Option<RoomEvent>,
    activity: Option<Timestamp>,
    author_register: Option<Metadata>,
) -> Result<RoomEvent, StoreError> {
    let room_id = event.room_id.clone();
    if let Some(register) = author_register {
        store
            .set_private_state(&room_id, AUTHOR_REGISTER, Some(register))
            .await?;
    }
    let options = CommitEventOptions {
        target,
        activity: activity.is_some(),
    };
    let committed = store.commit_event(&room_id, event, options);
    match activity {
        Some(at) => written::at(at, committed).await,
        None => committed.await,
    }
}

/// Writes `updates` on the room (RFC §14.1): its private state through
/// `set_private_state`; a write of its metadata alone through
/// `patch_room_metadata`, the partial write a commit cannot lose, as the
/// Python implementation writes step 15's; any other through a fresh read
/// and `update_room`, which its caller runs under the room's lock.
async fn update_room<S: ConversationStore>(
    store: &S,
    room_id: &RoomId,
    mut updates: RoomUpdates,
) -> Result<(), StoreError> {
    for (key, value) in mem::take(&mut updates.private_state) {
        store.set_private_state(room_id, &key, value).await?;
    }
    if updates.is_empty() {
        return Ok(());
    }
    let missing = || StoreError::RoomNotFound(room_id.clone());
    let lifecycle = updates.status.is_some()
        || updates.closed_at.is_some()
        || updates.paused_at.is_some()
        || updates.last_activity_at.is_some()
        || updates.inactive_after_seconds.is_some()
        || updates.closed_after_seconds.is_some()
        || updates.agent_response_policy.is_some();
    if !lifecycle {
        let options = PatchRoomMetadataOptions {
            unset: mem::take(&mut updates.removed_metadata),
        };
        let patch = store.patch_room_metadata(room_id, mem::take(&mut updates.metadata), options);
        let patched = match updates.updated_at {
            Some(at) => written::at(at, patch).await?,
            None => patch.await?,
        };
        return patched.map(drop).ok_or_else(missing);
    }
    let mut room = store.get_room(room_id).await?.ok_or_else(missing)?;
    updates.apply(&mut room);
    store.update_room(room).await?;
    Ok(())
}

/// Stores `binding` (RFC §14.1): `add_binding` for a channel the room does
/// not bind yet, `update_binding` for one it binds, as the Python
/// implementation's kit calls them.
async fn store_binding<S: ConversationStore>(
    store: &S,
    binding: ChannelBinding,
) -> Result<(), StoreError> {
    let bound = store
        .get_binding(&binding.room_id, &binding.channel_id)
        .await?;
    match bound {
        Some(_) => store.update_binding(binding).await?,
        None => store.add_binding(binding).await?,
    };
    Ok(())
}

/// Writes `updates` on the stored event `event_id` (RFC §14.1): a read,
/// then `update_event` of the event whole, its delivery results kept by
/// the store (RFC §14.3).
async fn update_event<S: ConversationStore>(
    store: &S,
    event_id: &EventId,
    updates: EventUpdates,
) -> Result<(), StoreError> {
    let mut event = store
        .get_event(event_id)
        .await?
        .ok_or_else(|| StoreError::EventNotFound(event_id.clone()))?;
    updates.apply(&mut event);
    store.update_event(event).await?;
    Ok(())
}

/// Writes each of `tasks` then each of `observations`, one the store fails
/// or panics on leaving the others to write, as Python's
/// `_persist_side_effects` does (RFC §10.1 step 15): those not written,
/// each with its error.
async fn persist_side_effects<S: ConversationStore>(
    store: &S,
    tasks: Vec<Task>,
    observations: Vec<Observation>,
) -> Vec<Unpersisted> {
    let mut unpersisted = Vec::new();
    for task in tasks {
        let task_id = task.id.clone();
        if let Some(error) = failure_of(store.add_task(task)).await {
            unpersisted.push(Unpersisted::Task { task_id, error });
        }
    }
    for observation in observations {
        let observation_id = observation.id.clone();
        if let Some(error) = failure_of(store.add_observation(observation)).await {
            unpersisted.push(Unpersisted::Observation {
                observation_id,
                error,
            });
        }
    }
    unpersisted
}

/// How the store's `write` failed, or panicked, if it did.
async fn failure_of<T>(write: impl Future<Output = Result<T, StoreError>>) -> Option<ErrorRecord> {
    match unwinding(write).await {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => Some(error.to_record()),
        Err(_panic) => Some(panicked()),
    }
}

/// Calls a channel (RFC §6.1): a parse, a turn, a delivery or the read of
/// a turn's stream. A turn that answers with a stream leaves it with its run,
/// `shared`, by its effect, `effect`, until it is read. Work a close spared
/// calls no channel once the kit is sealed, its channels closed, the call
/// refused (RFC §12.10.4): a turn with its link's `backend_closed` (RFC
/// §10.6.8), any other call `kit_closed`, as a write is.
pub(super) async fn channel<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    request: ChannelRequest,
) -> Outcome {
    if inner.tasks.refuses(&Marks::current()) {
        return Outcome::Failed(refused_once_sealed(&request));
    }
    match request {
        ChannelRequest::StreamsIn {
            room_id,
            channel_ids,
        } => streams_in(inner, &room_id, channel_ids),
        ChannelRequest::RoomAttached { binding } => room_attached(inner, binding).await,
        ChannelRequest::RoomDetached { binding } => detached::tell(inner, binding).await,
        ChannelRequest::BindingUpdated { binding } => binding_updated(inner, &binding),
        ChannelRequest::NamedCorrespondent { binding } => named_binding(inner, binding),
        ChannelRequest::RoutedRecipient { binding } => routed_recipient(inner, &binding),
        ChannelRequest::HandleInbound {
            channel_id,
            message,
            context,
            id,
        } => {
            let Some(channel) = inner.channel(&channel_id) else {
                return unknown_channel(&channel_id);
            };
            let room_id = context.room.id.clone();
            match channel.handle_inbound(message, *context).await {
                Ok(mut event) => {
                    // The pipeline's own (RFC §8.1, §10.1 step 4): the id the
                    // core gives and the room. The instant is the parse's, as
                    // a channel may read it off its wire. The core refuses
                    // what its model refuses.
                    event.id = id;
                    event.room_id = room_id;
                    ChannelOutcome::Parsed(Box::new(event)).into()
                }
                Err(error) => Outcome::Failed(
                    crate::text_errors::text_record(&*error)
                        .unwrap_or_else(|| crate::raised::record(&*error, "ChannelError")),
                ),
            }
        }
        ChannelRequest::OnEvent {
            binding,
            event,
            context,
        } => on_event(inner, shared, effect, binding, event, *context).await,
        ChannelRequest::Deliver {
            binding,
            event,
            context,
        } => {
            let Some(channel) = inner.channel(&binding.channel_id) else {
                return unregistered_channel(&binding.channel_id);
            };
            // A breaker's transition is published without waiting for its
            // handlers, as Python schedules it: a slow one cannot stall the
            // send that tripped it.
            let emit = |notice| drop(inner.emit(notice));
            let sent = inner
                .sends
                .deliver(&*channel, binding, event, *context, emit);
            if let Ok(answered) = sent.await {
                return channel_output(answered);
            }
            let (code, message) = CIRCUIT_OPEN;
            Outcome::Failed(ErrorRecord::new(code, message))
        }
        ChannelRequest::ReadStream {
            turn,
            responder,
            answers,
            target,
            correlation_id,
            as_trace,
        } => {
            let read = stream::StreamRead {
                responder,
                answers: *answers,
                target,
                correlation_id,
                as_trace,
            };
            Box::pin(read_stream(inner, shared, (effect, turn), read)).await
        }
    }
}

async fn on_event<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    binding: ChannelBinding,
    event: RoomEvent,
    context: RoomContext,
) -> Outcome {
    let Some(channel) = inner.channel(&binding.channel_id) else {
        return unregistered_channel(&binding.channel_id);
    };
    if binding.category != ChannelCategory::Intelligence {
        return channel_output(channel.on_event(event, binding, context).await);
    }
    inner
        .greeting_gates
        .wait_on(&event.room_id, inner.sends.clock().as_ref())
        .await;
    let window = inner.config().recent_events_limit(&context.bindings);
    if let Some(runner) = inner
        .turn_runners
        .get(&context.room.id, &binding.channel_id)
    {
        let asked = (binding, event, context);
        return strategy_turn(inner, shared, effect, &*runner, asked, window).await;
    }
    if serializes(&*channel, &binding) {
        let asked = (&*channel, binding);
        return ask_in_line(inner, shared, effect, asked, event, context, window).await;
    }
    take_turn(
        inner,
        shared,
        effect,
        binding,
        event,
        (context, false),
        window,
    )
    .await
}

/// Reads the stream the turn of `turn` answered with, for the read
/// `effect`: a turn that waited its place starts now, and its stream holds it
/// until what it said is stored (RFC §6.4).
async fn read_stream<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    (effect, turn): (EffectId, EffectId),
    read: stream::StreamRead,
) -> Outcome {
    // The cut of the held task whose work the read runs within: the work
    // is not dropped while the read stores what its turn said.
    let task_cut = inner.tasks.task_cuts.of(&Marks::current());
    let _task_read = task_cut.as_ref().map(TaskCut::reading);
    let mut stops = Stops {
        delivery: shared.cancellation(effect),
        read: shared.stop_signal(effect),
        kit: inner.turns.cutting(),
        task: task_cut.as_ref().map(|cut| cut.signal()),
        read_turns: shared.read_turns(),
        entry_turns: shared.entry_read_turns(effect),
    };
    let kept = match shared.take_queued(turn) {
        Some(queued) => match queued.start(inner, &mut stops).await {
            Started::Turn(kept) => Some(kept),
            Started::Answered(outcome) => return outcome,
        },
        None => shared.take_stream(turn),
    };
    // The kit's close waits, within its grace, for the read of a turn it
    // cut to store what the turn said.
    let _reading = kept.as_ref().map(|_| inner.turns.reading());
    stream::read(inner, kept, stops, read).await
}

/// The turn of `binding`'s intelligence channel on `event`, for the call
/// `effect`: it runs through the turn backend (RFC §10.6), on the room's
/// conversation and its channel's tool rows (RFC §6.4).
async fn take_turn<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    binding: ChannelBinding,
    event: RoomEvent,
    (context, strategy_turn): (RoomContext, bool),
    window: usize,
) -> Outcome {
    let history = crate::history::for_turn(
        &*inner.store,
        &binding,
        event,
        context,
        window,
        crate::history::AsOf::Trigger,
    );
    run_turn(inner, shared, effect, &binding, history, strategy_turn).await
}

/// The channel's own turn on an event standing in for the one asked, for
/// the call `effect`: its history the room's as it was when that event
/// came (Python's turn handed the context loaded for it), its own tool
/// rows the latest (RFC §19.7.3).
async fn answer_in_place<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    answering: Answering,
    window: usize,
) -> Outcome {
    let Answering {
        event,
        binding,
        context,
        asked,
    } = answering;
    let history = crate::history::for_turn(
        &*inner.store,
        &binding,
        event,
        context,
        window,
        crate::history::AsOf::Answering(&asked),
    );
    run_turn(inner, shared, effect, &binding, history, true).await
}

/// The turn of `binding`'s channel on `event` in `context`, its history
/// read, for the call `effect`.
async fn run_turn<S: ConversationStore, F: Future<Output = (RoomEvent, RoomContext)> + Send>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    binding: &ChannelBinding,
    history: impl FnOnce(bool) -> F + Send,
    strategy_turn: bool,
) -> Outcome {
    let kit: Arc<dyn TurnKit> = Arc::new(Arc::downgrade(inner));
    let cut = |turn| shared.turn_submitted(effect, turn);
    let answered = inner
        .turns
        .run_with_history(&kit, binding, history, strategy_turn, cut)
        .await;
    let outcome = match answered {
        Ok(Answer::Output(output)) => checked_output(output),
        // Muting silences the voice, a streaming one included: its stream is
        // closed unread unless read-only takes precedence (RFC §7.5, §10.6.4).
        Ok(Answer::Streamed(output, mut turn)) if binding.muted && binding.access.writes() => {
            turn.close_stream().await;
            checked_output(stream::muted_answer(output))
        }
        Ok(Answer::Streamed(output, turn)) => {
            shared.keep_stream(
                effect,
                KeptStream {
                    turn,
                    then: None,
                    place: None,
                },
            );
            ChannelOutcome::Streamed(output).into()
        }
        Err(failure) => failure.into_outcome(),
    };
    // Its stream kept first, the turn stops being one the call awaits: an
    // abort between the two reads the stream kept, never a delivery cut
    // running.
    shared.turn_answered(effect);
    outcome
}

/// The turn of `binding`'s channel on `event` that a strategy's runner
/// takes in the room (RFC §10.6.1, §19.7): its answer, or the channel's own
/// turn, which never waits its place in the room, as the strategy orders
/// its turns itself (Python's `_serializes`).
async fn strategy_turn<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    runner: &dyn TurnRunner<S>,
    (binding, event, context): (ChannelBinding, RoomEvent, RoomContext),
    window: usize,
) -> Outcome {
    let kit = RoomKit {
        inner: Arc::clone(inner),
    };
    match runner.take(kit, event, binding, context) {
        Taken::Answered(answer) => strategy_output(answer.await),
        Taken::Own(own) => {
            let (event, binding, context) = *own;
            take_turn(
                inner,
                shared,
                effect,
                binding,
                event,
                (context, true),
                window,
            )
            .await
        }
        Taken::Passes(passes) => first_pass(inner, shared, effect, passes, window).await,
        Taken::Later(work) => match work.await {
            Ok(Next::Own(answering)) => {
                answer_in_place(inner, shared, effect, *answering, window).await
            }
            Ok(Next::FirstStands | Next::Fallback(..)) => {
                ChannelOutcome::Output(Box::default()).into()
            }
            Err(error) => strategy_output(Err(error.into())),
        },
    }
}

/// A strategy's first pass of its channel's own turn, for the call
/// `effect` (RFC §19.7.3): a pass that streams is read by the operation's
/// `ReadStream`, its text kept out of the room, then what follows it
/// ([`stream::read`]); one that answers at once is handed on here.
async fn first_pass<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    Passes { first, then }: Passes,
    window: usize,
) -> Outcome {
    let (event, binding, context) = *first;
    let history = crate::history::for_turn(
        &*inner.store,
        &binding,
        event,
        context,
        window,
        crate::history::AsOf::Trigger,
    );
    let kit: Arc<dyn TurnKit> = Arc::new(Arc::downgrade(inner));
    let cut = |turn| shared.turn_submitted(effect, turn);
    let answered = inner
        .turns
        .run_with_history(&kit, &binding, history, true, cut)
        .await;
    let output = match answered {
        Ok(Answer::Streamed(output, turn)) => {
            shared.keep_stream(
                effect,
                KeptStream {
                    turn,
                    then: Some(then),
                    place: None,
                },
            );
            shared.turn_answered(effect);
            return ChannelOutcome::Streamed(output).into();
        }
        Ok(Answer::Output(output)) => output,
        Err(failure) => {
            shared.turn_answered(effect);
            return failure.into_outcome();
        }
    };
    shared.turn_answered(effect);
    if output.error.is_some() {
        return checked_output(output);
    }
    match (then.0)(FirstPass::answered(&output)).await {
        Ok(Next::Own(answering)) => {
            answer_in_place(inner, shared, effect, *answering, window).await
        }
        Ok(Next::FirstStands | Next::Fallback(..)) => checked_output(output),
        Err(error) => strategy_output(Err(error.into())),
    }
}

/// Whether `channel`'s turn waits its place in the room (RFC §6.4): an
/// intelligence channel that takes a room's turns one at a time, unless
/// mute closes its stream unread. Read-only takes precedence over mute
/// and its stream is still consumed (RFC §7.5 rule 2).
fn serializes(channel: &dyn DynChannel, binding: &ChannelBinding) -> bool {
    channel.serializes_room_turns() && !(binding.muted && binding.access.writes())
}

/// The turn of a channel that takes a room's turns one at a time (RFC
/// §6.4): for one that steers them, `event` handed to the turn its line
/// in the room holds alone, no turn of its own; otherwise a turn that takes
/// its place in the line now and starts once the turns asked before it
/// are over, as its stream is read.
async fn ask_in_line<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    shared: &RunShared,
    effect: EffectId,
    (channel, binding): (&dyn DynChannel, ChannelBinding),
    event: RoomEvent,
    context: RoomContext,
    window: usize,
) -> Outcome {
    if channel.steers_room_turns() && room_turns::steered(inner, &binding, &event, &context).await {
        return ChannelOutcome::Output(Box::default()).into();
    }
    let place = inner.room_turns.join(&event.room_id, &binding.channel_id);
    shared.keep_queued(effect, Queued::new(place, binding, event, context, window));
    ChannelOutcome::Streamed(Box::default()).into()
}

/// Runs hooks (RFC §9.3): one SYNC hook within its timeout, or observers,
/// awaited.
pub(super) async fn hook<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    request: HookRequest,
) -> Outcome {
    match request {
        HookRequest::RunHook {
            hook,
            trigger,
            event,
            context,
            timeout,
        } => {
            if !runs_in_its_room(inner, hook, &context) {
                let skipped = HookOutcome::Returned(HookResult::allow(AllowOptions::default()));
                return HookAnswer::Ran(Box::new(skipped)).into();
            }
            let registered = inner.hook_with_spec(hook);
            let span = registered.as_ref().and_then(|(_, spec)| {
                let room_id = &event.room_id;
                inner
                    .telemetry
                    .hook_span(SpanKind::HookSync, &spec.name, trigger, room_id)
            });
            let outcome = match registered {
                Some((kept, spec)) => {
                    let mut ran = hooks::run_kept(kept, *event, *context, timeout).await;
                    hooks::retain_injections(&mut ran, &spec);
                    ran
                }
                None => {
                    HookOutcome::Raised(ErrorRecord::new("HookError", "the hook has no handler"))
                }
            };
            end_hook_span(span, &outcome);
            HookAnswer::Ran(Box::new(outcome)).into()
        }
        HookRequest::RunObservers {
            trigger,
            hooks,
            event,
            context,
        } => {
            run_observers(inner, trigger, hooks, *event, *context).await;
            HookAnswer::Observed.into()
        }
    }
}

/// Whether `hook` runs on `context`: the room in hand settles its id's
/// hooks first, and a hook forgotten as an earlier room's of the id, which
/// the operation read before, runs not (RFC §9.1, §17.2). Python's hook
/// engine, read at each firing, holds it no more.
fn runs_in_its_room<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    hook: HookId,
    context: &RoomContext,
) -> bool {
    let kit = RoomKit {
        inner: Arc::clone(inner),
    };
    kit.settle_room(&context.room);
    !inner.forgotten(hook)
}

/// Asks the kit's router which room a message that names none belongs to
/// (RFC §10.4).
pub(super) async fn route<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    query: &RouteQuery,
) -> Outcome {
    let options = router::options_of(query);
    let routed = inner
        .router()
        .route(&query.channel_id, &query.channel_type, options)
        .await;
    match routed {
        Ok(room_id) => Outcome::Routed(room_id),
        Err(error) => Outcome::Failed(crate::raised::record(&*error, "RouterError")),
    }
}

/// Those of `channel_ids` whose channel takes a streamed response in
/// `room_id`, as each says (RFC §6.1 `supports_streaming_delivery_for`);
/// a channel no longer registered takes none.
fn streams_in<S>(inner: &Inner<S>, room_id: &RoomId, channel_ids: Vec<ChannelId>) -> Outcome {
    let streams = |channel_id: &ChannelId| {
        inner
            .channel(channel_id)
            .is_some_and(|channel| channel.supports_streaming_delivery_for(room_id))
    };
    ChannelOutcome::StreamsIn(channel_ids.into_iter().filter(streams).collect()).into()
}

/// `binding`, its addresses written by its channel as an attach writes them
/// (RFC §5.7, §10.4); as given for a channel no longer registered.
fn named_binding<S>(inner: &Inner<S>, binding: ChannelBinding) -> Outcome {
    let named = match (
        inner.channel(&binding.channel_id),
        inner.registered(&binding.channel_id),
    ) {
        (Some(channel), Some(registered)) => {
            named_correspondent(binding, &*channel, registered.recipient_key())
        }
        (Some(_) | None, _) => binding,
    };
    ChannelOutcome::Named(Box::new(named)).into()
}

/// Who `binding` delivers to, as routing reads it (RFC §5.7, §10.4); `None`
/// for a channel no longer registered, whose declared key the core reads.
fn routed_recipient<S>(inner: &Inner<S>, binding: &ChannelBinding) -> Outcome {
    let recipient = inner
        .registered(&binding.channel_id)
        .and_then(|channel| channel.routed_recipient(binding));
    ChannelOutcome::Recipient(recipient).into()
}

/// The refusal of `request`, a channel's call work a close spared made
/// once the kit was sealed: a turn's, its submission or the read of its
/// stream, its link's `backend_closed`, the turn still open as its owner
/// closed (RFC §10.6.8); any other, the close's, `kit_closed` (RFC
/// §12.10.4).
fn refused_once_sealed(request: &ChannelRequest) -> ErrorRecord {
    match request {
        ChannelRequest::OnEvent { binding, .. }
            if binding.category == ChannelCategory::Intelligence =>
        {
            turns::closed()
        }
        ChannelRequest::ReadStream { .. } => turns::closed(),
        ChannelRequest::HandleInbound { .. }
        | ChannelRequest::OnEvent { .. }
        | ChannelRequest::Deliver { .. }
        | ChannelRequest::StreamsIn { .. }
        | ChannelRequest::RoomAttached { .. }
        | ChannelRequest::RoomDetached { .. }
        | ChannelRequest::BindingUpdated { .. }
        | ChannelRequest::NamedCorrespondent { .. }
        | ChannelRequest::RoutedRecipient { .. } => cut_by_close(),
    }
}

/// Tells `binding`'s channel of its attach (RFC §6.1 `on_room_attached`):
/// an intelligence channel through the turn backend, whose executor logs
/// what it raises (RFC §10.6.3); any other directly, what it raises
/// refusing the attach.
async fn room_attached<S: ConversationStore>(inner: &Inner<S>, binding: ChannelBinding) -> Outcome {
    let channel = inner.channel(&binding.channel_id);
    if binding.category == ChannelCategory::Intelligence {
        let organization =
            match control_organization(inner, &binding.room_id, channel.as_deref()).await {
                Ok(organization) => organization,
                Err(error) => return detached::failed(error),
            };
        return match inner.turns.attached(&binding, organization, channel).await {
            Ok(()) => ChannelOutcome::Told.into(),
            Err(error) => detached::failed(error),
        };
    }
    let Some(channel) = channel else {
        return ChannelOutcome::Told.into();
    };
    told(
        channel
            .on_room_attached(binding.room_id.clone(), binding)
            .await,
    )
}

/// The owning room selects the executors serving a declaration. Local live
/// callbacks still borrow their channel without a store lookup.
async fn control_organization<S: ConversationStore>(
    inner: &Inner<S>,
    room_id: &RoomId,
    channel: Option<&dyn DynChannel>,
) -> Result<Option<String>, RoomKitError> {
    if !inner.turns.carries_controls(channel) {
        return Ok(None);
    }
    Ok(inner
        .store
        .get_room(room_id)
        .await?
        .and_then(|room| room.organization_id))
}

/// Push the stored gate to a live channel, regardless of its category.
fn binding_updated<S>(inner: &Inner<S>, binding: &ChannelBinding) -> Outcome {
    let Some(channel) = inner.channel(&binding.channel_id) else {
        return ChannelOutcome::Told.into();
    };
    told(channel.update_binding(&binding.room_id, binding))
}

/// A room callback's answer: told, or failed with the record of what the
/// channel raised, which carries what the error declares, as Python
/// propagates the error itself (RMK-2500).
fn told(answered: Result<(), ChannelError>) -> Outcome {
    match answered {
        Ok(()) => ChannelOutcome::Told.into(),
        Err(error) => Outcome::Failed(
            crate::conference::reservation_error(&error)
                .or_else(|| crate::text_errors::text_record(&*error))
                .unwrap_or_else(|| crate::raised::record(&*error, "ChannelError")),
        ),
    }
}

/// The failure of a call the kit's close cut or refused (RFC §12.10.4): a
/// send so read `failed`, code `kit_closed`, retryable.
pub(crate) fn cut_by_close() -> ErrorRecord {
    ErrorRecord::new(KIT_CLOSED, "the kit closed before this call ended")
}

/// What a write of the store came to, once it ended; nothing while it runs.
pub(crate) use crate::context::Written;

/// The run's hold on a write's task once the write ended: never sent,
/// dropped once the run went on from the write's outcome.
pub(super) type WentOn = oneshot::Sender<Infallible>;

/// Carries out `request`, a write of the store, as a task of its own the
/// kit tracks, which the run's abort does not end: a write decided runs to
/// its end, whatever becomes of its run, as the Python implementation runs
/// its decided writes (RFC §13.6), but the kit's close, which gives it its
/// grace, then cuts it (RFC §12.10.4). The task ends once the run went on
/// from the write's outcome too, when the run keeps its hold, so that an
/// inbound run's commit takes its place in the room's lane before its task
/// ends. Returns the run's call, which answers the write's outcome, where
/// anyone else reads it, and the run's hold.
///
/// `opened` is the room the write creates for an inbound message (RFC
/// §10.1 step 2): once written, the kit sets it up as a room it creates
/// ([`RoomKit::set_up_opened_room`]) before the write answers, and a set-up
/// that fails is the write's failure.
pub(super) fn write<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    request: StoreRequest,
    opened: Option<Room>,
) -> (
    impl Future<Output = Outcome> + Send + 'static,
    Written,
    WentOn,
) {
    let (ended, written) = watch::channel(None);
    let (went_on, run_going_on) = oneshot::channel();
    let writer = Arc::clone(inner);
    let writing = async move {
        let outcome = unwinding(write_and_set_up(&writer, request, opened))
            .await
            .unwrap_or_else(|_panic| Outcome::Failed(panicked()));
        if let Outcome::Failed(error) = &outcome
            && ended.is_closed()
        {
            // Nobody reads it: its run was aborted, its caller gone.
            log_left_failed(error);
        }
        ended.send_replace(Some(outcome));
        let Err(_went_on) = run_going_on.await;
    };
    // Refused once the close's grace ran out, but for work the close
    // spared, and once the kit is sealed.
    let spawned = inner.tasks.spawn(Kind::Write, writing).is_some();
    let mut read = written.clone();
    let call = async move {
        if !spawned {
            return Outcome::Failed(cut_by_close());
        }
        outcome_of(&mut read).await
    };
    (call, written, went_on)
}

/// `request` carried out on the store, then, once it wrote `opened`, that
/// room set up as the kit sets up a room it creates (RFC §19.7).
async fn write_and_set_up<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    request: StoreRequest,
    opened: Option<Room>,
) -> Outcome {
    let outcome = store(&*inner.store, request).await;
    let (Some(room), Outcome::Store(StoreOutcome::Stored)) = (opened, &outcome) else {
        return outcome;
    };
    let kit = RoomKit {
        inner: Arc::clone(inner),
    };
    match kit.set_up_opened_room(&room).await {
        Ok(()) => outcome,
        Err(error) => Outcome::Failed(ErrorRecord::new(error.class_name(), error.to_string())),
    }
}

/// Logs `error`, a write's that failed once its caller was gone, as
/// Python's `run_to_its_end` logs it: nobody else learns of it. One the
/// kit's close caused, a write it refused, is expected, and noted at debug
/// (RFC §12.10.4).
pub(super) fn log_left_failed(error: &ErrorRecord) {
    if error.error_type == KIT_CLOSED {
        tracing::debug!(
            target: "roomkit::driver",
            error_type = %error.error_type,
            message = %error.message,
            "the writes a gone caller left ended as the kit closed"
        );
        return;
    }
    tracing::error!(
        target: "roomkit::driver",
        error_type = %error.error_type,
        message = %error.message,
        "the writes a gone caller left failed"
    );
}

/// The failure of a call that panicked.
pub(super) fn panicked() -> ErrorRecord {
    ErrorRecord::new("Panic", "the call panicked")
}

/// What the write `written` tells came to, once it ended: a failure for one
/// that never ended, its task dropped with the runtime.
pub(crate) async fn outcome_of(written: &mut Written) -> Outcome {
    match written.wait_for(Option::is_some).await {
        Ok(outcome) => outcome.clone().unwrap_or(Outcome::DeadlinePassed),
        Err(_dropped) => Outcome::Failed(ErrorRecord::new(
            "Cancelled",
            "the store's write did not end",
        )),
    }
}

/// Performs a notice: publishes a framework event, or runs observer hooks in
/// the background, as tasks the kit tracks, logging what they raise (RFC
/// §9.3). A background observer runs outside every call's execution
/// context: it runs after the fact, and nothing awaits it as its own. The
/// body of one a cascade fires once an event's delivery set has run, of an
/// ASYNC hook of `BEFORE_BROADCAST` observing the event its chain allowed,
/// or of one a direct change fires, is that work while it runs (a
/// [`HookBody`]): its
/// calls into the room draw on the work's hook calls, at least one deeper
/// than its event (RFC §8.3, §9.5.1, §10.1 step 16, gap G-087). Once the
/// kit is shut down, none runs.
pub(crate) fn perform<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    notice: Notice,
) -> Option<Handled> {
    match notice {
        Notice::FrameworkEvent(event) => return inner.emit(event),
        // The run's own: the driver stops its read (`Driver::notice`).
        Notice::StopReading { .. }
        | Notice::CutReadOver { .. }
        | Notice::Span(_)
        | Notice::Answered(_)
        | Notice::Failure { .. } => {}
        Notice::AsyncHooks {
            trigger,
            hooks,
            event,
            context,
            after_delivery,
            then,
        } => {
            let observers: Vec<_> = hooks
                .into_iter()
                .filter_map(|hook| observe(inner, trigger, hook, &event, &context))
                .collect();
            let countdown = then.map(|then| Countdown::new(inner, observers.len(), then));
            for observing in observers {
                let ticket = countdown.as_ref().map(Countdown::ticket);
                let observing =
                    in_its_work(trigger, &event.room_id, after_delivery.as_ref(), observing);
                let observing = async move {
                    observing.await;
                    if let Some(handled) = ticket.and_then(Ticket::finish) {
                        handled.wait().await;
                    }
                };
                // The observers start in the order they were fired, as the
                // Python implementation's tasks do (RFC §10.3).
                // Nothing waits for an observer: a close one calls spares it
                // alone; the kit's close gives it its grace, then cuts it.
                if inner.tasks.spawn_observer(observing).is_none() {
                    tracing::debug!(
                        target: "roomkit::hooks",
                        ?trigger,
                        "the kit is shut down: an observer hook is not run"
                    );
                }
            }
            if let Some(countdown) = countdown {
                // No observer could run: the event follows at once.
                return countdown.ticket().finish();
            }
        }
    }
    None
}

/// The observers a framework event follows, as the Python implementation's
/// `then` follows its hooks (RFC §8.2 `event_processed`): the last of them
/// to end, finished, failed or cut, publishes it. No task of its own waits
/// for them, which a close called from one of them would wait for in turn.
struct Countdown {
    shared: Arc<CountdownState>,
}

struct CountdownState {
    left: std::sync::atomic::AtomicUsize,
    then: std::sync::Mutex<Option<CoreEvent>>,
    publish: Box<dyn Fn(CoreEvent) -> Option<Handled> + Send + Sync>,
}

/// One observer's place in a [`Countdown`]: its end counts, however it
/// ends.
struct Ticket {
    shared: Option<Arc<CountdownState>>,
}

impl Countdown {
    /// A countdown over `observers` observers, then `then`, the event
    /// published by `inner`; one more ticket stands for the firing itself,
    /// which [`perform`] ends once every observer is spawned.
    fn new<S: ConversationStore>(inner: &Arc<Inner<S>>, observers: usize, then: CoreEvent) -> Self {
        let kit = Arc::downgrade(inner);
        Self {
            shared: Arc::new(CountdownState {
                left: std::sync::atomic::AtomicUsize::new(observers.saturating_add(1)),
                then: std::sync::Mutex::new(Some(then)),
                publish: Box::new(move |event| kit.upgrade().and_then(|inner| inner.emit(event))),
            }),
        }
    }

    fn ticket(&self) -> Ticket {
        Ticket {
            shared: Some(Arc::clone(&self.shared)),
        }
    }
}

impl Ticket {
    /// Counts this end: the event's handlers to wait for when it was the
    /// last.
    fn finish(mut self) -> Option<Handled> {
        let shared = self.shared.take()?;
        shared.count()
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        // An observer that panicked or was cut ends all the same.
        if let Some(shared) = self.shared.take() {
            drop(shared.count());
        }
    }
}

impl CountdownState {
    fn count(&self) -> Option<Handled> {
        let previous = self.left.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        if previous != 1 {
            return None;
        }
        let then = self
            .then
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()?;
        (self.publish)(then)
    }
}

/// `observing`, a hook's body on `trigger`, run as the work
/// `after_delivery` names, in `room_id`, until it is over; as it is outside
/// every work otherwise. A call it makes into the room returns at its
/// decision when `trigger` is an ASYNC trigger's (`AFTER_BROADCAST`, a
/// change's), and once its delivery set has run when it is a SYNC
/// trigger's, `BEFORE_BROADCAST`, as the Python implementation's calls do.
fn in_its_work(
    trigger: HookTrigger,
    room_id: &RoomId,
    after_delivery: Option<&AfterDelivery>,
    observing: impl Future<Output = ()> + Send + 'static,
) -> impl Future<Output = ()> + Send + 'static {
    let detaches = trigger.execution() == HookExecution::Async;
    let body = after_delivery
        .map(|work| HookBody::new(room_id.clone(), work.budget.clone(), work.floor, detaches));
    async move {
        let Some(body) = body else {
            return observing.await;
        };
        let _running = body.running();
        ExecutionContext::of_hook_body(body).scope(observing).await;
    }
}

/// Runs observer hooks concurrently and returns once every one has
/// finished or timed out, what they raise logged (RFC §9.3, gap G-050).
/// Awaited, each runs in the context and the marks of the call that awaits
/// it.
async fn run_observers<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    trigger: HookTrigger,
    hooks: Vec<HookId>,
    event: RoomEvent,
    context: RoomContext,
) {
    let execution = ExecutionContext::current();
    let marks = Marks::current();
    let mut observers = JoinSet::new();
    for hook in hooks {
        if let Some(observing) = observe(inner, trigger, hook, &event, &context) {
            observers.spawn(marks.clone().scoped(execution.clone().scope(observing)));
        }
    }
    while let Some(joined) = observers.join_next().await {
        if let Err(failure) = joined {
            if inner.tasks.is_closing() && failure.is_cancelled() {
                tracing::debug!(target: "roomkit::hooks", ?trigger, "an awaited observer hook was cut as the kit closed");
                continue;
            }
            tracing::warn!(
                target: "roomkit::hooks",
                ?trigger,
                panicked = failure.is_panic(),
                "an awaited observer hook did not finish"
            );
        }
    }
}

/// One observer's run on `event`, within its timeout, reporting what it
/// raised; `None` for a hook with no handler, or one that runs not in the
/// room `context` holds ([`runs_in_its_room`]).
pub(crate) fn observe<S: ConversationStore>(
    inner: &Arc<Inner<S>>,
    trigger: HookTrigger,
    hook: HookId,
    event: &RoomEvent,
    context: &RoomContext,
) -> Option<impl Future<Output = ()> + Send + 'static> {
    if !runs_in_its_room(inner, hook, context) {
        return None;
    }
    let (kept, spec) = inner.hook_with_spec(hook)?;
    let inner = Arc::clone(inner);
    let (event, context) = (event.clone(), context.clone());
    Some(async move {
        let room_id = event.room_id.clone();
        let span = inner
            .telemetry
            .hook_span(SpanKind::HookAsync, &spec.name, trigger, &room_id);
        let outcome = hooks::run_kept(kept, event, context, spec.timeout).await;
        end_observer_span(span, &outcome);
        inner.report_observer(&spec, trigger, room_id, &outcome);
    })
}

fn channel_output(result: Result<ChannelOutput, ChannelError>) -> Outcome {
    match result {
        Ok(output) => checked_output(Box::new(output)),
        Err(error) => channel_failed(&error),
    }
}

/// A strategy ending its own turn leaves no failure of the inbound call.
/// Transport cancellations still go through `channel_output` (RFC §10.2).
fn strategy_output(result: Result<ChannelOutput, ChannelError>) -> Outcome {
    if result.as_ref().is_err_and(|error| {
        matches!(
            error.downcast_ref::<RoomKitError>(),
            Some(RoomKitError::Cancelled)
        )
    }) {
        return ChannelOutcome::Output(Box::default()).into();
    }
    channel_output(result)
}

/// What a channel's `on_event()` or `deliver()` failing with `error` reads
/// as: the provider's refusal it carries, when it is the kit's
/// `ProviderDelivery`, Python's `ProviderDeliveryError`; else the failure
/// [`failure_record`] reads, carrying the provider's refusal the error
/// holds under the integrator's class or in a realtime failure, Python's
/// `provider_result` of its subclass of `ProviderDeliveryError` (RMK-2496).
pub(crate) fn channel_failed(error: &ChannelError) -> Outcome {
    if let Some(record) = crate::text_errors::text_record(&**error) {
        return Outcome::Failed(record);
    }
    let kit_error = error.downcast_ref::<RoomKitError>();
    if let Some(result) = kit_error.and_then(RoomKitError::provider_result) {
        return ChannelOutcome::ProviderDelivery(Box::new(result.clone())).into();
    }
    let record = failure_record(error, kit_error);
    match crate::raised::provider_result(&**error) {
        Some(result) => ChannelOutcome::Raised(Box::new(Raised {
            delivery: DeliveryError::raised(&record),
            error: record,
            provider_result: Some(result),
        }))
        .into(),
        None => Outcome::Failed(record),
    }
}

/// The record of `error`, a channel's failure: a kit error of the code its
/// class carries, `kit_closed`, or else of its Python class's name, as
/// Python's delivery reads an error's `code` or its type's name (RFC
/// §5.13); any other of the class a [`ClassedError`] names, its attributes
/// kept, else of type `ChannelError`, a boxed error having no class name.
/// An error held by another declares its `code` and `retryable` through
/// it, as Python reads them off the error itself (RMK-2489, RMK-2496): a
/// realtime failure's cause, a record from across the turn backend, the
/// record of what a channel, the room's lock, the router or the identity
/// resolver raised, the error a class names. Its message is the error's
/// own, as Python's `str()` reads it, never a holder's words (RMK-2500).
fn failure_record(error: &ChannelError, kit_error: Option<&RoomKitError>) -> ErrorRecord {
    let classed = error.downcast_ref::<ClassedError>();
    let code = match kit_error {
        Some(kit_error) => kit_error.code().unwrap_or_else(|| kit_error.class_name()),
        None => classed
            .map_or("ChannelError", ClassedError::record_class)
            .to_owned(),
    };
    let mut attributes = classed
        .map(ClassedError::attributes)
        .cloned()
        .unwrap_or_default();
    let holds = matches!(
        kit_error,
        None | Some(
            RoomKitError::Realtime(_)
                | RoomKitError::RemoteTurn { .. }
                | RoomKitError::Lock(_)
                | RoomKitError::Router(_)
                | RoomKitError::Identity(_)
                | RoomKitError::Channel { .. }
        )
    );
    for name in [crate::raised::CODE, crate::raised::RETRYABLE] {
        if holds
            && !attributes.contains_key(name)
            && let Some(said) = crate::raised::attribute(&**error, name)
        {
            attributes.insert(name.to_owned(), said);
        }
    }
    ErrorRecord {
        attributes: Box::new(attributes),
        ..ErrorRecord::new(code, crate::raised::message(&**error))
    }
}

/// A channel's answer, unless a response it carries holds a content its
/// model refuses, built by struct literal past the model's check: the call
/// then reads as the channel raising the `ValueError` Python's model raises
/// when built, none of its responses kept. A response kept is written as
/// its constructor writes it.
fn checked_output(mut output: Box<ChannelOutput>) -> Outcome {
    match output
        .response_events
        .iter_mut()
        .find_map(|event| event.check().err())
    {
        Some(refusal) => refused_content(&refusal),
        None => ChannelOutcome::Output(output).into(),
    }
}

/// A channel's answer that produced what its model refuses: Python's
/// `ValueError`, in the model's words.
fn refused_content(refusal: &ModelError) -> Outcome {
    Outcome::Failed(ErrorRecord::new("ValueError", refusal.to_string()))
}

/// A channel the kit no longer holds, asked to parse a message.
fn unknown_channel(channel_id: &ChannelId) -> Outcome {
    Outcome::Failed(ErrorRecord::new(
        "UnknownChannel",
        format!("no channel {channel_id} is registered"),
    ))
}

/// A channel the kit no longer holds, unregistered since the operation
/// started, asked to take or deliver an event: the delivery set skips a
/// transport and reports an intelligence channel (gap G-048).
fn unregistered_channel(channel_id: &ChannelId) -> Outcome {
    Outcome::Failed(ErrorRecord::new(
        CHANNEL_NOT_REGISTERED,
        format!("no channel {channel_id} is registered"),
    ))
}

/// What the pipeline asks of the discussion this process runs for the room,
/// under the room's lock (RFC §19.7.5); a room it runs none for has nothing
/// to answer, and no turn to give. What the discussion raises is answered
/// as a failure: logged for a committed message, the call's for the rest.
pub(super) async fn discussion<S: ConversationStore>(
    inner: &Inner<S>,
    request: DiscussionRequest,
) -> Outcome {
    let room_id = match &request {
        DiscussionRequest::Committed { room_id, .. }
        | DiscussionRequest::Instruction { room_id, .. }
        | DiscussionRequest::Turn { room_id, .. } => room_id,
    };
    let Some(seam) = inner.discussions.get(room_id) else {
        tracing::warn!(
            target: "roomkit::discussion",
            %room_id,
            "no discussion of the room runs in this process: it is told nothing"
        );
        return match request {
            DiscussionRequest::Turn { .. } => DiscussionOutcome::Turn(NextTurn::default()).into(),
            DiscussionRequest::Committed { .. } | DiscussionRequest::Instruction { .. } => {
                DiscussionOutcome::Done.into()
            }
        };
    };
    let answered = match request {
        DiscussionRequest::Committed {
            event,
            reach,
            context,
            ..
        } => seam
            .on_committed(*event, reach, *context)
            .await
            .map(|()| DiscussionOutcome::Done),
        DiscussionRequest::Instruction { event, .. } => seam
            .queue_instruction(*event)
            .await
            .map(|()| DiscussionOutcome::Done),
        DiscussionRequest::Turn { context, .. } => {
            seam.next_turn(*context).await.map(DiscussionOutcome::Turn)
        }
    };
    match answered {
        Ok(outcome) => outcome.into(),
        Err(error) => Outcome::Failed(ErrorRecord::new("RoomKitError", error.to_string())),
    }
}
