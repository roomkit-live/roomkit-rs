//! What `delegate` and the background helpers refuse, and in which words
//! (RFC §23.3, §23.4): a parent room the store fails to read, a hand-back
//! they cannot keep, an agent that is none of the room's, each as the
//! Python implementation's (`core/mixins/delegation.py`,
//! `core/mixins/background.py`, `tasks/background.py`); a delegation
//! the kit's close lands in before its task ran (RFC §12.10.4); and the
//! store write a task's child room's events go through (RFC §14.3).

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

#[path = "delegate/closing.rs"]
mod closing;
#[path = "delegate/preflight.rs"]
mod preflight;
#[path = "delegate/preparation.rs"]
mod preparation;

use std::collections::{BTreeSet, VecDeque};
use std::future::{Future, pending, poll_fn, ready};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelId, ChannelType, EventId, Identity, IdentityId, Observation,
    Participant, ParticipantId, Room, RoomEvent, RoomId, Task,
};
use roomkit::model::{
    ChannelCategory, ChannelOutput, DeliveryOutcome, DeliveryOutcomeStatus, EventContent,
    EventType, RoomContext, TaskStatus, ToolCallContent,
};
use roomkit::orchestration::RecentOptions;
use roomkit::tasks::{DelegatedTask, DelegatedTaskResult, SubmitOptions, TaskRunner, WaitOptions};
use roomkit::telemetry::{MockTelemetryProvider, SpanKind};
use roomkit::testing::{
    EchoAgent, EchoAgentOptions, RecordingTransport, RecordingTransportOptions, idle,
};
use roomkit::{
    AttachChannelOptions, CancelTaskOptions, ConversationStore, CreateRoomOptions, DelegateOptions,
    DeliveryContext, DeliveryStrategy, HookExecution, HookOptions, HookTrigger, InMemoryStore,
    ResponseItem, RoomKit, RoomKitError, RoomKitOptions, StartTaskOptions, StoreError,
    StoreFailure, current_turn_host, store,
};
use roomkit_core::rules::transcoding::text_of;
use tokio::sync::Notify;

/// How long a wait that should end may take before the test fails it.
const BOUND: Duration = Duration::from_secs(5);

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room() -> RoomId {
    RoomId::new("r").unwrap()
}

/// Forwards each of the store's methods named to the in-memory store.
macro_rules! forward {
    ($($name:ident($($argument:ident: $kind:ty),*) -> $answer:ty;)*) => {
        $(
            async fn $name(&self, $($argument: $kind),*) -> Result<$answer, StoreError> {
                self.store.$name($($argument),*).await
            }
        )*
    };
}

/// An in-memory store whose reads of a room fail once `down` is set, as a
/// database gone does; once `held` is set, its read of the room `r`'s
/// participants, which a context of it reads, tells `entered`, then waits
/// for `go`; while `contexts_down` is set, that read fails, the room
/// itself still read; once `ghost_held` is set, its read of the room `r`'s
/// binding of the channel `ghost` tells `entered`, then waits for `go`.
#[derive(Debug, Default)]
struct RoomReadsFail {
    store: InMemoryStore,
    preparation: Option<preparation::Preparation>,
    down: AtomicBool,
    held: AtomicBool,
    entered: Notify,
    go: Notify,
    contexts_down: AtomicBool,
    ghost_held: AtomicBool,
    /// Set, a context of the room `r` reads it gone, its own read still
    /// finding it.
    context_gone: AtomicBool,
}

impl ConversationStore for RoomReadsFail {
    async fn create_room(&self, room: Room) -> Result<Room, StoreError> {
        let mut room = room;
        if self
            .preparation
            .as_ref()
            .is_some_and(|p| p.foreign.load(Ordering::SeqCst))
        {
            room.metadata = serde_json::from_value(serde_json::json!({
                "task_id": "another-task", "task_status": "pending", "keep": true
            }))
            .unwrap();
        }
        if let Some(preparation) = &self.preparation {
            preparation
                .stop(preparation::Boundary::BeforeCreate)
                .await?;
        }
        let created = self.store.create_room(room).await?;
        if let Some(preparation) = &self.preparation {
            preparation.stop(preparation::Boundary::AfterCreate).await?;
        }
        Ok(created)
    }

    async fn list_participants(&self, room_id: &RoomId) -> Result<Vec<Participant>, StoreError> {
        if *room_id == room()
            && let Some(preparation) = &self.preparation
        {
            preparation
                .stop(preparation::Boundary::BeforeAnnounce)
                .await?;
        }
        if *room_id == room() && self.held.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.go.notified().await;
        }
        if *room_id == room() && self.contexts_down.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable(StoreFailure::new(
                "the store is down",
            )));
        }
        self.store.list_participants(room_id).await
    }

    async fn load_room_context(
        &self,
        room_id: &RoomId,
    ) -> Result<(Option<Room>, Vec<ChannelBinding>, Vec<Participant>), StoreError> {
        if *room_id == room() && self.context_gone.load(Ordering::SeqCst) {
            return Ok((None, Vec::new(), Vec::new()));
        }
        let room = self.get_room(room_id).await?;
        let bindings = self.list_bindings(room_id).await?;
        let participants = self.list_participants(room_id).await?;
        Ok((room, bindings, participants))
    }

    async fn get_room(&self, room_id: &RoomId) -> Result<Option<Room>, StoreError> {
        if self
            .preparation
            .as_ref()
            .is_some_and(|p| p.read_fails.load(Ordering::SeqCst))
        {
            return Err(StoreError::Unavailable(StoreFailure::new(
                "cleanup unavailable",
            )));
        }
        if self.down.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable(StoreFailure::new(
                "the database is gone",
            )));
        }
        self.store.get_room(room_id).await
    }

    async fn get_binding(
        &self,
        room_id: &RoomId,
        channel_id: &ChannelId,
    ) -> Result<Option<ChannelBinding>, StoreError> {
        if *room_id == room()
            && channel_id.as_str() == "ghost"
            && self.ghost_held.swap(false, Ordering::SeqCst)
        {
            self.entered.notify_one();
            self.go.notified().await;
        }
        self.store.get_binding(room_id, channel_id).await
    }

    async fn patch_room_metadata(
        &self,
        room_id: &RoomId,
        patch: roomkit::model::Metadata,
        options: store::PatchRoomMetadataOptions,
    ) -> Result<Option<Room>, StoreError> {
        if let Some(preparation) = &self.preparation {
            preparation.patch().await?;
        }
        self.store
            .patch_room_metadata(room_id, patch, options)
            .await
    }

    forward! {
        update_room(room: Room) -> Room;
        delete_room(room_id: &RoomId) -> bool;
        list_rooms(options: store::ListRoomsOptions) -> Vec<Room>;
        find_rooms(options: store::FindRoomsOptions) -> Vec<Room>;
        advance_delivered_index(
            room_id: &RoomId,
            index: u64,
            options: store::AdvanceDeliveredIndexOptions
        ) -> bool;
        add_binding(binding: ChannelBinding) -> ChannelBinding;
        update_binding(binding: ChannelBinding) -> ChannelBinding;
        remove_binding(room_id: &RoomId, channel_id: &ChannelId) -> bool;
        list_bindings(room_id: &RoomId) -> Vec<ChannelBinding>;
        add_participant(participant: Participant) -> Participant;
        get_participant(room_id: &RoomId, participant_id: &ParticipantId) -> Option<Participant>;
        update_participant(participant: Participant) -> Participant;
        delete_participant(room_id: &RoomId, participant_id: &ParticipantId) -> ();
        create_identity(identity: Identity) -> Identity;
        get_identity(identity_id: &IdentityId) -> Option<Identity>;
        resolve_identity(
            channel_type: &ChannelType,
            address: &str,
            options: store::ResolveIdentityOptions
        ) -> Option<Identity>;
        link_address(
            identity_id: &IdentityId,
            channel_type: &ChannelType,
            address: &str,
            options: store::LinkAddressOptions
        ) -> ();
        check_idempotency(room_id: &RoomId, key: &str, channel_id: Option<&ChannelId>) -> bool;
        commit_event(
            room_id: &RoomId,
            event: RoomEvent,
            options: store::CommitEventOptions
        ) -> RoomEvent;
        get_event(event_id: &EventId) -> Option<RoomEvent>;
        update_event(event: RoomEvent) -> RoomEvent;
        delete_event(
            room_id: &RoomId,
            event_id: &EventId,
            options: store::DeleteEventOptions
        ) -> Vec<RoomEvent>;
        get_event_count(room_id: &RoomId, options: store::GetEventCountOptions) -> u64;
        list_events(room_id: &RoomId, options: store::ListEventsOptions) -> Vec<RoomEvent>;
        add_task(task: Task) -> Task;
        add_observation(observation: Observation) -> Observation;
        list_tasks(room_id: &RoomId, options: store::ListTasksOptions) -> Vec<Task>;
        list_observations(room_id: &RoomId) -> Vec<Observation>;
        get_task(task_id: &roomkit::model::TaskId) -> Option<Task>;
        update_task(task: Task) -> Task;
        add_event(event: RoomEvent) -> RoomEvent;
        mark_read(room_id: &RoomId, channel_id: &ChannelId, event_id: &EventId) -> ();
        mark_all_read(room_id: &RoomId, channel_id: &ChannelId) -> ();
        get_unread_count(room_id: &RoomId, channel_id: &ChannelId) -> u64;
        list_read_markers(room_id: &RoomId) -> std::collections::BTreeMap<ChannelId, u64>;
        find_latest_room(
            participant_id: &ParticipantId,
            options: store::FindLatestRoomOptions
        ) -> Option<Room>;
        find_room_id_by_channel(
            channel_id: &ChannelId,
            options: store::FindRoomIdByChannelOptions
        ) -> Option<RoomId>;
        get_thread_summaries(
            room_id: &RoomId,
            root_event_ids: &[EventId]
        ) -> std::collections::BTreeMap<EventId, roomkit::model::ThreadSummary>;
    }
}

/// A kit holding the room `r` and the agent `worker`, its agent nowhere.
async fn kit_with<S: ConversationStore>(store: S) -> RoomKit<S> {
    kit_configured(RoomKitOptions::with_store(store)).await
}

async fn kit_configured<S: ConversationStore>(options: RoomKitOptions<S>) -> RoomKit<S> {
    let kit = RoomKit::new(options);
    let worker = EchoAgent::new(channel("worker"), "Found it.", EchoAgentOptions::default());
    kit.register_channel(worker).unwrap();
    let create = CreateRoomOptions {
        room_id: Some(room()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit
}

// Python: core/mixins/delegation.py delegate, whose get_room lets the
// store's failure through; RoomNotFoundError only for a room missing or
// another organization's (no test of its own: RMK-1192).
#[tokio::test]
async fn a_parent_room_the_store_fails_to_read_fails_the_delegation_with_its_error() {
    let kit = kit_with(RoomReadsFail::default()).await;
    kit.store().down.store(true, Ordering::SeqCst);

    let refused = kit
        .delegate(
            &room(),
            &channel("worker"),
            "Find it.",
            DelegateOptions::default(),
        )
        .await;

    let refusal = refused.err().unwrap();
    assert_eq!(
        (
            matches!(refusal, RoomKitError::Store(_)),
            refusal.to_string().contains("the database is gone")
                || std::error::Error::source(&refusal)
                    .is_some_and(|cause| cause.to_string().contains("the database is gone"))
        ),
        (true, true),
        "{refusal:?}"
    );
    kit.close().await.unwrap();
}

// Python: tests/tasks/test_delegation_ends_failed.py::test_a_task_failing_before_it_is_announced_fires_no_completion[inline], [background]
// RFC §23.3: the parent room's context, read to announce the task, fails
// once the room itself was read: the delegation fails with the store's
// error before ON_TASK_DELEGATED fires, and nothing reports the end of a
// task never announced. Its delegation span still ends in error.
#[tokio::test]
async fn a_task_failing_before_it_is_announced_fires_no_completion() {
    for wait in [true, false] {
        let telemetry = Arc::new(MockTelemetryProvider::default());
        let options = RoomKitOptions {
            telemetry: Some(Arc::clone(&telemetry).into()),
            ..RoomKitOptions::with_store(RoomReadsFail::default())
        };
        let kit = kit_configured(options).await;
        let heard: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        for (trigger, name) in [
            (HookTrigger::OnTaskDelegated, "delegated"),
            (HookTrigger::OnTaskCompleted, "completed"),
        ] {
            let noted = Arc::clone(&heard);
            let observer = HookOptions {
                execution: HookExecution::Async,
                ..HookOptions::default()
            };
            let record = move |_event: RoomEvent, _| {
                noted.lock().unwrap().push(name);
                ready(())
            };
            kit.hook(trigger, record, observer).unwrap();
        }
        let ended: Arc<Mutex<Vec<TaskStatus>>> = Arc::default();
        let noted = Arc::clone(&ended);
        let options = DelegateOptions {
            wait,
            on_complete: Some(Arc::new(move |result: DelegatedTaskResult| {
                noted.lock().unwrap().push(result.status);
                Box::pin(async {})
            })),
            ..DelegateOptions::default()
        };

        kit.store().contexts_down.store(true, Ordering::SeqCst);
        let refused = kit
            .delegate(&room(), &channel("worker"), "Count.", options)
            .await;
        kit.store().contexts_down.store(false, Ordering::SeqCst);
        idle(&kit).await;

        let refusal = refused.err().map(|refusal| {
            refusal.to_string().contains("the store is down")
                || std::error::Error::source(&refusal)
                    .is_some_and(|cause| cause.to_string().contains("the store is down"))
        });
        let recent = RecentOptions {
            agent_id: Some("worker".to_owned()),
            ..RecentOptions::default()
        };
        let lines = kit.status_bus().recent(recent).await.len();
        assert_eq!(
            (
                wait,
                refusal,
                heard.lock().unwrap().clone(),
                ended.lock().unwrap().clone(),
                lines
            ),
            (wait, Some(true), Vec::new(), Vec::new(), 0)
        );
        let spans = telemetry.get_spans(SpanKind::Delegation);
        assert_eq!(spans.len(), 1);
        let span = spans.first().unwrap();
        let mode = if wait { "inline" } else { "background" };
        assert_eq!(span.name, format!("delegation.{mode}"));
        assert_eq!(span.status, "error");
        assert_eq!(span.room_id.as_deref(), Some("r"));
        assert_eq!(span.channel_id.as_deref(), Some("worker"));
        assert_eq!(telemetry.get_active_spans(), vec![]);
        kit.close().await.unwrap();
        assert_eq!(telemetry.get_spans(SpanKind::Delegation).len(), 1);
    }
}

// Python: core/mixins/delegation.py _announce_task, whose _build_context
// raises RoomNotFoundError for a parent room gone since delegate read it:
// the delegation fails with it, the task never announced.
#[tokio::test]
async fn a_parent_room_gone_at_the_announce_fails_the_delegation() {
    let kit = kit_with(RoomReadsFail::default()).await;
    let heard: Arc<Mutex<Vec<RoomEvent>>> = Arc::default();
    let noted = Arc::clone(&heard);
    let observer = HookOptions {
        execution: HookExecution::Async,
        ..HookOptions::default()
    };
    let record = move |event: RoomEvent, _| {
        noted.lock().unwrap().push(event);
        ready(())
    };
    kit.hook(HookTrigger::OnTaskDelegated, record, observer)
        .unwrap();

    kit.store().context_gone.store(true, Ordering::SeqCst);
    let refused = kit
        .delegate(
            &room(),
            &channel("worker"),
            "Count.",
            DelegateOptions::default(),
        )
        .await;
    idle(&kit).await;

    assert_eq!(
        (
            refused.err().map(|refusal| refusal.to_string()),
            heard.lock().unwrap().len()
        ),
        (Some(RoomKitError::RoomNotFound(room()).to_string()), 0)
    );
    kit.close().await.unwrap();
}

// Python: tests/tasks/test_delegation_brief_and_hand_back.py::test_an_unknown_hand_back_and_a_negative_conversation_are_refused
// (the conversation, a u64 here, is never negative); its words, the
// name quoted as Python's `!r` writes it.
#[tokio::test]
async fn an_unknown_hand_back_and_a_post_by_no_agent_of_the_room_are_refused() {
    let kit = kit_with(InMemoryStore::default()).await;
    let unknown = DelegateOptions {
        hand_back: "shout".to_owned(),
        ..DelegateOptions::default()
    };
    let posted = DelegateOptions {
        hand_back: "post".to_owned(),
        ..DelegateOptions::default()
    };

    // The words of a ValueError alone.
    let words = |outcome: Result<_, RoomKitError>| {
        if let Some(RoomKitError::Value(message)) = outcome.err() {
            Some(message)
        } else {
            None
        }
    };
    let refusals = (
        words(
            kit.delegate(&room(), &channel("worker"), "Count.", unknown)
                .await,
        ),
        words(
            kit.delegate(&room(), &channel("worker"), "Count.", posted)
                .await,
        ),
    );

    assert_eq!(
        refusals,
        (
            Some("hand_back must be one of ('relay', 'post'), not 'shout'".to_owned()),
            Some(
                "hand_back='post' posts as 'worker', which must be an intelligence channel \
                 attached to room 'r'"
                    .to_owned()
            )
        )
    );
    kit.close().await.unwrap();
}

// Python: tests/tasks/test_background_tasks.py::test_start_task_refuses_a_channel_that_is_no_agent_of_the_room
#[tokio::test]
async fn start_task_refuses_a_channel_that_is_no_agent_of_the_room() {
    let kit = kit_with(InMemoryStore::default()).await;

    let refused = kit
        .start_task(
            &room(),
            &channel("worker"),
            "Count.",
            StartTaskOptions::default(),
        )
        .await;

    assert_eq!(
        matches!(
            refused,
            Err(RoomKitError::Value(message)) if message == "'worker' is not an agent of room 'r'"
        ),
        true
    );
    kit.close().await.unwrap();
}

// Python: tests/tasks/test_integration.py::TestDelegateIntegration::test_invalid_agent_raises
// and tests/test_declared_strategies.py::test_an_id_the_kit_does_not_hold_is_refused,
// in their words: `delegate`'s (core/mixins/delegation.py), the
// background helpers' (channels/declared.py `held_agent`), and every
// other site's (core/mixins/channel_ops.py `attach_channel`).
#[tokio::test]
async fn an_invalid_agent_raises() {
    let kit = kit_with(InMemoryStore::default()).await;
    let ghost = channel("nonexistent-agent");

    let refusals = [
        kit.delegate(&room(), &ghost, "do stuff", DelegateOptions::default())
            .await
            .err(),
        kit.setup_task_tools(&ghost).err(),
        kit.attach_channel(&room(), &ghost, AttachChannelOptions::default())
            .await
            .err(),
    ]
    .map(|refused| {
        refused.map(|error| {
            (
                matches!(error, RoomKitError::ChannelNotRegistered { .. }),
                error.to_string(),
            )
        })
    });

    assert_eq!(
        refusals,
        [
            Some((
                true,
                "Agent channel 'nonexistent-agent' not registered".to_owned()
            )),
            Some((
                true,
                "Channel 'nonexistent-agent' is not registered: a strategy names by its id an \
                 agent the kit holds, live or by its declaration"
                    .to_owned()
            )),
            Some((true, "Channel nonexistent-agent not registered".to_owned())),
        ]
    );
    kit.close().await.unwrap();
}

// Python: tests/test_declared_strategies.py::test_an_id_naming_a_transport_is_no_agent
// (channels/declared.py held_agent: the category before the tools).
#[tokio::test]
async fn an_id_naming_a_transport_is_no_agent() {
    let kit = kit_with(InMemoryStore::default()).await;
    let sms = RecordingTransport::new(
        channel("sms"),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(sms).unwrap();

    let refused = [
        kit.setup_task_tools(&channel("sms")).err(),
        kit.setup_background(&channel("sms"), roomkit::SetupBackgroundOptions::default())
            .err(),
    ];

    let refusal = || {
        Some(RoomKitError::Value(
            "Channel 'sms' is not an intelligence channel".to_owned(),
        ))
    };
    assert_eq!(refused, [refusal(), refusal()]);
    kit.close().await.unwrap();
}

/// An agent counting the turns it is asked.
#[derive(Clone, Default)]
struct Counted {
    asked: Arc<Mutex<usize>>,
}

impl roomkit::Channel for Counted {
    fn channel_id(&self) -> ChannelId {
        channel("worker")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn handle_inbound(
        &self,
        _message: roomkit::model::InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, roomkit::ChannelError>> + Send {
        ready(Err("an agent is sent no message".into()))
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn on_event(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        *self.asked.lock().unwrap() += 1;
        ready(Ok(ChannelOutput::empty()))
    }
}

// Python: tests/test_kit_close_doors.py::test_a_task_announced_as_the_kit_closes_ends_cancelled[inline], [background]
// The kit's close lands between the task's announcement, whose observers'
// context is read from the store, and its run: the task ends cancelled
// there, the kit spawning nothing more, and its worker never runs. The
// close waits for that read in flight (RK-12.10.4-031), which returns a
// tenth of a second into it, before the seal: one returning past the seal
// is refused (RMK-2524).
#[tokio::test(start_paused = true)]
async fn a_task_announced_as_the_kit_closes_ends_cancelled() {
    for wait in [true, false] {
        let worker = Counted::default();
        let kit = RoomKit::new(RoomKitOptions::with_store(RoomReadsFail::default()));
        kit.register_channel(worker.clone()).unwrap();
        let create = CreateRoomOptions {
            room_id: Some(room()),
            ..CreateRoomOptions::default()
        };
        kit.create_room(create).await.unwrap();
        let observer = HookOptions {
            execution: HookExecution::Async,
            ..HookOptions::default()
        };
        kit.hook(
            HookTrigger::OnTaskDelegated,
            |_event: RoomEvent, _| ready(()),
            observer,
        )
        .unwrap();
        kit.store().held.store(true, Ordering::SeqCst);
        let options = DelegateOptions {
            wait,
            ..DelegateOptions::default()
        };

        let delegating = {
            let kit = kit.clone();
            tokio::spawn(async move {
                kit.delegate(&room(), &channel("worker"), "Go.", options)
                    .await
            })
        };
        tokio::time::timeout(BOUND, kit.store().entered.notified())
            .await
            .unwrap();
        let reader = kit.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            reader.store().go.notify_one();
        });
        tokio::time::timeout(BOUND, kit.close())
            .await
            .unwrap()
            .unwrap();
        let task = tokio::time::timeout(BOUND, delegating)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert_eq!(
            (
                wait,
                task.result().map(|result| result.status),
                *worker.asked.lock().unwrap()
            ),
            (wait, Some(TaskStatus::Cancelled), 0)
        );
    }
}

/// A runner that never takes a task, keeping the one it is handed.
#[derive(Default)]
struct Keeps {
    handed: Arc<Mutex<Option<DelegatedTask>>>,
    submitted: Arc<Notify>,
}

impl TaskRunner<RoomReadsFail> for Keeps {
    fn submit(
        &self,
        _kit: RoomKit<RoomReadsFail>,
        task: DelegatedTask,
        _options: SubmitOptions,
    ) -> Pin<Box<dyn Future<Output = Result<(), RoomKitError>> + Send>> {
        *self.handed.lock().unwrap() = Some(task);
        self.submitted.notify_one();
        Box::pin(pending())
    }

    fn cancel(&self, _task_id: &str) -> Pin<Box<dyn Future<Output = bool> + Send>> {
        Box::pin(ready(false))
    }

    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(ready(()))
    }
}

// Python: core/mixins/delegation.py delegate, whose caller cut before the
// task ran ends it (_end_cut, shielded), its handle given its cancelled
// result and its completion callback run however the kit's close left its
// store and hooks: a caller cut once the kit's close is over still ends
// the task its runner was handed (RMK-1192, the light review's edge a;
// RMK-1201 point 4).
#[tokio::test]
async fn a_delegation_cut_once_the_kit_closed_still_ends_its_task() {
    let runner = Keeps::default();
    let (handed, submitted) = (Arc::clone(&runner.handed), Arc::clone(&runner.submitted));
    let kit = RoomKit::new(RoomKitOptions {
        task_runner: Some(Arc::new(runner)),
        ..RoomKitOptions::with_store(RoomReadsFail::default())
    });
    kit.register_channel(Counted::default()).unwrap();
    let create = CreateRoomOptions {
        room_id: Some(room()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();

    let ended: Arc<Mutex<Vec<TaskStatus>>> = Arc::default();
    let noted = Arc::clone(&ended);
    let options = DelegateOptions {
        on_complete: Some(Arc::new(move |result: DelegatedTaskResult| {
            noted.lock().unwrap().push(result.status);
            Box::pin(async {})
        })),
        ..DelegateOptions::default()
    };
    let delegating = {
        let kit = kit.clone();
        tokio::spawn(async move {
            kit.delegate(&room(), &channel("worker"), "Go.", options)
                .await
        })
    };
    tokio::time::timeout(BOUND, submitted.notified())
        .await
        .unwrap();
    tokio::time::timeout(BOUND, kit.close())
        .await
        .unwrap()
        .unwrap();
    delegating.abort();
    drop(delegating.await);

    let task = handed.lock().unwrap().clone().unwrap();
    let waited = WaitOptions {
        timeout: Some(BOUND),
    };
    let result = task.wait(waited).await.unwrap();
    assert_eq!(
        (result.status, result.error, ended.lock().unwrap().clone()),
        (
            TaskStatus::Cancelled,
            Some("cancelled".to_owned()),
            vec![TaskStatus::Cancelled]
        )
    );
}

/// An in-memory store recording which of its writes stored each event, by
/// the event's id; its commit of the text `held` names, once, tells
/// `entered`, then waits for `go`.
#[derive(Debug, Default)]
struct RecordsEventWrites {
    store: InMemoryStore,
    writes: Mutex<Vec<(EventId, &'static str)>>,
    held: Mutex<Option<&'static str>>,
    entered: Notify,
    go: Notify,
}

impl RecordsEventWrites {
    fn note(&self, event: &RoomEvent, write: &'static str) {
        self.writes.lock().unwrap().push((event.id.clone(), write));
    }

    /// The writes that stored `event`.
    fn writes_of(&self, event: &RoomEvent) -> Vec<&'static str> {
        let writes = self.writes.lock().unwrap();
        let of_it = writes.iter().filter(|(id, _)| *id == event.id);
        of_it.map(|(_, write)| *write).collect()
    }
}

impl ConversationStore for RecordsEventWrites {
    async fn commit_event(
        &self,
        room_id: &RoomId,
        event: RoomEvent,
        options: store::CommitEventOptions,
    ) -> Result<RoomEvent, StoreError> {
        self.note(&event, "commit_event");
        let holds = {
            let mut held = self.held.lock().unwrap();
            let text = text_of(&event.content);
            held.is_some_and(|held| held == text) && held.take().is_some()
        };
        if holds {
            self.entered.notify_one();
            self.go.notified().await;
        }
        self.store.commit_event(room_id, event, options).await
    }

    async fn add_event(&self, event: RoomEvent) -> Result<RoomEvent, StoreError> {
        self.note(&event, "add_event");
        self.store.add_event(event).await
    }

    async fn add_event_auto_index(
        &self,
        room_id: &RoomId,
        event: RoomEvent,
    ) -> Result<RoomEvent, StoreError> {
        self.note(&event, "add_event_auto_index");
        self.store.add_event_auto_index(room_id, event).await
    }

    forward! {
        create_room(room: Room) -> Room;
        get_room(room_id: &RoomId) -> Option<Room>;
        update_room(room: Room) -> Room;
        delete_room(room_id: &RoomId) -> bool;
        list_rooms(options: store::ListRoomsOptions) -> Vec<Room>;
        find_rooms(options: store::FindRoomsOptions) -> Vec<Room>;
        advance_delivered_index(
            room_id: &RoomId,
            index: u64,
            options: store::AdvanceDeliveredIndexOptions
        ) -> bool;
        add_binding(binding: ChannelBinding) -> ChannelBinding;
        get_binding(room_id: &RoomId, channel_id: &ChannelId) -> Option<ChannelBinding>;
        update_binding(binding: ChannelBinding) -> ChannelBinding;
        remove_binding(room_id: &RoomId, channel_id: &ChannelId) -> bool;
        list_bindings(room_id: &RoomId) -> Vec<ChannelBinding>;
        add_participant(participant: Participant) -> Participant;
        get_participant(room_id: &RoomId, participant_id: &ParticipantId) -> Option<Participant>;
        update_participant(participant: Participant) -> Participant;
        delete_participant(room_id: &RoomId, participant_id: &ParticipantId) -> ();
        list_participants(room_id: &RoomId) -> Vec<Participant>;
        create_identity(identity: Identity) -> Identity;
        get_identity(identity_id: &IdentityId) -> Option<Identity>;
        resolve_identity(
            channel_type: &ChannelType,
            address: &str,
            options: store::ResolveIdentityOptions
        ) -> Option<Identity>;
        link_address(
            identity_id: &IdentityId,
            channel_type: &ChannelType,
            address: &str,
            options: store::LinkAddressOptions
        ) -> ();
        check_idempotency(room_id: &RoomId, key: &str, channel_id: Option<&ChannelId>) -> bool;
        get_event(event_id: &EventId) -> Option<RoomEvent>;
        update_event(event: RoomEvent) -> RoomEvent;
        delete_event(
            room_id: &RoomId,
            event_id: &EventId,
            options: store::DeleteEventOptions
        ) -> Vec<RoomEvent>;
        get_event_count(room_id: &RoomId, options: store::GetEventCountOptions) -> u64;
        list_events(room_id: &RoomId, options: store::ListEventsOptions) -> Vec<RoomEvent>;
        add_task(task: Task) -> Task;
        add_observation(observation: Observation) -> Observation;
        list_tasks(room_id: &RoomId, options: store::ListTasksOptions) -> Vec<Task>;
        list_observations(room_id: &RoomId) -> Vec<Observation>;
        get_task(task_id: &roomkit::model::TaskId) -> Option<Task>;
        update_task(task: Task) -> Task;
        mark_read(room_id: &RoomId, channel_id: &ChannelId, event_id: &EventId) -> ();
        mark_all_read(room_id: &RoomId, channel_id: &ChannelId) -> ();
        get_unread_count(room_id: &RoomId, channel_id: &ChannelId) -> u64;
        list_read_markers(room_id: &RoomId) -> std::collections::BTreeMap<ChannelId, u64>;
        find_latest_room(
            participant_id: &ParticipantId,
            options: store::FindLatestRoomOptions
        ) -> Option<Room>;
        find_room_id_by_channel(
            channel_id: &ChannelId,
            options: store::FindRoomIdByChannelOptions
        ) -> Option<RoomId>;
        get_thread_summaries(
            room_id: &RoomId,
            root_event_ids: &[EventId]
        ) -> std::collections::BTreeMap<EventId, roomkit::model::ThreadSummary>;
    }
}

// Python: tests/tasks/test_runner.py::TestInMemoryTaskRunner::test_events_committed_atomically
// RFC §10.1, §14.3: the task's description and its worker's answer are each
// stored by the one atomic commit, never by `add_event` nor
// `add_event_auto_index`, whose index and counters are not one write.
#[tokio::test]
async fn a_background_task_commits_each_event_of_its_child_room() {
    let kit = kit_with(RecordsEventWrites::default()).await;
    let task = kit
        .delegate(
            &room(),
            &channel("worker"),
            "Find it.",
            DelegateOptions::default(),
        )
        .await
        .unwrap();
    let waited = WaitOptions {
        timeout: Some(BOUND),
    };
    task.wait(waited).await.unwrap();

    let timeline = kit
        .store()
        .list_events(&task.child_room_id, store::ListEventsOptions::default())
        .await
        .unwrap();
    // The room's lifecycle records (RFC §5.1), which a store may hold, are
    // committed too: only the texts are named.
    let texts: Vec<&str> = timeline
        .iter()
        .filter_map(|event| {
            let EventContent::Text(content) = &event.content else {
                return None;
            };
            Some(content.body.as_str())
        })
        .collect();
    let stored_by: BTreeSet<Vec<&str>> = timeline
        .iter()
        .map(|event| kit.store().writes_of(event))
        .collect();
    let every_write: BTreeSet<&str> = kit
        .store()
        .writes
        .lock()
        .unwrap()
        .iter()
        .map(|(_, write)| *write)
        .collect();
    assert_eq!(
        (texts, stored_by, every_write),
        (
            vec!["Find it.", "Found it."],
            BTreeSet::from([vec!["commit_event"]]),
            BTreeSet::from(["commit_event"])
        )
    );
    kit.close().await.unwrap();
}

/// The agent `looker`, whose turn answers with a stream writing text, the
/// start of a call `search` and text again; `closed` says its stream was
/// dropped.
#[derive(Clone, Default)]
struct Looker {
    closed: Arc<AtomicBool>,
}

/// A `Looker`'s response.
struct Looking {
    items: VecDeque<ResponseItem>,
    closed: Arc<AtomicBool>,
}

impl Stream for Looking {
    type Item = Result<ResponseItem, roomkit::ChannelError>;

    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.get_mut().items.pop_front().map(Ok))
    }
}

impl Drop for Looking {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

impl roomkit::Channel for Looker {
    fn channel_id(&self) -> ChannelId {
        channel("looker")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn handle_inbound(
        &self,
        _message: roomkit::model::InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, roomkit::ChannelError>> + Send {
        ready(Err("an agent is sent no message".into()))
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn on_event(
        &self,
        event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        let output = if event.source.channel_id == self.channel_id() {
            ChannelOutput::empty()
        } else {
            let response = Looking {
                items: VecDeque::from([
                    ResponseItem::Text("Looking. ".to_owned()),
                    ResponseItem::ToolCallStart(ToolCallContent::new("search", "t1")),
                    ResponseItem::Text("never read".to_owned()),
                ]),
                closed: Arc::clone(&self.closed),
            };
            current_turn_host()
                .unwrap()
                .respond_with_stream(Box::pin(response))
        };
        ready(Ok(output))
    }
}

// Python: tests/tasks/test_child_room_trace.py::TestAChildTraceCutShort::test_a_delegation_cancelled_mid_write_closes_its_response
// Python: tests/tasks/test_cancelled_delegation.py::test_a_cancel_cut_while_the_worker_unwinds_still_ends_the_task
// A trace write is the Rust task's asynchronous cleanup: cancellation
// waits for it, and dropping the cancel's caller must not cut that cleanup.
#[tokio::test]
async fn a_task_cancelled_while_its_trace_stores_a_row_closes_its_response() {
    for cut_caller in [false, true] {
        cancellation_during_trace_write(cut_caller).await;
    }
}

async fn trace_kit(
    telemetry: &Arc<MockTelemetryProvider>,
    completed: &Arc<Mutex<Vec<String>>>,
) -> RoomKit<RecordsEventWrites> {
    let store = RecordsEventWrites {
        held: Mutex::new(Some("Looking. ")),
        ..RecordsEventWrites::default()
    };
    let mut options = RoomKitOptions::with_store(store);
    options.telemetry = Some(Arc::clone(telemetry).into());
    let kit = kit_configured(options).await;
    let heard = Arc::clone(completed);
    kit.hook(
        HookTrigger::OnTaskCompleted,
        move |event: RoomEvent, _| {
            let status = event.metadata.get("task_status").and_then(|s| s.as_str());
            heard
                .lock()
                .unwrap()
                .push(status.unwrap_or_default().to_owned());
            ready(())
        },
        HookOptions {
            execution: HookExecution::Async,
            ..HookOptions::default()
        },
    )
    .unwrap();
    kit
}

async fn cancellation_during_trace_write(cut_caller: bool) {
    let telemetry = Arc::new(MockTelemetryProvider::default());
    let completed = Arc::new(Mutex::new(Vec::new()));
    let kit = trace_kit(&telemetry, &completed).await;
    let looker = Looker::default();
    kit.register_channel(looker.clone()).unwrap();
    let task = kit
        .delegate(
            &room(),
            &channel("looker"),
            "Find it.",
            DelegateOptions::default(),
        )
        .await
        .unwrap();
    tokio::time::timeout(BOUND, kit.store().entered.notified())
        .await
        .unwrap();

    cancel_during_trace_write(&kit, &task, cut_caller).await;
    let result = task
        .wait(WaitOptions {
            timeout: Some(BOUND),
        })
        .await
        .unwrap();
    tokio::time::timeout(BOUND, idle(&kit)).await.unwrap();

    assert_eq!(result.status, TaskStatus::Cancelled);
    assert_eq!(result.output, None);
    assert_eq!(result.error.as_deref(), Some("cancelled"));
    assert_eq!(
        completed.lock().unwrap().clone(),
        vec!["cancelled".to_owned()]
    );
    assert_cancelled_trace(&kit, &task, &looker, &telemetry).await;
    kit.close().await.unwrap();
    assert_eq!(
        completed.lock().unwrap().clone(),
        vec!["cancelled".to_owned()]
    );
    assert_eq!(telemetry.get_spans(SpanKind::Delegation).len(), 1);
}

async fn cancel_during_trace_write(
    kit: &RoomKit<RecordsEventWrites>,
    task: &DelegatedTask,
    cut_caller: bool,
) {
    if cut_caller {
        let runner = kit.task_runner();
        let mut cancelling = runner.cancel(&task.id);
        // Poll the real runner cancel through its first wait: it has taken
        // the end and cut the work, which is still draining its trace write.
        poll_fn(|cx| {
            assert!(cancelling.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(task.result().is_none());
        drop(cancelling);
        kit.store().go.notify_one();
    } else {
        let cancelling = {
            let (kit, task_id) = (kit.clone(), task.id.clone());
            tokio::spawn(async move {
                kit.cancel_task(&task_id, CancelTaskOptions::default())
                    .await
            })
        };
        tokio::task::yield_now().await;
        kit.store().go.notify_one();
        assert!(
            tokio::time::timeout(BOUND, cancelling)
                .await
                .unwrap()
                .unwrap()
        );
    }
}

async fn assert_cancelled_trace(
    kit: &RoomKit<RecordsEventWrites>,
    task: &DelegatedTask,
    looker: &Looker,
    telemetry: &MockTelemetryProvider,
) {
    let rows: Vec<EventType> = kit
        .store()
        .list_events(&task.child_room_id, store::ListEventsOptions::default())
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.source.channel_id == channel("looker"))
        .map(|event| event.r#type)
        .collect();
    assert_eq!(
        (looker.closed.load(Ordering::SeqCst), rows),
        (
            true,
            vec![
                EventType::Message,
                EventType::ToolCallStart,
                EventType::ToolCallEnd
            ]
        )
    );
    let spans = telemetry.get_spans(SpanKind::Delegation);
    assert_eq!(spans.len(), 1);
    let span = spans.first().unwrap();
    assert_eq!(
        (span.name.as_str(), span.status.as_str()),
        ("delegation.background", "cancelled")
    );
    assert!(
        !telemetry
            .get_active_spans()
            .iter()
            .any(|span| span.kind == SpanKind::Delegation)
    );
}

/// A delivery strategy that records whether each delivery it is given is an
/// instruction, and sends it.
#[derive(Default)]
struct RecordsInstructions {
    given: Mutex<Vec<bool>>,
}

impl DeliveryStrategy for RecordsInstructions {
    fn deliver(
        &self,
        ctx: DeliveryContext,
    ) -> Pin<Box<dyn Future<Output = Result<Option<DeliveryOutcome>, RoomKitError>> + Send + '_>>
    {
        Box::pin(async move {
            self.given.lock().unwrap().push(ctx.instruction);
            Ok(Some(DeliveryOutcome::new(DeliveryOutcomeStatus::Sent)))
        })
    }
}

/// A background task whose worker answers `reply`, notifying an agent of
/// its room through the kit's strategy: how the task ended, and what the
/// strategy was asked to deliver, by each delivery's `instruction` flag.
async fn handed_back(reply: &'static str) -> (TaskStatus, Vec<bool>) {
    let strategy = Arc::new(RecordsInstructions::default());
    let shared: Arc<dyn DeliveryStrategy> = Arc::<RecordsInstructions>::clone(&strategy);
    let kit = RoomKit::new(RoomKitOptions {
        delivery_strategy: Some(shared),
        ..RoomKitOptions::default()
    });
    let text = RecordingTransport::new(
        channel("text"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(text).unwrap();
    for (id, reply) in [("assistant", "ok"), ("worker", reply)] {
        let agent = EchoAgent::new(channel(id), reply, EchoAgentOptions::default());
        kit.register_channel(agent).unwrap();
    }
    let create = CreateRoomOptions {
        room_id: Some(room()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room(), &channel("text"), AttachChannelOptions::default())
        .await
        .unwrap();
    let as_agent = AttachChannelOptions {
        category: Some(ChannelCategory::Intelligence),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room(), &channel("assistant"), as_agent)
        .await
        .unwrap();
    let delegation = DelegateOptions {
        notify: Some(channel("assistant")),
        ..DelegateOptions::default()
    };
    let task = kit
        .delegate(&room(), &channel("worker"), "task", delegation)
        .await
        .unwrap();
    let result = task
        .wait(WaitOptions {
            timeout: Some(BOUND),
        })
        .await
        .unwrap();
    idle(&kit).await;
    kit.close().await.unwrap();
    let given = strategy.given.lock().unwrap().clone();
    (result.status, given)
}

// Python: tests/tasks/test_delegation_result_delivery.py::test_the_kit_s_delivery_strategy_carries_the_result
// RFC §23.3 step 8: a background task's result is handed back through
// `deliver()`, as an instruction, by the kit's strategy.
#[tokio::test]
async fn the_kit_s_strategy_hands_a_task_s_result_back_as_an_instruction() {
    assert_eq!(
        handed_back("Findings.").await,
        (TaskStatus::Completed, vec![true])
    );
}

// Python: tests/tasks/test_delegation_result_delivery.py::test_a_completed_task_with_nothing_to_say_is_not_handed_back
// RFC §23.3 step 8: a worker that answers only blanks completes its task
// with nothing to say, so nothing is handed back, as a posted result posts
// nothing.
#[tokio::test]
async fn a_completed_task_with_nothing_to_say_is_not_handed_back() {
    assert_eq!(handed_back(" \n\t ").await, (TaskStatus::Completed, vec![]));
}

/// A subscriber that keeps the message of every event logged while it is
/// the thread's default.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Logs {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Message<'a>(&'a mut String);
        impl tracing::field::Visit for Message<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    *self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = String::new();
        event.record(&mut Message(&mut message));
        self.0.lock().unwrap().push(message);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

// Python: tests/tasks/test_delegation_result_delivery.py::test_a_room_without_transport_leaves_the_result_to_the_hook
// Its log, which a scenario cannot assert; what it observes is the scenario
// tasks/a-hand-back-in-a-room-with-no-transport-reaches-no-agent.
#[tokio::test]
async fn a_hand_back_that_reaches_nobody_is_logged_with_its_status_and_reason() {
    let logs = Logs::default();
    let _logging = tracing::subscriber::set_default(logs.clone());
    let kit = kit_with(InMemoryStore::default()).await;
    let assistant = EchoAgent::new(channel("assistant"), "ok", EchoAgentOptions::default());
    kit.register_channel(assistant).unwrap();
    let as_agent = AttachChannelOptions {
        category: Some(ChannelCategory::Intelligence),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room(), &channel("assistant"), as_agent)
        .await
        .unwrap();
    let options = DelegateOptions {
        notify: Some(channel("assistant")),
        ..DelegateOptions::default()
    };

    let task = kit
        .delegate(&room(), &channel("worker"), "task", options)
        .await
        .unwrap();
    let waited = WaitOptions {
        timeout: Some(BOUND),
    };
    task.wait(waited).await.unwrap();
    idle(&kit).await;

    let told = "Result for assistant in room r not delivered: unavailable (no_transport)";
    let logged = logs.0.lock().unwrap().iter().any(|line| line == told);
    assert!(logged, "{:?}", logs.0.lock().unwrap());
    kit.close().await.unwrap();
}

/// An agent `worker` whose output says it did not answer, though it holds
/// a reply and a record naming its end, `ended`.
struct Unanswering {
    ended: &'static str,
}

impl roomkit::Channel for Unanswering {
    fn channel_id(&self) -> ChannelId {
        channel("worker")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn handle_inbound(
        &self,
        _message: roomkit::model::InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, roomkit::ChannelError>> + Send {
        ready(Err("an agent is sent no message".into()))
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn on_event(
        &self,
        event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        let source = roomkit::model::EventSource {
            direction: roomkit::model::EventDirection::Outbound,
            ..roomkit::model::EventSource::new(channel("worker"), ChannelType::AI)
        };
        let reply = RoomEvent::new(
            event.room_id.clone(),
            source,
            roomkit::model::TextContent::new("Found it."),
        );
        let output = ChannelOutput {
            responded: false,
            response_events: vec![reply],
            ..ChannelOutput::empty()
        };
        output
            .response_metadata
            .insert("loop_end_reason".to_owned(), serde_json::json!(self.ended));
        ready(Ok(output))
    }
}

// Python: core/mixins/_child_execution.py _buffered_outcome: an output that
// did not answer keeps nothing, its reply unstored and its end not the
// task's, and the task, with no answer, fails with no error; its record
// still names its turn under `turns` (core/event_router.py
// responder_turn_entries, RFC §23.3 step 6).
#[tokio::test]
async fn a_worker_that_did_not_answer_fails_its_task_with_nothing_kept() {
    for ended in ["completed", "max_rounds"] {
        let kit = RoomKit::new(RoomKitOptions::default());
        kit.register_channel(Unanswering { ended }).unwrap();
        let create = CreateRoomOptions {
            room_id: Some(room()),
            ..CreateRoomOptions::default()
        };
        kit.create_room(create).await.unwrap();
        let options = DelegateOptions {
            wait: true,
            ..DelegateOptions::default()
        };

        let task = kit
            .delegate(&room(), &channel("worker"), "Find it.", options)
            .await
            .unwrap();

        let result = task.result().unwrap();
        assert_eq!(
            (
                result.status,
                result.output,
                result.error,
                result.metadata.get("turns").cloned()
            ),
            (
                TaskStatus::Failed,
                None,
                None,
                Some(serde_json::json!({"worker": {"loop_end_reason": ended}}))
            )
        );
        kit.close().await.unwrap();
    }
}
