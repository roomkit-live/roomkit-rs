//! One run of one scenario: the kit, what the run records of it, and the
//! calls the steps and the scripted actions make into it, their references
//! resolved (roomkit-specs `conformance/README.md`, "Steps", "Calls").

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use roomkit::model::{ChannelBinding, ChannelId, EventId, RoomContext, RoomEvent, RoomId};
use roomkit::testing::EventTap;
use roomkit::{ConversationStore, FrameworkEvent};
use roomkit_ai::testing::ScriptedProvider;
use serde_json::{Map, Value, json};
use tokio::task::JoinHandle;

use crate::calls;
use crate::harness::literal_rooms;
use crate::normalize::{Observed, is_lifecycle_record};
use crate::scripted::{GATE_BOUND, Gates};

/// A call that has not returned by then fails the scenario instead of
/// hanging it; so does a kit that does not go idle.
const CALL_BOUND: Duration = Duration::from_secs(10);

/// The framework events of the RFC §26.1 table, and Processing timeout's
/// (RFC §8.2).
const LEVEL_0_EVENTS: [&str; 30] = [
    "channel_connected",
    "channel_disconnected",
    "source_attached",
    "source_connected",
    "source_disconnected",
    "source_detached",
    "source_error",
    "source_exhausted",
    "source_decision_failed",
    "room_created",
    "room_paused",
    "room_closed",
    "room_archived",
    "room_refused_event",
    "channel_registered",
    "channel_unregistered",
    "room_channel_attached",
    "room_channel_detached",
    "event_processed",
    "event_blocked",
    "delivery_succeeded",
    "delivery_failed",
    "broadcast_partial_failure",
    "chain_depth_exceeded",
    "hook_error",
    "hook_timeout",
    "session_started",
    "process_timeout",
    // Identity resolution's (Level 1, RFC §8.2).
    "identity_resolved",
    "identity_timeout",
];

/// The framework events of a channel's circuit breaker (RFC §8.2, §13.1),
/// which name no room.
const BREAKER_EVENTS: [&str; 2] = ["circuit_breaker_opened", "circuit_breaker_closed"];

/// The framework events of a voice session (RFC §8.2, Level 3), recorded
/// apart, under `media_events`.
const MEDIA_EVENTS: [&str; 14] = [
    "video_session_started",
    "video_session_ended",
    "video_vision_result",
    "conference_started",
    "conference_ended",
    "conference_bot_grants_changed",
    "conference_participant_joined",
    "conference_participant_left",
    "voice_session_started",
    "voice_session_ended",
    "voice_session_ready",
    "recording_started",
    "recording_stopped",
    "stt_error",
];
const VOICE_EVENTS: [&str; 1] = ["tts_error"];

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Where a scripted action runs: the room in its context, and the event it
/// runs for, which `$room` and `$event` name.
#[derive(Clone, Debug, Default)]
pub(crate) struct Scope {
    room: Option<String>,
    event: Option<String>,
    /// The human-input request a hook on `on_user_input_required` was
    /// handed, which `$request` names.
    request: Option<String>,
}

impl Scope {
    pub(crate) fn in_room(room: &str) -> Self {
        Self {
            room: Some(room.to_owned()),
            event: None,
            request: None,
        }
    }

    pub(crate) fn with_event(room: &str, event: &str) -> Self {
        Self {
            room: Some(room.to_owned()),
            event: Some(event.to_owned()),
            request: None,
        }
    }

    pub(crate) fn with_request(room: &str, request: &str) -> Self {
        Self {
            room: Some(room.to_owned()),
            event: None,
            request: Some(request.to_owned()),
        }
    }
}

/// A check of an outcome against its expectation, made once the run is over.
pub(crate) struct Check {
    pub(crate) path: String,
    pub(crate) expect: Option<Value>,
    pub(crate) outcome: Value,
}

/// Lifecycle operations offered by the distributed executor fixture of this pass.
pub(crate) struct OwnerConnection {
    pub(crate) turns: roomkit::turns::TurnBackendHandle,
    pub(crate) realtime: Option<Arc<dyn roomkit::realtime::RealtimeBackend>>,
}

pub(crate) trait WorkerControl: Send + Sync {
    fn publication_taken<'a>(
        &'a self,
        worker: &'a str,
    ) -> BoxFuture<'a, Result<(), roomkit::RoomKitError>>;
    fn close_process_workers<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<(), roomkit::RoomKitError>>;
    fn connection(
        &self,
        name: &str,
        restart: bool,
    ) -> Result<OwnerConnection, roomkit::RoomKitError>;
    fn fault(
        &self,
        operation: &str,
        enabled: bool,
        gate: Option<String>,
    ) -> Result<(), roomkit::RoomKitError>;
    fn start_all(&self) -> BoxFuture<'_, Result<(), roomkit::RoomKitError>>;
    /// Reserves `executor` for the kit's turns, named in `process` when one
    /// is given, or none again.
    fn reserve(
        &self,
        executor: Option<&str>,
        process: Option<&str>,
    ) -> Result<(), roomkit::RoomKitError>;
    fn change<'a>(
        &'a self,
        operation: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<(), roomkit::RoomKitError>>;
}

/// One run of one scenario.
pub(crate) struct Run {
    kit: crate::Kit,
    /// The virtual clock the kit's breakers and retries read, when the
    /// scenario sets `setup.virtual_clock` (`crate::clock`).
    pub(crate) clock: Option<Arc<crate::clock::VirtualClock>>,
    pub(crate) workers: Option<Arc<dyn WorkerControl>>,
    /// Which actual executor handled a scripted turn, including after its channel was rebuilt.
    pub(crate) telemetry: Mutex<BTreeMap<String, Arc<roomkit::telemetry::MockTelemetryProvider>>>,
    pub(crate) source_callbacks: Mutex<HashMap<String, roomkit::sources::EmitCallback>>,
    pub(crate) capture: crate::capture::Sources,
    /// The audio focuses the steps build (README, "Scripted audio focus").
    pub(crate) focus: crate::audio_focus::Focuses,
    pub(crate) videos: Mutex<HashMap<ChannelId, crate::video::Fixture>>,
    pub(crate) has_conference: bool,
    pub(crate) conferences: Mutex<HashMap<ChannelId, crate::conference::Fixture>>,
    pub(crate) room_recordings: crate::room_recording::Fixtures,
    pub(crate) websockets: Mutex<BTreeMap<String, roomkit::WebSocketChannel>>,
    pub(crate) recording_channels: crate::voice_recording::Channels,
    pub(crate) voice_channels: Mutex<crate::realtime_session::Channels>,
    pub(crate) captured_errors: Mutex<HashMap<String, roomkit::RoomKitError>>,
    pub(crate) turn_workers: Mutex<HashMap<String, String>>,
    /// Each executor turn's record, by the turn's id: its executor and its
    /// place among that executor's records, whose `tools` gathers the calls
    /// its host tool handler is handed (README, `executors`).
    executor_turns: Mutex<HashMap<String, (String, usize)>>,
    /// The human-input handler the runner holds per channel id (README,
    /// `human_input.create`), made at the first call naming it.
    human_inputs: Mutex<HashMap<String, roomkit::human_input::HumanInputHandler>>,
    /// The other processes of `setup.processes`, by id, in setup order
    /// (README, `processes`).
    processes: Mutex<Vec<(String, crate::Kit)>>,
    /// The kits a `close` call closed, by the `kit` it named ("" for the
    /// run's own).
    closed: Mutex<BTreeSet<String>>,
    /// What each discussion's `done` answers, by its strategy's id.
    discussion_done: Mutex<HashMap<String, bool>>,
    /// The kit's store, shared: what a router of the run's own is built over.
    store: Arc<crate::Store>,
    /// A connection the scenario never closes, used only to observe persisted state.
    observer_store: Arc<crate::Store>,
    /// The labels whose outcomes the scenario's `expect.actions` checks.
    asserted_actions: BTreeSet<String>,
    pub(crate) gates: Gates,
    pub(crate) recording: AtomicBool,
    /// Set once the run's own teardown closes its kits: a publication then
    /// holds at no `publish_gate` (README, `kit.realtime`).
    pub(crate) torn_down: AtomicBool,
    pub(crate) observed: Mutex<Observed>,
    labels: Mutex<HashMap<String, Option<String>>>,
    pub(crate) checks: Mutex<Vec<Check>>,
    pub(crate) problems: Mutex<Vec<String>>,
    /// The framework events of `LEVEL_0_EVENTS` the kit emitted, and how
    /// many of them were read.
    events: EventTap,
    events_read: Mutex<usize>,
    pub(crate) background: Mutex<HashMap<String, JoinHandle<Value>>>,
    /// The tasks `delegate` returned, by their id.
    pub(crate) tasks: Mutex<HashMap<String, roomkit::tasks::DelegatedTask>>,
    /// The completion handles of deferred calls, by their call's label.
    pub(crate) handles: Mutex<HashMap<String, roomkit::DeliveryHandle>>,
    /// The work scripted turns left for after them (`after_turn`).
    after_turn: Mutex<Vec<JoinHandle<()>>>,
    /// The tasks reactions started and did not wait for (`spawn`).
    spawned: Mutex<Vec<JoinHandle<()>>>,
    /// The scripted agents' models, by channel.
    pub(crate) models: Mutex<BTreeMap<String, ScriptedProvider>>,
    pub(crate) direct_channels:
        Mutex<BTreeMap<String, Arc<dyn crate::agents::direct_prompt::Prompt>>>,
    pub(crate) host_tool_readers: Mutex<BTreeMap<String, crate::extra_tools::Reader>>,
    /// Each scripted agent's own steer, below the kit (README,
    /// `channel.steer`).
    pub(crate) steerers: Mutex<BTreeMap<String, crate::below_kit::Steerer>>,
    /// What each registered channel says serves it, read as it was
    /// registered (README, `channel.provider`).
    pub(crate) channel_providers: Mutex<BTreeMap<String, Value>>,
    /// What each registered channel declared, by its id (README, Calls,
    /// `channel.read`).
    pub(crate) channel_reads: Mutex<BTreeMap<String, Value>>,
    /// What a channel being registered declared, until its registration
    /// is done.
    pub(crate) pending_reads: Mutex<BTreeMap<String, Value>>,
    /// The mock provider of each platform channel, by its id (README,
    /// `platform`, `provider_sends`).
    pub(crate) platform_mocks: Mutex<BTreeMap<String, Vec<crate::platform::Mock>>>,
    pub(crate) model_methods: Mutex<BTreeMap<String, crate::agents::GenerationMethods>>,
    /// Whether each scripted model was closed, by its name, shared by the
    /// copies of a model as its script is (README: `model.fails_once_closed`).
    pub(crate) model_closed: Mutex<BTreeMap<String, Arc<AtomicBool>>>,
    /// What each scripted ACP agent received, by its channel.
    pub(crate) acp_channels:
        Mutex<BTreeMap<String, roomkit_acp::AcpChannel<crate::acp_agents::ScriptedTransport>>>,
    pub(crate) acp_wires: Mutex<BTreeMap<String, crate::acp_agents::Wire>>,
    pub(crate) acp_handlers: Mutex<BTreeMap<String, crate::acp_agents::Wire>>,
    pub(crate) external_handlers: Mutex<BTreeMap<String, crate::acp_agents::Wire>>,
    pub(crate) acp_mcp_requests: Mutex<BTreeMap<String, crate::acp_agents::Wire>>,
    pub(crate) acp_context_requests: Mutex<BTreeMap<String, crate::acp_agents::Wire>>,
    pub(crate) acp_pipes: Mutex<BTreeMap<String, Arc<crate::acp_agents::AgentPipe>>>,
    /// The core's chat dialect of a model that states its options, by the
    /// model's name (README, `model.chat_dialect`).
    pub(crate) chat_dialects: Mutex<BTreeMap<String, roomkit_ai::ChatDialect>>,
    /// The in-memory delivery backend the kit was built with, whose queue
    /// and worker the idle wait waits for (README, "Setup").
    pub(crate) backend: Mutex<Option<crate::redelivering_queue::Queue>>,
    /// The scenario's scripted strategies, by id (README, "Setup").
    pub(crate) strategies: Mutex<HashMap<String, crate::strategy_calls::Strategy>>,
    /// What `agent.build_identity_block` reads of each scripted agent with
    /// an identity, by its channel id.
    pub(crate) identity_blocks: Mutex<BTreeMap<String, crate::agents::IdentityBlock>>,
    /// The status bus subscribers the steps subscribed, by name (README:
    /// `status.subscribe`).
    pub(crate) status_callbacks: Mutex<HashMap<String, roomkit::orchestration::StatusCallback>>,
    /// The handoff handlers the run built, by the name its calls give them.
    pub(crate) handoff_handlers: Mutex<HashMap<String, roomkit::HandoffHandler<crate::Store>>>,
    pub(crate) delegate_handlers:
        Mutex<HashMap<String, roomkit::tasks::DelegateHandler<crate::Store>>>,
    /// The cache each `delegate_handler` made with one keeps (README,
    /// `task_cache.put`).
    pub(crate) delegate_caches: Mutex<HashMap<String, roomkit::tasks::CompletedTaskCache>>,
    /// The run's tool and session auditors (README, "Setup").
    pub(crate) auditors: crate::audits::Auditors,
    /// The directories of the scripted agents' skills.
    pub(crate) skills: crate::skills::SkillDirectories,
    pub(crate) sandboxes: crate::sandbox::Sandboxes,
    /// The scripted agents' MCP servers (README, "Scripted agents").
    pub(crate) mcp: crate::mcp_servers::McpServers,
    /// The reports of the run's fixture processes (README, `processes`).
    pub(crate) fixtures: crate::processes::ProcessReports,
    /// The report of each ACP channel's fixture agent, by channel
    /// (README, `acp.process`).
    pub(crate) acp_process_reports: Mutex<BTreeMap<String, std::path::PathBuf>>,
}

impl Run {
    /// What the discussion of the strategy `id`'s `done` answers now.
    pub(crate) fn discussion_done(&self, id: &str) -> bool {
        lock(&self.discussion_done)
            .get(id)
            .copied()
            .unwrap_or(false)
    }

    /// What the discussion of the strategy `id`'s `done` answers from now on.
    pub(crate) fn set_discussion_done(&self, id: String, holds: bool) {
        lock(&self.discussion_done).insert(id, holds);
    }

    /// A run of `scenario` on `kit`, recording nothing yet.
    pub(crate) fn new(
        kit: crate::Kit,
        store: Arc<crate::Store>,
        observer_store: Arc<crate::Store>,
        scenario: &Value,
    ) -> Self {
        let tapped: Vec<&str> = LEVEL_0_EVENTS
            .iter()
            .chain(&crate::task_calls::LEVEL_2_EVENTS)
            .chain(&crate::input_calls::INPUT_EVENTS)
            .chain(&crate::verification_calls::VERIFICATION_EVENTS)
            .chain(&crate::ai_hooks::AI_EVENTS)
            .chain(&crate::locks::LOCK_EVENTS)
            .chain(&BREAKER_EVENTS)
            .chain(&MEDIA_EVENTS)
            .chain(&VOICE_EVENTS)
            .copied()
            .collect();
        let events = EventTap::on(&kit, &tapped);
        let asserted_actions = scenario["expect"]["actions"]
            .as_object()
            .map(|actions| actions.keys().cloned().collect())
            .unwrap_or_default();
        Self {
            kit,
            clock: None,
            processes: Mutex::default(),
            closed: Mutex::default(),
            store,
            observer_store,
            asserted_actions,
            gates: Gates::default(),
            recording: AtomicBool::new(false),
            torn_down: AtomicBool::new(false),
            observed: Mutex::new(Observed {
                literal_rooms: literal_rooms(scenario),
                ..Observed::default()
            }),
            labels: Mutex::default(),
            checks: Mutex::default(),
            problems: Mutex::default(),
            events,
            events_read: Mutex::new(0),
            discussion_done: Mutex::default(),
            background: Mutex::default(),
            tasks: Mutex::default(),
            handles: Mutex::default(),
            after_turn: Mutex::default(),
            spawned: Mutex::default(),
            models: Mutex::default(),
            direct_channels: Mutex::default(),
            host_tool_readers: Mutex::default(),
            steerers: Mutex::default(),
            channel_providers: Mutex::default(),
            channel_reads: Mutex::default(),
            pending_reads: Mutex::default(),
            platform_mocks: Mutex::default(),
            model_methods: Mutex::default(),
            model_closed: Mutex::default(),
            acp_channels: Mutex::default(),
            acp_wires: Mutex::default(),
            acp_mcp_requests: Mutex::default(),
            acp_context_requests: Mutex::default(),
            acp_handlers: Mutex::default(),
            external_handlers: Mutex::default(),
            acp_pipes: Mutex::default(),
            chat_dialects: Mutex::default(),
            backend: Mutex::default(),
            workers: None,
            telemetry: Mutex::default(),
            source_callbacks: Mutex::default(),
            capture: crate::capture::Sources::default(),
            focus: crate::audio_focus::Focuses::default(),
            voice_channels: Mutex::default(),
            has_conference: scenario["steps"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|s| s["call"] == "conference.open"),
            videos: Mutex::default(),
            conferences: Mutex::default(),
            room_recordings: crate::room_recording::Fixtures::default(),
            websockets: Mutex::default(),
            recording_channels: Mutex::default(),
            captured_errors: Mutex::default(),
            turn_workers: Mutex::default(),
            executor_turns: Mutex::default(),
            human_inputs: Mutex::default(),
            strategies: Mutex::default(),
            identity_blocks: Mutex::default(),
            status_callbacks: Mutex::default(),
            handoff_handlers: Mutex::default(),
            delegate_handlers: Mutex::default(),
            delegate_caches: Mutex::default(),
            auditors: crate::audits::Auditors::default(),
            skills: crate::skills::SkillDirectories::default(),
            sandboxes: crate::sandbox::Sandboxes::default(),
            mcp: crate::mcp_servers::McpServers::default(),
            fixtures: crate::processes::ProcessReports::default(),
            acp_process_reports: Mutex::default(),
        }
    }

    pub(crate) fn kit(&self) -> &crate::Kit {
        &self.kit
    }

    /// The human-input handler the runner holds for `channel_id`, made at
    /// the first call naming it (README, `human_input.create`).
    pub(crate) fn human_input(&self, channel_id: &str) -> roomkit::human_input::HumanInputHandler {
        lock(&self.human_inputs)
            .entry(channel_id.to_owned())
            .or_insert_with(|| {
                roomkit::human_input::HumanInputHandler::new(
                    roomkit::human_input::HumanInputHandlerOptions::default(),
                )
            })
            .clone()
    }

    /// A human-input request the run shows: the next `$p<n>` when it is new.
    pub(crate) fn show_request(&self, pending_id: &str) {
        saw_request(&mut lock(&self.observed), pending_id);
    }

    /// Keeps the executor `worker`'s record at `at`, the turn `turn_id`'s,
    /// to gather the calls its host tool handler is handed.
    pub(crate) fn keep_executor_turn(&self, turn_id: String, worker: String, at: usize) {
        lock(&self.executor_turns).insert(turn_id, (worker, at));
    }

    /// Notes the call of `tool` the host tool handler of the turn `turn_id`
    /// was handed, in that turn's executor record (README, `executors`).
    pub(crate) fn note_executor_tool(&self, turn_id: &str, tool: &str) {
        let Some((worker, at)) = lock(&self.executor_turns).get(turn_id).cloned() else {
            return;
        };
        let mut observed = lock(&self.observed);
        let tools = observed
            .executors
            .get_mut(&worker)
            .and_then(|records| records.get_mut(at))
            .and_then(|record| record.get_mut("tools"))
            .and_then(Value::as_array_mut);
        if let Some(tools) = tools {
            tools.push(Value::String(tool.to_owned()));
        }
    }

    /// `kit`, another process serving the rooms, known as `id` from now on.
    pub(crate) fn add_process(&self, id: String, kit: crate::Kit) {
        lock(&self.closed).remove(&id);
        let mut processes = lock(&self.processes);
        if let Some((_, previous)) = processes.iter_mut().find(|(name, _)| *name == id) {
            *previous = kit;
        } else {
            processes.push((id, kit));
        }
    }

    /// The kit a call's `kit` names: a process of the setup, the run's own
    /// kit when it names none (README, `processes`).
    pub(crate) fn kit_of(&self, spec: &Value) -> Result<crate::Kit, calls::Unreadable> {
        let Some(name) = spec.get("kit") else {
            return Ok(self.kit.clone());
        };
        let call = spec["call"].as_str().unwrap_or_default();
        if !KIT_CALLS.contains(&call) && crate::realtime_session::arguments(call).is_none() {
            return Err(format!("{call} takes no kit"));
        }
        let name = name.as_str().ok_or("kit: not a process's id")?;
        self.process_kit(Some(name))
    }

    pub(crate) fn process_kit(
        &self,
        process: Option<&str>,
    ) -> Result<crate::Kit, calls::Unreadable> {
        let Some(name) = process else {
            return Ok(self.kit.clone());
        };
        lock(&self.processes)
            .iter()
            .find(|(id, _)| id == name)
            .map(|(_, kit)| kit.clone())
            .ok_or_else(|| format!("no process {name:?} in setup.processes"))
    }

    /// Resolve a scenario's session alias even after its channel or process has closed.
    pub(crate) fn realtime_session_id(&self, name: String) -> String {
        lock(&self.observed)
            .realtime_sessions
            .iter()
            .find(|(_, alias)| **alias == name)
            .map(|(id, _)| id.clone())
            .unwrap_or(name)
    }

    pub(crate) fn process_is_closed(&self, name: &str) -> bool {
        lock(&self.closed).contains(name)
    }

    /// The kit a call's `kit` names was closed: no wait, no close of it
    /// again.
    pub(crate) fn closed(&self, spec: &Value) {
        let name = spec["kit"].as_str().unwrap_or_default().to_owned();
        lock(&self.closed).insert(name);
    }

    /// The kits no `close` call closed, the run's own first.
    pub(crate) fn open_kits(&self) -> Vec<crate::Kit> {
        let closed = lock(&self.closed).clone();
        let own = (!closed.contains("")).then(|| self.kit.clone());
        own.into_iter()
            .chain(
                lock(&self.processes)
                    .iter()
                    .filter(|(id, _)| !closed.contains(id))
                    .map(|(_, kit)| kit.clone()),
            )
            .collect()
    }

    /// The kit the run reads the store through: its own while open, else
    /// the first process still open.
    pub(crate) fn reader(&self) -> crate::Kit {
        self.open_kits()
            .into_iter()
            .next()
            .unwrap_or_else(|| self.kit.clone())
    }

    pub(crate) fn store(&self) -> Arc<crate::Store> {
        Arc::clone(&self.store)
    }

    pub(crate) fn observer_store(&self) -> Arc<crate::Store> {
        Arc::clone(&self.observer_store)
    }

    /// Labels `value` as `label`, beside the labels the calls' `as` name:
    /// a verification request's secret.
    pub(crate) fn label(&self, label: String, value: String) {
        lock(&self.labels).insert(label, Some(value));
    }

    /// `value` with each `$<label>` a call's `as` named read as what it
    /// names: a scripted model's call arguments, as the model writes the
    /// call (README, "Scripted agents").
    pub(crate) fn labelled(&self, value: Value) -> Value {
        match value {
            Value::Object(object) => Value::Object(
                object
                    .into_iter()
                    .map(|(key, item)| (key, self.labelled(item)))
                    .collect(),
            ),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|item| self.labelled(item)).collect())
            }
            Value::String(text) => {
                let named = text
                    .strip_prefix('$')
                    .and_then(|label| lock(&self.labels).get(label).cloned().flatten());
                Value::String(named.unwrap_or(text))
            }
            scalar @ (Value::Null | Value::Bool(_) | Value::Number(_)) => scalar,
        }
    }

    pub(crate) fn track_source_emits(&self, work: JoinHandle<()>) {
        lock(&self.spawned).push(work);
    }

    pub(crate) fn problem(&self, problem: String) {
        lock(&self.problems).push(problem);
    }

    /// The context a scripted channel's `parse`, `deliver` or `on_event`
    /// (`call`) was handed (README, `contexts`): its events, the ids alone
    /// and whole, lifecycle records left out, its room, its bindings and
    /// its participants.
    pub(crate) fn record_context(&self, call: &str, context: &RoomContext, channel_id: &ChannelId) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let events = context_events(context);
        let recent: Vec<Value> = events.iter().map(|event| event["id"].clone()).collect();
        lock(&self.observed)
            .contexts
            .entry(context.room.id.to_string())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(json!({
                "call": call,
                "recent_events": recent,
                "events": events,
                "room": context.room,
                "bindings": context.bindings,
                "participants": context.participants,
            }));
    }

    pub(crate) fn record(&self, kind: &str, event: &RoomEvent, channel_id: &ChannelId) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let mut observed = lock(&self.observed);
        let per_kind = if kind == "turns" {
            &mut observed.turns
        } else {
            &mut observed.deliveries
        };
        per_kind
            .entry(event.room_id.to_string())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(serde_json::to_value(event).unwrap_or_default());
    }

    /// A turn the scripted dispatch policy of the strategy `strategy` was
    /// handed.
    pub(crate) fn record_dispatch_turn(&self, strategy: &str, turn: Value) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .dispatch_turns
            .entry(strategy.to_owned())
            .or_default()
            .push(turn);
    }

    /// One event a scripted memory of `channel_id` was handed in `room_id`.
    pub(crate) fn record_ingested(
        &self,
        room_id: &RoomId,
        event: &RoomEvent,
        channel_id: &ChannelId,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .ingested
            .entry(room_id.to_string())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(serde_json::to_value(event).unwrap_or_default());
    }

    /// What `current_turn_footprint()` returned as a scripted memory of
    /// `channel_id` read `room_id` (README: `footprints`).
    pub(crate) fn record_footprint(&self, room_id: &RoomId, channel_id: &ChannelId, item: Value) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .footprints
            .entry(room_id.to_string())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(item);
    }

    /// One entry the status bus handed the subscriber `name`, or none to
    /// make it known (README: `status_subscribers`).
    pub(crate) fn record_status_subscriber(&self, name: &str, entry: Option<Value>) {
        let mut observed = lock(&self.observed);
        let read = observed
            .status_subscribers
            .entry(name.to_owned())
            .or_default();
        read.extend(entry);
    }

    /// One call a router rule's scripted predicate `name` was handed
    /// (README: `custom_conditions`).
    pub(crate) fn record_custom_condition(&self, name: &str, call: Value) {
        lock(&self.observed)
            .custom_conditions
            .entry(name.to_owned())
            .or_default()
            .push(call);
    }

    /// One compaction between two tool rounds a scripted memory of
    /// `channel_id` was asked in `room_id`: `{history, usage}`.
    pub(crate) fn record_compacted(&self, room_id: &RoomId, channel_id: &ChannelId, item: Value) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .compacted
            .entry(room_id.to_string())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(item);
    }

    /// One room callback a scripted channel was called with (RFC §6.1),
    /// also named in the hooks' order as `<channel_id>.<call>`.
    pub(crate) fn record_room_callback(
        &self,
        room_id: &str,
        channel_id: &ChannelId,
        call: &str,
        binding: Option<&ChannelBinding>,
        session: Option<Value>,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let mut item = serde_json::json!({ "call": call });
        if let Some(session) = session {
            item["session"] = session;
        }
        if let Some(binding) = binding {
            item["binding"] = serde_json::to_value(binding).unwrap_or_default();
        }
        let mut observed = lock(&self.observed);
        observed
            .room_callbacks
            .entry(room_id.to_owned())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(item);
        observed.hook_order.push(format!("{channel_id}.{call}"));
    }

    /// A scripted channel's close ran (README, `channel_closes`).
    pub(crate) fn record_channel_close(&self, channel_id: &str) {
        if self.recording.load(Ordering::SeqCst) {
            lock(&self.observed)
                .channel_closes
                .push(channel_id.to_owned());
        }
    }

    /// Holds `work`, started for the scenario, for the idle wait.
    pub(crate) fn hold_spawned(&self, work: JoinHandle<()>) {
        lock(&self.spawned).push(work);
    }

    /// One item a streaming channel's `deliver_stream` read, as the scenario
    /// reads it: `{"text": ...}`, `{"row": event}`, `{"failed": true}`
    /// where the stream raised, or `{"cut": event}` for the end of a stream
    /// cut from outside.
    pub(crate) fn record_streamed(&self, room_id: &str, channel_id: &ChannelId, item: Value) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .streamed
            .entry(room_id.to_owned())
            .or_default()
            .entry(channel_id.to_string())
            .or_default()
            .push(item);
    }

    /// One tool call event of `room_id`'s subscribers (README: `tool_events`).
    pub(crate) fn record_tool_event(&self, room_id: &str, event: Value) {
        lock(&self.observed)
            .tool_events
            .entry(room_id.to_owned())
            .or_default()
            .push(event);
    }

    /// What the subscriber `name` read, `None` once it subscribes (README:
    /// `subscribers`).
    pub(crate) fn record_subscriber(&self, name: &str, event: Option<Value>) {
        let mut observed = lock(&self.observed);
        let read = observed.subscribers.entry(name.to_owned()).or_default();
        read.extend(event);
    }

    /// How many ephemerals the run's subscribers read so far, of every kind.
    pub(crate) fn ephemerals_read(&self) -> usize {
        let observed = lock(&self.observed);
        [
            &observed.thinking_events,
            &observed.presence_events,
            &observed.tool_events,
            &observed.custom_events,
            &observed.subscribers,
        ]
        .iter()
        .flat_map(|kind| kind.values())
        .map(Vec::len)
        .sum()
    }

    pub(crate) fn record_presence_event(&self, room_id: &str, event: Value) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        lock(&self.observed)
            .presence_events
            .entry(room_id.to_owned())
            .or_default()
            .push(event);
    }

    pub(crate) fn record_custom_event(&self, room_id: &str, event: Value) {
        lock(&self.observed)
            .custom_events
            .entry(room_id.to_owned())
            .or_default()
            .push(event);
    }

    /// One thinking event of `room_id`'s subscribers (README: `thinking_events`).
    pub(crate) fn record_thinking_event(&self, room_id: &str, event: Value) {
        lock(&self.observed)
            .thinking_events
            .entry(room_id.to_owned())
            .or_default()
            .push(event);
    }

    pub(crate) fn record_hook(
        &self,
        name: &str,
        trigger: &str,
        room_id: &str,
        payload: Option<&RoomEvent>,
        context: &RoomContext,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        if let Some(e) = payload
            && let roomkit::model::EventContent::System(s) = &e.content
            && matches!(s.code.as_deref(), Some("speech_start" | "speech_end"))
            && let Some(track) = s.data.get("track_id")
        {
            self.record_payload_hook(name,trigger,room_id,"conference",json!({"room_id":room_id,"track_id":track,"participant_id":s.data.get("participant_id")}),Some(context));
            return;
        }
        let event = payload.map_or(Value::Null, |payload| {
            serde_json::to_value(payload).unwrap_or_default()
        });
        let call = json!({
            "trigger": trigger,
            "room_id": room_id,
            "event": event,
            "context_room": context.room,
            "recent_events": recent_ids(context),
            "context_events": context_events(context),
            "context_bindings": context.bindings,
            "context_participants": context.participants,
        });
        let mut observed = lock(&self.observed);
        observed
            .hooks
            .entry(name.to_owned())
            .or_default()
            .push(call);
        observed.hook_order.push(name.to_owned());
    }

    /// Records a call of the hook `name` whose payload is no event, a
    /// status entry or an observation, under `member` (README,
    /// "Expectations").
    /// Records a call of the hook `name` on `on_user_input_required`, its
    /// payload under `request` (README, "Expectations"): the request is
    /// the run's next `$p<n>` when it is new.
    pub(crate) fn record_request_hook(
        &self,
        name: &str,
        trigger: &str,
        room_id: &str,
        request: Value,
    ) {
        if let Some(pending_id) = request["pending_id"].as_str() {
            saw_request(&mut lock(&self.observed), pending_id);
        }
        self.record_payload_hook(name, trigger, room_id, "request", request, None);
    }

    pub(crate) fn record_payload_hook(
        &self,
        name: &str,
        trigger: &str,
        room_id: &str,
        member: &str,
        payload: Value,
        context: Option<&RoomContext>,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let mut call = json!({
            "trigger": trigger,
            "room_id": room_id,
            "event": null,
        });
        if member == "recording"
            && let Some(context) = context
        {
            call["context_room"] = json!(context.room);
        }
        call[member] = payload;
        let mut observed = lock(&self.observed);
        observed
            .hooks
            .entry(name.to_owned())
            .or_default()
            .push(call);
        observed.hook_order.push(name.to_owned());
    }

    /// Records a call of the hook `name` on a tool trigger, whose payload
    /// is the tool call `tool_call`, with the context it is handed, as an
    /// event hook's (README, "Expectations").
    pub(crate) fn record_tool_hook(
        &self,
        name: &str,
        trigger: &str,
        room_id: &str,
        tool_call: &Value,
        context: &RoomContext,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let call = json!({
            "trigger": trigger,
            "room_id": room_id,
            "event": null,
            "tool_call": tool_call,
            "context_room": context.room,
            "recent_events": recent_ids(context),
            "context_events": context_events(context),
            "context_bindings": context.bindings,
            "context_participants": context.participants,
        });
        let mut observed = lock(&self.observed);
        observed
            .hooks
            .entry(name.to_owned())
            .or_default()
            .push(call);
        observed.hook_order.push(name.to_owned());
    }

    /// Records a call of the hook `name` on `ON_DELIVERY_STATUS`, whose
    /// payload is the delivery status `status` (README, "Expectations").
    pub(crate) fn record_status_hook(
        &self,
        name: &str,
        trigger: &str,
        room_id: &str,
        status: &Value,
    ) {
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let call = json!({
            "trigger": trigger,
            "room_id": room_id,
            "event": null,
            "delivery_status": status,
        });
        let mut observed = lock(&self.observed);
        observed
            .hooks
            .entry(name.to_owned())
            .or_default()
            .push(call);
        observed.hook_order.push(name.to_owned());
    }

    /// Reads the framework events emitted since the last read.
    pub(crate) fn drain_events(&self) {
        let mut read = lock(&self.events_read);
        let events = self.events.events();
        for event in events.iter().skip(*read) {
            self.on_framework_event(event);
        }
        *read = events.len();
    }

    /// Records `event` as Python's harness does: the members of its data
    /// flat, its data whole too, and its ids (`_harness.py`
    /// `_on_framework_event`).
    fn on_framework_event(&self, event: &FrameworkEvent) {
        let mut observed = lock(&self.observed);
        if event.r#type == "room_created"
            && let Some(room) = &event.room_id
        {
            observed.created_rooms.push(room.as_str().to_owned());
        }
        if event.r#type == "user_input_required"
            && let Some(pending_id) = event.data.get("pending_id").and_then(Value::as_str)
        {
            saw_request(&mut observed, pending_id);
        }
        if !self.recording.load(Ordering::SeqCst) {
            return;
        }
        let mut flat = Map::new();
        flat.insert("event".to_owned(), Value::String(event.r#type.clone()));
        flat.extend(event.data.clone());
        flat.insert("data".to_owned(), Value::Object(event.data.clone()));
        let ids = [
            ("room_id", event.room_id.as_ref().map(RoomId::as_str)),
            (
                "channel_id",
                event.channel_id.as_ref().map(ChannelId::as_str),
            ),
            ("event_id", event.event_id.as_ref().map(EventId::as_str)),
        ];
        for (name, id) in ids {
            if let Some(id) = id {
                flat.insert(name.to_owned(), Value::String(id.to_owned()));
            }
        }
        if crate::ai_hooks::AI_EVENTS.contains(&event.r#type.as_str()) {
            observed.ai_events.push(Value::Object(flat));
        } else if VOICE_EVENTS.contains(&event.r#type.as_str()) {
            observed.voice_events.push(Value::Object(flat));
        } else if MEDIA_EVENTS.contains(&event.r#type.as_str()) {
            observed.media_events.push(Value::Object(flat));
        } else {
            observed.framework_events.push(Value::Object(flat));
        }
    }

    /// Starts the task a reaction's `spawn` describes, in the caller's
    /// context, as a hook's body or a parse starts one it does not wait
    /// for: `keep_context`, the Rust form of Python's `create_task` (RFC
    /// §9.5.1 Reentrance).
    pub(crate) fn spawn(self: &Arc<Self>, spec: Value, scope: Scope) {
        let run = Arc::clone(self);
        let work = tokio::spawn(roomkit::keep_context(async move {
            // The shape refuses `fail` on a spawn: nothing to raise.
            drop(Box::pin(crate::scripted::perform(&run, &spec, &scope)).await);
        }));
        lock(&self.spawned).push(work);
    }

    /// Starts the work a turn leaves for after it: a task holding the
    /// turn's context, which makes `actions` in order once the turn ended.
    pub(crate) fn leave_after_turn(self: &Arc<Self>, actions: Vec<Value>, scope: Scope) {
        let Some(host) = roomkit::current_turn_host() else {
            self.problem("an after_turn reaction outside a turn: no turn's host".to_owned());
            return;
        };
        let run = Arc::clone(self);
        let run_kit = self.kit.clone();
        let work = tokio::spawn(roomkit::keep_context(async move {
            let ended = async {
                while host.open() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            let ended = async {
                ended.await;
                // The owner reads the turn's frames on its own: work after
                // the turn is made once the kit's own work for it is over.
                roomkit::testing::idle(&run_kit).await;
            };
            if tokio::time::timeout(GATE_BOUND, ended).await.is_err() {
                run.problem(format!(
                    "a turn did not end within {GATE_BOUND:?} for its after_turn"
                ));
                return;
            }
            for action in actions {
                run.run_action(action, scope.clone()).await;
            }
        }));
        lock(&self.after_turn).push(work);
    }

    /// A call a hook or a channel makes while it runs; its outcome is kept.
    pub(crate) fn run_action(
        self: &Arc<Self>,
        action: Value,
        scope: Scope,
    ) -> BoxFuture<'static, ()> {
        let run = Arc::clone(self);
        Box::pin(async move {
            let outcome = if action.get("own_task") == Some(&Value::Bool(true)) {
                // On a task of its own, in the caller's context, which the
                // action awaits: a cut of the caller drops that wait alone.
                let (told, outcome) = tokio::sync::oneshot::channel();
                let (task_run, task_action) = (Arc::clone(&run), action.clone());
                run.hold_spawned(tokio::spawn(roomkit::keep_context(async move {
                    drop(told.send(task_run.invoke(task_action, scope).await));
                })));
                match outcome.await {
                    Ok(outcome) => outcome,
                    Err(_) => return,
                }
            } else {
                run.invoke(action.clone(), scope).await
            };
            let label = action.get("as").and_then(Value::as_str);
            if let Some(label) = label {
                lock(&run.observed)
                    .actions
                    .entry(label.to_owned())
                    .or_default()
                    .push(outcome.clone());
            }
            // An action's outcome is checked by its own expect; with none, it
            // must not fail, unless the scenario's expect.actions checks its
            // label.
            let asserted = label.is_some_and(|label| run.asserted_actions.contains(label));
            if action.get("expect").is_some() || !asserted {
                let path = format!(
                    "action {}",
                    label.unwrap_or_else(|| action["call"].as_str().unwrap_or_default())
                );
                lock(&run.checks).push(Check {
                    path,
                    expect: action.get("expect").cloned(),
                    outcome,
                });
            }
        })
    }

    /// Makes one call; returns its outcome, its error named, never failing.
    pub(crate) fn invoke(self: &Arc<Self>, spec: Value, scope: Scope) -> BoxFuture<'static, Value> {
        let run = Arc::clone(self);
        Box::pin(async move {
            let resolved = run.resolve(spec.clone(), &scope).await;
            let name = spec["call"].as_str().unwrap_or_default().to_owned();
            match tokio::time::timeout(CALL_BOUND, calls::checked_call(&run, &resolved)).await {
                Err(_) => {
                    run.problem(format!("{name} did not return within {CALL_BOUND:?}"));
                    json!({ "result": null, "error": { "name": "<hung>" } })
                }
                Ok(Err(unreadable)) => {
                    run.problem(format!(
                        "{name}: the runner cannot read the call: {unreadable}"
                    ));
                    json!({ "result": null, "error": { "name": "<unreadable>" } })
                }
                Ok(Ok((called, event_id))) => {
                    if let Some(label) = spec.get("as").and_then(Value::as_str) {
                        lock(&run.labels).insert(label.to_owned(), event_id);
                    }
                    match called {
                        Ok(result) => json!({ "result": result, "error": null }),
                        Err(error) => json!({ "result": null, "error": error }),
                    }
                }
            }
        })
    }

    pub(crate) fn resolve<'a>(&'a self, value: Value, scope: &'a Scope) -> BoxFuture<'a, Value> {
        Box::pin(async move {
            match value {
                Value::Object(object) => {
                    let mut resolved = Map::new();
                    for (key, item) in object {
                        resolved.insert(key, self.resolve(item, scope).await);
                    }
                    Value::Object(resolved)
                }
                Value::Array(items) => {
                    let mut resolved = Vec::new();
                    for item in items {
                        resolved.push(self.resolve(item, scope).await);
                    }
                    Value::Array(resolved)
                }
                Value::String(text) => Value::String(self.reference(&text, scope).await),
                scalar @ (Value::Null | Value::Bool(_) | Value::Number(_)) => scalar,
            }
        })
    }

    fn reference<'a>(&'a self, text: &'a str, scope: &'a Scope) -> BoxFuture<'a, String> {
        Box::pin(async move {
            match text {
                "$room" => return scope.room.clone().unwrap_or_default(),
                "$event" => return scope.event.clone().unwrap_or_default(),
                "$request" if scope.request.is_some() => {
                    return scope.request.clone().unwrap_or_default();
                }
                _ => {}
            }
            self.drain_events();
            if let Some(number) = text
                .strip_prefix("$p")
                .and_then(|n| n.parse::<usize>().ok())
            {
                let observed = lock(&self.observed);
                return number
                    .checked_sub(1)
                    .and_then(|position| observed.requests.get(position))
                    .map_or_else(|| text.to_owned(), Clone::clone);
            }
            if let Some(number) = text
                .strip_prefix("$r")
                .and_then(|n| n.parse::<usize>().ok())
            {
                let observed = lock(&self.observed);
                return observed
                    .generated_rooms()
                    .get(number - 1)
                    .map_or_else(|| text.to_owned(), |room| (*room).clone());
            }
            if let Some(label) = text.strip_prefix('$')
                && let Some(Some(id)) = lock(&self.labels).get(label)
            {
                return id.clone();
            }
            if let Some((room, index)) = text.rsplit_once('#')
                && let Ok(index) = index.parse::<i64>()
            {
                let room = self.reference(room, scope).await;
                if let Some(id) = self.event_at(&room, index).await {
                    return id;
                }
            }
            text.to_owned()
        })
    }

    pub(crate) async fn timeline(&self, room: &str) -> Vec<Value> {
        let Ok(room_id) = RoomId::new(room) else {
            return Vec::new();
        };
        let mut events: Vec<Value> = self
            .observer_store()
            .list_events(&room_id, every_row())
            .await
            .unwrap()
            .iter()
            .map(|event| serde_json::to_value(event).unwrap_or_default())
            .collect();
        events.sort_by_key(|event| event["index"].as_u64());
        events
    }

    /// The id of the room's event at `index`, read without lifecycle
    /// records.
    async fn event_at(&self, room: &str, index: i64) -> Option<String> {
        let mut records = 0;
        for event in self.timeline(room).await {
            if is_lifecycle_record(&event) {
                records += 1;
            } else if event["index"].as_i64().map(|raw| raw - records) == Some(index) {
                return event["id"].as_str().map(str::to_owned);
            }
        }
        None
    }

    pub(crate) async fn idle(&self) {
        let waiting = async {
            if lock(&self.processes).is_empty() {
                self.quiet(&self.kit).await;
                return;
            }
            // Each kit in turn, each discussion's driver roused by the
            // wait, until a round changes nothing the store holds of the
            // rooms (README, `processes`).
            let mut before = None;
            loop {
                for kit in self.open_kits() {
                    self.quiet(&kit).await;
                }
                let after = self.rooms_read().await;
                if before.as_ref() == Some(&after) {
                    break;
                }
                before = Some(after);
            }
        };
        if tokio::time::timeout(CALL_BOUND, waiting).await.is_err() {
            self.problem(format!("the kit did not go idle within {CALL_BOUND:?}"));
        }
        self.drain_events();
    }

    /// Until `kit` runs nothing in the background, nor the run's own work.
    async fn quiet(&self, kit: &crate::Kit) {
        loop {
            let voices: Vec<_> = lock(&self.voice_channels).values().cloned().collect();
            for voice in voices {
                voice.drain_playback().await;
            }
            crate::conference::drain(self).await;
            roomkit::testing::idle(kit).await;
            let running = lock(&self.background)
                .values()
                .any(|handle| !handle.is_finished())
                || lock(&self.after_turn)
                    .iter()
                    .chain(lock(&self.spawned).iter())
                    .any(|work| !work.is_finished());
            // A kit a close call closed stopped its worker: what its
            // backend still holds waits for no one (README, Setup
            // `delivery_backend`).
            let stopped = self.process_is_closed("");
            if !running && (stopped || !self.backend_busy().await) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// What the store holds of each room that the processes move: its
    /// latest index, its discussion's queue version, whether it stores a
    /// discussion.
    async fn rooms_read(&self) -> Vec<(String, Option<u64>, Value, bool)> {
        crate::room_queries::all_rooms(self)
            .await
            .unwrap()
            .into_iter()
            .map(|room| {
                let queue = room.metadata.get("_speak_queue");
                let version = queue.map_or(Value::Null, |queue| queue["version"].clone());
                let stored = room.metadata.contains_key("_discussion");
                (room.id.to_string(), room.latest_index, version, stored)
            })
            .collect()
    }
}

/// The calls a call's `kit` may run on another process (README, "Calls").
const KIT_CALLS: &[&str] = &[
    "process_inbound",
    "create_room",
    "recording.start",
    "recording.list",
    "recording.track",
    "recording.stop",
    "attach_channel",
    "deliver",
    "add_room_hook",
    "subscribe_room",
    "publish_typing",
    "steer",
    "enter",
    "request_verification",
    "complete_verification",
    "agent_presence",
    "regenerate_response",
    "install_strategy",
    "uninstall_strategy",
    "claim_room_strategy",
    "room_strategy",
    "room_strategy_is_current",
    "speak_queue",
    "listen_only",
    "talk_again",
    "close",
];

impl Run {
    /// Whether the kit's in-memory delivery backend still holds work: an
    /// item queued, waiting out its retry delay, or claimed by its worker.
    async fn backend_busy(&self) -> bool {
        let Some(backend) = lock(&self.backend).clone() else {
            return false;
        };
        match backend.busy().await {
            Ok(busy) => busy,
            Err(error) => {
                self.problem(format!("delivery queue depth: {error}"));
                false
            }
        }
    }
}

/// Every row of a room's timeline, the refused ones included.
fn every_row() -> roomkit::store::ListEventsOptions {
    roomkit::store::ListEventsOptions {
        limit: u64::MAX,
        event_filter: Some(roomkit::EventFilter {
            include_blocked: true,
            ..roomkit::EventFilter::default()
        }),
        ..roomkit::store::ListEventsOptions::default()
    }
}

/// A human-input request the run shows: the next `$p<n>` when it is new.
fn saw_request(observed: &mut Observed, pending_id: &str) {
    if !observed.requests.iter().any(|seen| seen == pending_id) {
        observed.requests.push(pending_id.to_owned());
    }
}

/// `context`'s events, lifecycle records left out: what a parse, a
/// delivery and a hook read of the room (README, `contexts`, `hooks`).
fn context_events(context: &RoomContext) -> Vec<Value> {
    context
        .recent_events
        .iter()
        .map(|event| serde_json::to_value(event).unwrap_or_default())
        .filter(|event| !is_lifecycle_record(event))
        .collect()
}

/// The ids of `context`'s events, lifecycle records left out.
fn recent_ids(context: &RoomContext) -> Vec<Value> {
    context_events(context)
        .into_iter()
        .map(|event| event["id"].clone())
        .collect()
}
