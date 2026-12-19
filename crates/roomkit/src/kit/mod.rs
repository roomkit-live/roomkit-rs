//! The kit: the channels, hooks and store of a deployment, and the calls
//! that run the core's operations against them.
//!
//! - this module: the kit itself and the inbound pipeline;
//! - `options`: what a kit is built with, and what each call takes beside
//!   its required arguments, the organization it acts for among them (RFC
//!   §17.2);
//! - `registry`: registering and unregistering channels and hooks;
//! - `rooms`: the room lifecycle;
//! - `bindings`: a room's channel bindings and members;
//! - `events`: the host's direct changes to stored events;
//! - `inject`: direct injection and records committed outside the
//!   pipeline;
//! - `post`: the host's own voice;
//! - `delivery`: what providers report of the messages sent, and their
//!   webhooks;
//! - `timeline`: a room's timeline;
//! - `timers`: applying room timers, on demand or in the background;
//! - `background`: waiting for the kit's background work, and ending it;
//! - `shutdown`: the kit's one shutdown, which every close joins;
//! - `weak`: the kit held without keeping it alive;
//! - `verification`: identity verification's requests, completion,
//!   revocation and timers (RFC §11.7).

pub(crate) mod addresses;
mod agent_presence;
mod background;
mod sources;
pub use agent_presence::AgentPresenceOptions;
pub(crate) mod background_tools;
mod bindings;
pub(crate) mod channel_detach;
mod channel_release;
pub(crate) mod channel_state;
mod conference;
pub use channel_state::ChannelCallOptions;
mod channel_registration;
mod declared_hooks;
mod delivery;
mod delivery_keys;
pub(crate) mod discussions;
mod engine;
mod entry_window;
mod ephemeral;
mod events;
pub use channel_registration::{
    ChannelRegistration, FrameworkAware, FrameworkAwareChannel, framework_aware,
};
mod greeting;
mod handoff;
mod identity;
mod inject;
mod inline;
mod inputs;
mod local_executor;
mod locks;
mod members;
mod message;
pub(crate) use message::Publishing;
mod named_hooks;
mod options;
mod voice_ops;
pub use voice_ops::{ConnectVoiceOptions, SynthesizeOptions};
mod output;
mod post;
mod preparation;
mod read_markers;
mod regenerate;
mod registry;
mod room_created;
mod room_hook_lifetime;
mod room_hooks;
mod room_recording;
mod room_settings;
mod room_subscriptions;
mod rooms;
mod shutdown;
mod start_task;
mod status;
mod steering;
mod strategies;
mod strategy_tools;
mod structured;
mod task_cancel;
mod tasks;
mod telemetry;
mod traces;
pub(crate) use self::addresses::named_correspondent;
pub(crate) use telemetry::{end_identity_span, end_route_span};
#[cfg(test)]
mod tests;
mod timeline;
mod timers;
mod turn_hooks;
mod verification;
mod weak;
mod websocket;

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError, RwLock, Weak};

use roomkit_core::model::{ChannelId, ChannelType, InboundMessage, RoomId};
use roomkit_core::ops::{Environment, FrameworkEvent as CoreEvent, IdentityConfig, KitConfig};
use roomkit_core::rules::hook_chain::HookOutcome;
use roomkit_core::rules::hook_registry::{HookId, HookSpec, HookSubject, HookTrigger, Removed};

pub use self::background_tools::SetupBackgroundOptions;
pub use self::delivery::{DeliverOptions, ProcessDeliveryStatusOptions, ProcessWebhookOptions};
pub use self::delivery_keys::CancelDeliveryOptions;
pub use self::discussions::{ListenOnlyOptions, SpeakQueueOptions, TalkAgainOptions};
pub use self::engine::{HasHooksOptions, HookEngine};
pub use self::ephemeral::{
    PublishPresenceOptions, PublishReactionOptions, PublishReadReceiptOptions,
    PublishToolCallOptions, PublishTypingOptions, SubscribeRoomOptions,
};
pub use self::greeting::SendGreetingOptions;
pub use self::identity::IdentityHookOptions;
pub(crate) use self::identity::run_identity_hooks;
pub use self::inputs::{InputRequestOptions, RejectInputOptions};
pub(crate) use self::local_executor::WorkerChannel;
pub use self::local_executor::{TurnExecutor, TurnExecutorOptions};
pub use self::members::{
    AddMemberOptions, EnsureParticipantOptions, IsMemberOptions, RemoveMemberOptions,
    RenameMemberOptions, ResolveParticipantOptions,
};
pub use self::named_hooks::{DisableRoomHookOptions, EnableRoomHookOptions};
pub use self::options::{
    AddRoomRecordingTrackOptions, ArchiveRoomOptions, AttachChannelOptions, CheckAllTimersOptions,
    CheckRoomTimersOptions, CloseRoomOptions, CommitEventOptions, CreateRoomOptions,
    DeleteEventOptions, DetachChannelOptions, DisconnectWebsocketOptions, GetBindingOptions,
    GetRoomOptions, GetTimelineOptions, ListBindingsOptions, ListMembersOptions, MuteOptions,
    PauseRoomOptions, PostOptions, ProcessInboundOptions, ReopenRoomOptions, ResumeRoomOptions,
    RoomKitOptions, RoomRecordingsOptions, SendEventOptions, SetAccessOptions,
    SetAgentResponsePolicyOptions, SetRoomTimersOptions, SetVisibilityOptions,
    StartRoomRecordingOptions, StopRoomRecordingOptions, SubscribeOptions,
    SubscribeWebsocketOptions, UnmuteOptions, UnregisterConnectionOptions, UnsubscribeOptions,
    UnsubscribeWebsocketOptions, UpdateBindingMetadataOptions, UpdateEventOptions,
};
pub use self::output::{MuteOutputOptions, UnmuteOutputOptions};
pub use self::read_markers::{ListReadMarkersOptions, MarkAllReadOptions, MarkReadOptions};
pub use self::regenerate::{RegenerateResponseOptions, RegenerateTargetOptions};
pub use self::room_hooks::{AddRoomHookOptions, RemoveRoomHookOptions};
pub use self::start_task::StartTaskOptions;
pub use self::status::{
    ListObservationsOptions, ListTasksOptions, SubmitFeedbackOptions, UpdateRoomMetadataOptions,
};
pub use self::steering::SteerOptions;
pub use self::strategies::{
    ClaimRoomStrategyOptions, InstallStrategyOptions, RoomStrategyIsCurrentOptions,
    RoomStrategyOptions, UninstallStrategyOptions,
};
pub(crate) use self::strategies::{ClosedRoom, strategy_address};
pub use self::task_cancel::CancelTaskOptions;
pub use self::tasks::DelegateOptions;
pub(crate) use self::tasks::TaskEnd;
pub(crate) use self::verification::inbound as verification_inbound;
pub use self::verification::{
    CompleteVerificationOptions, RecordFailedAttemptOptions, RequestVerificationOptions,
    RevokeVerificationOptions, VerificationOfOptions,
};
pub use self::weak::WeakRoomKit;
use crate::channel::DynChannel;
use crate::cursors::RoomCursors;
use crate::environment::SystemEnvironment;
use crate::error::RoomKitError;
use crate::events::{FrameworkEvent, Handled, Handler, Handlers};
use crate::hooks::{HookHandler, Kept};
use crate::identity::IdentityResolver;
use crate::inbound::InboundResult;
use crate::lock_manager::{InMemoryLockManager, RoomLockManager, key_space};
use crate::locks::KitLocks;

/// The kind of the verification locks, the lock manager's key space of
/// their own (Python's `_key_space("verification")`).
const VERIFICATION_KIND: &str = "verification";
use crate::queues::{RoomLanes, RoomTickets};
use crate::registered::{Registered, RegisteredChannel};
use crate::router::{
    ChannelOf, DefaultInboundRoomRouter, DefaultInboundRoomRouterOptions, InboundRoomRouter,
};
use crate::store::{ConversationStore, InMemoryStore};
use crate::tasks::Tasks;
use crate::tool_calls::ToolCallEvent;
use crate::turns::Turns;
use crate::unwind;

/// A RoomKit deployment: its channels, its hooks and its store.
///
/// Cloning a kit is cheap; every clone is the same kit. A hook or a channel
/// the kit holds, which would make a cycle with a clone, holds the kit
/// weakly ([`downgrade`](Self::downgrade)).
///
/// ```no_run
/// # async fn example(sms: impl roomkit::Channel) -> Result<(), Box<dyn std::error::Error>> {
/// use roomkit::model::{ChannelId, InboundMessage, RoomId, TextContent};
/// use roomkit::{CreateRoomOptions, ProcessInboundOptions, RoomKit};
///
/// let kit = RoomKit::new(Default::default());
/// kit.register_channel(sms)?;
/// let room = RoomId::new("room_1")?;
/// let channel = ChannelId::new("sms")?;
/// kit.create_room(CreateRoomOptions { room_id: Some(room.clone()), ..Default::default() })
///     .await?;
/// kit.attach_channel(&room, &channel, Default::default()).await?;
/// let message = InboundMessage::new(channel, "+15551234567", TextContent::new("Bonjour"));
/// let options = ProcessInboundOptions { room_id: Some(room), ..Default::default() };
/// let result = kit.process_inbound(message, options).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct RoomKit<S = InMemoryStore> {
    pub(crate) inner: Arc<Inner<S>>,
}

impl<S> Clone for RoomKit<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// The kit's shared state; the driver reads it while it runs an operation.
pub(crate) struct Inner<S> {
    pub(crate) sources: sources::Registry,
    pub(crate) turn_wiring: RwLock<crate::turns::TurnWiring>,
    config: RwLock<Arc<KitConfig>>,
    channels: RwLock<HashMap<ChannelId, Arc<dyn DynChannel>>>,
    pub(crate) conference_teardowns: Arc<crate::conference::Teardowns>,
    /// The ids of the channels registered, in their registration order.
    channel_order: RwLock<Vec<ChannelId>>,
    /// The handlers of the hooks, by the payload their trigger hands them.
    pub(crate) hooks: RwLock<HashMap<HookId, Kept>>,
    /// The hooks removed whose handler an operation that read the registry
    /// before the removal may still ask for (`engine`).
    retired_hooks: RwLock<Vec<Removed>>,
    /// The retired hooks forgotten as an earlier room's, which no operation
    /// runs (RFC §9.1, §17.2).
    forgotten_hooks: RwLock<std::collections::BTreeSet<HookId>>,
    /// The routing strategy (RFC §10.4), fixed at the kit's construction.
    router: Arc<dyn InboundRoomRouter>,
    pub(crate) store: Arc<S>,
    /// The room locks, from the kit's lock manager (RFC §13.5).
    pub(crate) locks: KitLocks,
    /// The delivery claim manager the host handed, closed with the kit when
    /// it is not the lock manager.
    claim_manager: Option<Arc<dyn RoomLockManager>>,
    pub(crate) lanes: RoomLanes,
    pub(crate) greeting_gates: greeting::GreetingGates,
    pub(crate) tickets: RoomTickets,
    /// The indexes whose turn in their room's lane is over, waiting for the
    /// room's delivery cursor (gap G-091).
    pub(crate) cursors: RoomCursors,
    /// The rooms' delivery claims this process holds (RFC §13.5).
    pub(crate) claims: crate::gaps::DeliveryClaims,
    /// The identities' verification locks, by identity key: from the lock
    /// manager's own key space, apart from the room locks, so that no room
    /// id takes an identity's verification (RFC §11.7, §13.5).
    pub(crate) verification_locks: KitLocks,
    /// How long a delivery set waits on a cursor hole no lane runs before it
    /// skips it (RFC §13.5).
    pub(crate) delivery_gap_timeout: std::time::Duration,
    /// The one grace the kit's close gives its running work (RFC §12.10.4).
    pub(crate) close_grace: std::time::Duration,
    /// Where the kit reports its spans and metrics.
    pub(crate) telemetry: crate::telemetry::KitTelemetry,
    /// The tasks the kit runs in the background: observers, inbound runs.
    pub(crate) tasks: Arc<Tasks>,
    /// The clock and the ids every run reads: the system's, or a test's
    /// (`testing::kit_with_environment`).
    environment: Arc<dyn Environment + Send + Sync>,
    /// The handlers `on` registered for framework events (RFC §8.2).
    pub(crate) events: Handlers,
    /// The turn backend every intelligence turn runs through (RFC §10.6).
    pub(crate) turns: Arc<Turns>,
    pub(crate) declared_verbs: crate::turns::declared::DeclaredVerbs,
    /// The lines of the channels that take a room's turns one at a time
    /// (RFC §6.4).
    pub(crate) room_turns: Arc<crate::room_turns::RoomTurns>,
    /// The breakers and the rate limits of the transports' sends (RFC
    /// §13.1, §13.2).
    pub(crate) sends: crate::sends::Sends,
    /// The kit's inbound rate limit and its buckets, by channel (Python's
    /// `inbound_rate_limit`).
    pub(crate) inbound_limit: Option<crate::sends::InboundLimit>,
    /// Set once the channels were closed at the kit's close, with those
    /// whose close failed: they are closed once.
    channels_closed: tokio::sync::OnceCell<shutdown::ChannelFailures>,
    /// The kit's one shutdown, which every close joins (RFC §12.10.4).
    shutdown: shutdown::Shutdown,
    /// Set once the kit's close released its store: a read the store then
    /// fails answers that the kit is closed.
    store_released: AtomicBool,
    /// The backend of the kit's ephemeral events (RFC §8.4).
    pub(crate) realtime: Arc<dyn crate::realtime::RealtimeBackend>,
    /// Traces awaiting their room context (§15.6).
    pending_traces: traces::Pending,
    /// The kit's status bus (RFC §19.8), which the kit subscribes to.
    pub(crate) status_bus: crate::orchestration::StatusBus,
    /// The kit's subscription to its bus, when it waits for a runtime.
    pub(crate) status_subscription: status::PendingSubscription,
    /// Who sent an inbound message (RFC §11.1), fixed at the kit's
    /// construction.
    pub(crate) identity_resolver: Option<Arc<dyn IdentityResolver>>,
    /// The identity hooks (RFC §11.2), in their registration order.
    pub(crate) identity_hooks: RwLock<Vec<identity::IdentityHook>>,
    /// Where background delegations run (RFC §23.1).
    pub(crate) task_runner: Arc<dyn crate::tasks::TaskRunner<S>>,
    /// The inline delegations running, which the kit holds until each
    /// ends, its close among the ways (RFC §23.3).
    pub(crate) inline_tasks: crate::tasks::HeldTasks,
    /// The tasks the turns' hosts delegated, kept for their `wait_task`
    /// (RFC §10.6.5).
    pub(crate) host_tasks: crate::tasks::HostTasks,
    /// The strategy a delivery naming none takes (RFC §22.2).
    pub(crate) delivery_strategy: RwLock<Option<Arc<dyn crate::DeliveryStrategy<S>>>>,
    pub(crate) stt: Option<Arc<dyn crate::voice::SttProvider>>,
    pub(crate) tts: Option<Arc<dyn crate::voice::TtsProvider>>,
    pub(crate) voice: Option<Arc<dyn crate::voice::VoiceBackend>>,
    /// The persistent queue deliveries are enqueued in (RFC §22.2).
    pub(crate) delivery_backend: Option<Arc<dyn crate::DeliveryBackend<S>>>,
    /// What the kit knows of the tasks it runs for each room (RFC §23.4).
    pub(crate) room_tasks: crate::tasks::RoomTaskRecord,
    /// The cancels of a task under way, by task (RFC §23.4).
    pub(crate) task_cancels: crate::tasks::TaskCancels,
    /// The tools the kit set up for its channels, which the owner serves
    /// their turns (RFC §10.6.5).
    pub(crate) owner_tools: crate::turns::served::OwnerToolStore<S>,
    /// How each agent's background tasks run, by agent (RFC §23.4).
    pub(crate) background_setups: RwLock<HashMap<ChannelId, SetupBackgroundOptions>>,
    /// Identity verification's policy, locks and timers (RFC §11.7).
    pub(crate) verification: verification::Verifications,
    /// The application's readers of an author's media, which the kit's AI
    /// channels read (RFC §6.4).
    pub(crate) media: crate::media::KitMedia,
    /// The deliveries a caller named by a key (RFC §10.1 "Explicit
    /// delivery cancellation").
    pub(crate) delivery_keys: Arc<crate::delivery_keys::DeliveryKeys>,
    /// The strategy a room the kit creates is installed with, unless its
    /// creation names another or none (RFC §19.7).
    pub(crate) default_orchestration: Option<Arc<dyn crate::Orchestration<S>>>,
    /// The strategies installed through the kit, by room (RFC §19.7).
    pub(crate) room_strategies: strategies::RoomStrategies<S>,
    /// Recording handles belong to the kit that opened them (RFC §12.11).
    pub(crate) recordings: crate::recorder::Registry,
    on_recording_room_close: Box<dyn Fn(&RoomId) + Send + Sync>,
    /// The room hooks waiting for the room created under their id: a
    /// room's hooks end with the room (RFC §9.1, §17.2).
    pub(crate) room_hook_lifetime: room_hook_lifetime::RoomHookLifetime,
    /// The kit's subscriptions to rooms' ephemerals, which end with their
    /// room (RFC §8.4, §17.2).
    pub(crate) room_subscriptions: room_subscriptions::RoomSubscriptions,
    /// The strategies' runners of their agents' turns, kept by the owner
    /// (RFC §10.6.1).
    pub(crate) turn_runners: crate::turn_runners::TurnRunners<S>,
    /// The discussion this process runs for each room (RFC §19.7.5).
    pub(crate) discussions: discussions::DiscussionSeams,
    pub(crate) agent_presence: Arc<agent_presence::watch::Watch>,
    on_presence_room_close: Box<dyn Fn(&RoomId) + Send + Sync>,
}

impl<S> std::fmt::Debug for Inner<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Inner").finish_non_exhaustive()
    }
}

/// `T`'s name, without its path or its generics: Python's
/// `type(store).__name__`.
pub(crate) fn short_type_name<T: ?Sized>() -> &'static str {
    let name = std::any::type_name::<T>();
    let plain = name.split('<').next().unwrap_or(name);
    plain.rsplit("::").next().unwrap_or(plain)
}

/// Warns when a store other processes may share is paired with an in-process
/// lock (RFC §10.1 step 12, §13.5), as Python's kit: per-process locks do not
/// coordinate the whole inbound pipeline, its idempotency decisions or the
/// room's register of authors.
fn warn_of_a_process_local_lock<S: ConversationStore>(
    store: &S,
    lock_manager: &Arc<dyn RoomLockManager>,
) {
    let any: &dyn Any = &**lock_manager;
    if !store.is_process_local() && any.is::<InMemoryLockManager>() {
        tracing::warn!(
            target: "roomkit::kit",
            "{} is paired with InMemoryLockManager. This is safe only in a single process; if \
             the store is shared across processes (e.g. a load-balanced deployment), use a \
             distributed lock manager such as PostgresAdvisoryLockManager with PostgresStore, or \
             two processes may give two senders whose names read alike one rank.",
            short_type_name::<S>(),
        );
    }
}

impl<S: ConversationStore> RoomKit<S> {
    /// A kit built with `options`, Python's `RoomKit(...)` keywords (step 5,
    /// decision 2), on the system clock with random ids.
    pub fn new(options: RoomKitOptions<S>) -> Self {
        Self::with_environment(options, Arc::new(SystemEnvironment))
    }

    /// A kit built with `options` whose runs read `environment`.
    #[expect(
        clippy::too_many_lines,
        reason = "the kit's one constructor: a struct literal of its every part, one line each"
    )]
    pub(crate) fn with_environment(
        options: RoomKitOptions<S>,
        environment: Arc<dyn Environment + Send + Sync>,
    ) -> Self {
        let RoomKitOptions {
            turn_backend,
            error_classes,
            store,
            inbound_router,
            max_chain_depth,
            agent_response_policy,
            process_timeout,
            realtime,
            status_bus,
            identity_resolver,
            identity_channel_types,
            identity_timeout,
            task_runner,
            delivery_strategy,
            stt,
            tts,
            voice,
            delivery_backend,
            verification_policy,
            media_resolver,
            attached_media,
            orchestration,
            delivery_gap_timeout,
            lock_manager,
            delivery_claim_lock_manager,
            telemetry,
            inbound_rate_limit,
            persistence_policy,
            close_grace,
        } = options;
        let telemetry = telemetry::telemetry_of(telemetry);
        store.set_telemetry(Arc::clone(&telemetry.provider), telemetry.sensitive);
        let lock_manager: Arc<dyn RoomLockManager> =
            lock_manager.unwrap_or_else(|| Arc::new(InMemoryLockManager::default()));
        warn_of_a_process_local_lock(&*store, &lock_manager);
        let claim_base = delivery_claim_lock_manager
            .clone()
            .unwrap_or_else(|| Arc::clone(&lock_manager));
        let mut config = KitConfig::new();
        config.max_chain_depth = max_chain_depth;
        config.agent_response_policy = agent_response_policy;
        config.process_timeout = Some(process_timeout);
        config.identity = identity_resolver.as_ref().map(|_| IdentityConfig {
            channel_types: identity_channel_types.clone(),
            timeout: identity_timeout,
        });
        config.verification.clone_from(&verification_policy);
        config.persistence_policy = persistence_policy;
        config.records_delivery_results_alone = store.records_delivery_results_alone();
        let inner = Arc::new_cyclic(|kit: &Weak<Inner<S>>| Inner {
            sources: sources::Registry::default(),
            turn_wiring: RwLock::new(crate::turns::TurnWiring::for_kit(Weak::clone(kit))),
            config: RwLock::new(Arc::new(config)),
            channels: RwLock::new(HashMap::new()),
            conference_teardowns: Arc::default(),
            channel_order: RwLock::new(Vec::new()),
            declared_verbs: crate::turns::declared::DeclaredVerbs::default(),
            hooks: RwLock::new(HashMap::new()),
            retired_hooks: RwLock::new(Vec::new()),
            forgotten_hooks: RwLock::default(),
            router: inbound_router.unwrap_or_else(|| default_router(&store, kit)),
            store,
            locks: KitLocks::rooms(Arc::clone(&lock_manager)),
            claim_manager: delivery_claim_lock_manager
                .filter(|claims| !Arc::ptr_eq(claims, &lock_manager)),
            lanes: RoomLanes::default(),
            greeting_gates: greeting::GreetingGates::default(),
            tickets: RoomTickets::default(),
            cursors: RoomCursors::default(),
            claims: crate::gaps::DeliveryClaims::new(KitLocks::new(key_space(
                &claim_base,
                crate::gaps::DELIVERY_KIND,
            ))),
            verification_locks: KitLocks::new(key_space(&lock_manager, VERIFICATION_KIND)),
            delivery_gap_timeout,
            close_grace,
            telemetry,
            tasks: Arc::default(),
            environment,
            events: Handlers::default(),
            turns: Arc::new(Turns::with_backend(turn_backend)),
            room_turns: Arc::default(),
            sends: crate::sends::Sends::default(),
            inbound_limit: inbound_rate_limit.map(crate::sends::InboundLimit::new),
            channels_closed: tokio::sync::OnceCell::new(),
            shutdown: shutdown::Shutdown::default(),
            store_released: AtomicBool::new(false),
            realtime: realtime
                .unwrap_or_else(|| Arc::new(crate::realtime::InMemoryRealtime::default())),
            pending_traces: traces::Pending::default(),
            status_bus: status_bus.unwrap_or_default(),
            status_subscription: status::PendingSubscription::default(),
            identity_resolver,
            identity_hooks: RwLock::new(Vec::new()),
            task_runner: task_runner
                .unwrap_or_else(|| Arc::new(crate::tasks::InMemoryTaskRunner::new())),
            inline_tasks: crate::tasks::HeldTasks::default(),
            host_tasks: crate::tasks::HostTasks::default(),
            delivery_strategy: RwLock::new(delivery_strategy),
            stt,
            tts,
            voice,
            delivery_backend,
            room_tasks: crate::tasks::RoomTaskRecord::default(),
            task_cancels: crate::tasks::TaskCancels::default(),
            owner_tools: crate::turns::served::OwnerToolStore::default(),
            background_setups: RwLock::new(HashMap::new()),
            verification: verification::Verifications::new(verification_policy),
            media: crate::media::KitMedia {
                media_resolver,
                attached_media,
            },
            delivery_keys: Arc::default(),
            default_orchestration: orchestration,
            room_strategies: strategies::RoomStrategies::default(),
            recordings: crate::recorder::Registry::default(),
            on_recording_room_close: room_recording::on_room_close(Weak::clone(kit)),
            room_hook_lifetime: room_hook_lifetime::RoomHookLifetime::default(),
            room_subscriptions: room_subscriptions::RoomSubscriptions::default(),
            turn_runners: crate::turn_runners::TurnRunners::default(),
            discussions: discussions::DiscussionSeams::default(),
            agent_presence: Arc::default(),
            on_presence_room_close: agent_presence::watch::on_room_close(Weak::clone(kit)),
        });
        inner.turns.set_error_classes(error_classes);
        inner.subscribe_status_bus();
        inner.name_held_deliveries();
        let kit = Self { inner };
        kit.inner.turns.bind_application_owner(&kit);
        kit.wire_presence_watch();
        kit
    }

    /// The registered channel `channel_id`, as the kit holds it: its id,
    /// type, category and direction, and how it writes its addresses
    /// (Python's `get_channel`); `None` when no channel has the id.
    pub fn get_channel(&self, channel_id: &ChannelId) -> Option<Arc<dyn RegisteredChannel>> {
        self.inner.registered(channel_id)
    }

    /// The kit's store, to read rooms and timelines.
    pub fn store(&self) -> &S {
        &self.inner.store
    }

    /// Runs `handler` on every framework event of `event_type` from now on
    /// (RFC §8.2), after the handlers registered before it: Python's
    /// `RoomKit.on(event_type)`. The call that emitted an event waits for
    /// its handlers before it goes on, as Python's awaits them, sometimes
    /// holding the event's room: a handler that calls into that room waits
    /// for the call, which waits for the handler. Keep a handler short, and
    /// spawn what it starts. One that panics is logged, the call
    /// unaffected. No type stands for all.
    ///
    /// ```
    /// use roomkit::RoomKit;
    ///
    /// let kit = RoomKit::new(Default::default());
    /// kit.on("room_created", |event| async move {
    ///     println!("room {:?} created", event.room_id);
    /// })?;
    /// # Ok::<(), roomkit::RoomKitError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::KitClosed`] once the kit's close started (RFC
    /// §12.10.4), as Python's `on()` raises `KitClosedError`.
    pub fn on<F, Fut>(&self, event_type: impl Into<String>, handler: F) -> Result<(), RoomKitError>
    where
        F: Fn(FrameworkEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.inner.open()?;
        let handler: Handler = Arc::new(move |event| Box::pin(handler(event)));
        self.inner.events.add(event_type.into(), handler);
        Ok(())
    }

    /// Runs `message` through the inbound pipeline (RFC §10.1), and the
    /// whole cascade it starts: into the room `options` name, or into the
    /// room the kit's router finds for it (RFC §10.4), for the organization
    /// they name. A room of another organization, or of none, is not found,
    /// nothing written; a room the call creates belongs to the organization
    /// (RFC §17.2); `None` reads rooms unscoped.
    ///
    /// The sender is written in the channel's form first: a phone number in
    /// E.164, an email address lower-case (RFC §5.7).
    ///
    /// A message into a named room: a room that does not exist is created
    /// with its id, `ON_ROOM_CREATED`'s hooks running, and finishing, before
    /// the channel is attached with a binding naming the sender (RFC §10.1
    /// step 2). A room that exists has the channel attached when it does not
    /// bind it, unless it was detached from the room (RFC §7.5 rule 7).
    /// Called from inside a call's work in the room it names, under the
    /// room's lock or in its admission order (a hook, a channel's parse),
    /// the message is adopted by that call instead of waiting for it: it
    /// returns at its commit, with no delivery result, and its delivery set
    /// follows in the room's lane (RFC §13.5, §9.5.1 Reentrance, §10.1 step
    /// 18).
    ///
    /// A routed message goes to the sender's conversation on the channel, a
    /// paused one included, which the message resumes, or to the one room
    /// bound to the channel when it admits them, active, or paused with a
    /// `group` binding; the sender is then recorded on the room's binding,
    /// and a message no room was found for gets a new one, bound to its
    /// sender. On a chat channel the conversation is the chat the message
    /// was posted in, read under the channel's chat key (RFC §5.7). Called
    /// from under a room's lock or in its admission order, by a hook, an
    /// off-lock hook's body or a parse, a message routed back into that room
    /// fails with [`RoomKitError::ReentrantCall`]: its room is known only once
    /// routed, too late for the call to be adopted (RFC §13.5).
    ///
    /// Inbound messages of one room overlap up to the room lock: they
    /// commit in lock order, each event taking its place in the room's
    /// delivery lane at its commit, so that each event's delivery set runs
    /// ahead of the next one's (RFC §10.2). Called from a turn or a
    /// delivery, the message is a new arrival, with its own admission
    /// ticket and `process_timeout`, drawing on the reentry budget of the
    /// cascade that delivers, so that a channel that calls into a room on
    /// every delivery stops at the cap (gap G-070), and returns at its
    /// decision when it comes into the room that turn or delivery works in.
    /// A call into another room waits for its delivery as any call does: two
    /// rooms whose deliveries call into each other at the same moment wait
    /// for each other. Made within an agent's turn, the message is at least
    /// as deep as the turn's response, whatever depth it was given (RFC
    /// §10.6), so an agent that calls into its room on every turn stops at
    /// the chain-depth limit, as its responses do (RFC §8.3).
    ///
    /// A `BEFORE_BROADCAST` hook registered with `needs_lock = false` runs
    /// before the room lock, ordered by the room's admission ticket, so the
    /// room's lifecycle changes go on while it runs; the hooks that need the
    /// lock run under it after the room's status is checked (RFC §9.5.1).
    /// The kit's `process_timeout` bounds the call up to its decision (see
    /// [`RoomKitOptions::process_timeout`]).
    ///
    /// With `defer_delivery`, the call returns at its decision, its blocking
    /// decisions made, and its result's [`delivery`](InboundResult::delivery)
    /// waits for the rest: the event's delivery set and the passes it
    /// spawns, in the room's lane (RFC §10.1 step 18, detached completion).
    ///
    /// The call reads its caller's execution context. A task the kit's work
    /// spawns, a delivery's, a turn's or a hook's, that makes this call
    /// into its own room and waits must be spawned with
    /// [`keep_context`](crate::keep_context), as Python's `create_task`
    /// copies its context: spawned plainly, its call waits behind the
    /// delivery that awaits the task, blocked, `process_timeout` bounding
    /// none of it.
    ///
    /// Dropped before it returns, by a `tokio::time::timeout` for instance,
    /// the call goes on, detached. Decided, its event is delivered and its
    /// cascade runs. Before its decision it expires as one past its
    /// `process_timeout`, nothing more of its event written, and every event
    /// it committed is delivered all the same, its own when its commit was
    /// in flight, a hook's; a room it created is attached first (gap
    /// G-076).
    ///
    /// A message naming no room under the framework's own name, `system`, is
    /// refused `reserved_sender` with nothing read or written (RFC §10.1 step
    /// 2): the framework names the room it writes to, and a host writing under
    /// that name names its room.
    ///
    /// # Errors
    ///
    /// Returns the error that failed the message before its commit:
    /// [`RoomKitError::RoomNotFound`] for a room of another organization,
    /// [`RoomKitError::ChannelNotRegistered`], [`RoomKitError::Router`] for
    /// the router's failure, [`RoomKitError::Channel`] for its parse's, among
    /// others; and [`RoomKitError::ReentrantCall`] for a call that would wait
    /// for itself. A refusal is no error: the result says it.
    pub async fn process_inbound(
        &self,
        message: InboundMessage,
        options: ProcessInboundOptions,
    ) -> Result<InboundResult, RoomKitError> {
        self.run_message(message, options, Publishing::default())
            .await
    }

    fn config(&self) -> Arc<KitConfig> {
        Arc::clone(&read(&self.inner.config))
    }
}

/// The RFC's default strategy over the kit's store, reading the kit's
/// registered channels, as Python's `DefaultInboundRoomRouter(store,
/// channel_of=kit.get_channel)`. It holds the kit weakly: the kit holds it.
fn default_router<S: ConversationStore>(
    store: &Arc<S>,
    kit: &Weak<Inner<S>>,
) -> Arc<dyn InboundRoomRouter> {
    let kit = Weak::clone(kit);
    let channel_of: ChannelOf = Arc::new(move |channel_id| kit.upgrade()?.registered(channel_id));
    let options = DefaultInboundRoomRouterOptions {
        channel_of: Some(channel_of),
    };
    Arc::new(DefaultInboundRoomRouter::new(Arc::clone(store), options))
}

impl<S> Inner<S> {
    pub(crate) fn wiring(&self) -> crate::turns::TurnWiring {
        read(&self.turn_wiring).clone()
    }

    /// The kit's configuration as it stands.
    pub(crate) fn config(&self) -> Arc<KitConfig> {
        Arc::clone(&read(&self.config))
    }

    /// Refuses a call once the kit's close started, whoever makes it, as
    /// the Python implementation's kit refuses every call but a read (RFC
    /// §12.10.4).
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::KitClosed`] once [`RoomKit::close`] started.
    pub(crate) fn open(&self) -> Result<(), RoomKitError> {
        if self.tasks.is_closing() {
            return Err(RoomKitError::KitClosed);
        }
        Ok(())
    }

    /// The kit's environment, which a run starting now keeps.
    pub(crate) fn environment(&self) -> Arc<dyn Environment + Send + Sync> {
        Arc::clone(&self.environment)
    }

    /// The registered channel `channel_id`, as a router and a caller read
    /// it.
    pub(crate) fn registered(&self, channel_id: &ChannelId) -> Option<Arc<dyn RegisteredChannel>> {
        let declaration = read(&self.config).channel(channel_id)?.clone();
        let channel = self.channel(channel_id)?;
        Some(Arc::new(Registered {
            declaration,
            channel,
        }))
    }

    pub(crate) fn channel(&self, channel_id: &ChannelId) -> Option<Arc<dyn DynChannel>> {
        read(&self.channels).get(channel_id).cloned()
    }

    /// Closes each channel registered now, in the order of their ids, one
    /// after the other (RFC §6.1 `close`), once: a second call waits for the
    /// first one's end. A channel whose close fails is logged and noted,
    /// and the channels after it close all the same (RFC §12.10.4); the
    /// channels whose close failed, each with its error or panic message.
    pub(crate) async fn close_channels(&self) -> shutdown::ChannelFailures {
        let closed = self.channels_closed.get_or_init(|| async {
            let mut channels: Vec<(ChannelId, Arc<dyn DynChannel>)> = read(&self.channels)
                .iter()
                .map(|(id, channel)| (id.clone(), Arc::clone(channel)))
                .collect();
            channels.sort_by(|(a, _), (b, _)| a.as_str().cmp(b.as_str()));
            let mut failures = Vec::new();
            for (channel_id, channel) in channels {
                // The call itself within the catch: a close that panics
                // before it returns its future is caught too.
                let closing = async { channel.close_for_kit().await };
                let failure = match unwind::unwinding(closing).await {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(panic) => Some(unwind::message(&*panic)),
                };
                if let Some(message) = failure {
                    tracing::error!(
                        target: "roomkit::kit",
                        channel_id = %channel_id,
                        %message,
                        "a channel failed to close; the remaining channels still close"
                    );
                    failures.push((channel_id, message));
                }
            }
            failures.into()
        });
        Arc::clone(closed.await)
    }

    /// The kit's router.
    pub(crate) fn router(&self) -> &dyn InboundRoomRouter {
        &*self.router
    }

    /// The tool hooks of `trigger` that fire for the calls of the agent
    /// `channel_id` of `channel_type` in the room `room_id`, the kit's and
    /// the room's: its SYNC chain in chain order, then its observers (RFC
    /// §9.1, §9.2, §9.3).
    pub(crate) fn tool_hooks(
        &self,
        trigger: HookTrigger,
        (room_id, channel_id): (&RoomId, &ChannelId),
        channel_type: &ChannelType,
    ) -> Vec<(HookSpec, Arc<dyn HookHandler<ToolCallEvent>>)> {
        let config = Arc::clone(&read(&self.config));
        let handlers = read(&self.hooks);
        let registry = named_hooks::registry_for_turn(&config.hooks, room_id);
        let subject = HookSubject::of_channel(channel_id, channel_type).in_room(room_id);
        registry
            .chain(trigger, subject)
            .into_iter()
            .chain(registry.observers(trigger, subject))
            .filter_map(|id| {
                let Kept::ToolCall(handler) = handlers.get(&id)? else {
                    return None;
                };
                Some((registry.get(id)?.clone(), Arc::clone(handler)))
            })
            .collect()
    }

    /// The handler of `hook`, whatever its payload, and its registration.
    pub(crate) fn hook_with_spec(&self, hook: HookId) -> Option<(Kept, HookSpec)> {
        let held = read(&self.config).hooks.get(hook).cloned();
        let spec = held.or_else(|| self.retired_spec(hook))?;
        Some((self.kept_hook(hook)?, spec))
    }

    /// The handler of `hook`, whatever its payload.
    pub(crate) fn kept_hook(&self, hook: HookId) -> Option<Kept> {
        read(&self.hooks).get(&hook).cloned()
    }

    /// Emits the framework event `notice` reports, now: the end of its
    /// handlers, which the call that emitted it waits for.
    pub(crate) fn emit(&self, notice: CoreEvent) -> Option<Handled> {
        self.emit_with_context(notice, crate::context::ExecutionContext::default())
    }

    pub(crate) fn emit_with_context(
        &self,
        notice: CoreEvent,
        context: crate::context::ExecutionContext,
    ) -> Option<Handled> {
        if let CoreEvent::RoomClosed { room_id, .. } | CoreEvent::RoomArchived { room_id, .. } =
            &notice
        {
            self.agent_presence.forget(room_id, None);
            (self.on_recording_room_close)(room_id);
            (self.on_presence_room_close)(room_id);
        }
        let event = FrameworkEvent::of(notice, self.environment.now());
        self.events
            .emit_with_context(&self.tasks, event, None, crate::tasks::Unit::new(), context)
    }

    /// Logs what an observer of `room_id` raised, and reports its timeout
    /// (RFC §8.2 `hook_timeout`).
    pub(crate) fn report_observer<P>(
        &self,
        spec: &HookSpec,
        trigger: HookTrigger,
        room_id: RoomId,
        outcome: &HookOutcome<P>,
    ) {
        match outcome {
            // What an observer returns is discarded, as Python discards an
            // async hook's: one that returned nothing is no fault.
            HookOutcome::Returned(_) | HookOutcome::Invalid { .. } => {}
            HookOutcome::Raised(error) => tracing::warn!(
                target: "roomkit::hooks",
                hook = %spec.name,
                error = %error.message,
                "an observer hook raised"
            ),
            HookOutcome::TimedOut => {
                tracing::warn!(target: "roomkit::hooks", hook = %spec.name, "an observer hook timed out");
                drop(self.emit(CoreEvent::hook_timeout(
                    room_id,
                    spec.name.clone(),
                    trigger,
                    spec.timeout.as_secs_f64(),
                )));
            }
        }
    }

    /// Changes the configuration operations start from, unless `change`
    /// fails; an operation already running keeps the one it started with.
    fn try_change_config<T, E>(
        &self,
        change: impl FnOnce(&mut KitConfig) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut current = write(&self.config);
        let mut next = KitConfig::clone(&current);
        let changed = change(&mut next)?;
        *current = Arc::new(next);
        Ok(changed)
    }
}

fn read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}
