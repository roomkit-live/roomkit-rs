//! Runs one conformance scenario on the tokio runtime and compares what it
//! did (roomkit-specs `conformance/README.md`): the setup is made before
//! anything is recorded, the steps run in order, the kit is left to go idle,
//! and what the run produced is normalized and matched against the
//! scenario's expectations.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use roomkit::model::{ChannelId, ChannelType, RoomId};
use roomkit::realtime::{
    EphemeralCallback, EphemeralEvent, EphemeralEventType, InMemoryRealtime, RealtimeBackend,
    RealtimeFuture,
};
use roomkit::{
    ConversationStore, InboundRoomRouter, RoomKitOptions, RouteOptions, RouterFuture,
    SubscribeRoomOptions,
};
use serde_json::{Value, json};
use tokio::task::JoinHandle;

use crate::calls;
use crate::compare::compare;
use crate::identity::{self, RunSlot};
use crate::normalize::Observed;
use crate::run::{Check, Run, Scope, lock};

/// A router answering every routed message with one room (README,
/// `kit.router`), once held at its gate when it has one.
struct ScriptedRouter {
    room: Option<RoomId>,
    gate: Option<String>,
    run: RunSlot,
}

impl InboundRoomRouter for ScriptedRouter {
    fn route<'a>(
        &'a self,
        channel_id: &'a ChannelId,
        channel_type: &'a ChannelType,
        options: RouteOptions,
    ) -> RouterFuture<'a> {
        let room = self.room.clone();
        Box::pin(async move {
            if let Some(run) = self
                .run
                .run()
                .filter(|run| run.recording.load(Ordering::SeqCst))
            {
                lock(&run.observed).router_calls.push(json!({
                    "channel_id": channel_id,
                    "channel_type": channel_type,
                    "participant_id": options.participant_id,
                    "channel_data": options.channel_data,
                    "organization_id": options.organization_id,
                    "identity_id": options.identity.map(|identity| identity.id),
                }));
            }
            if let (Some(gate), Some(run)) = (&self.gate, self.run.run()) {
                run.gates.hold(gate).await;
            }
            Ok(room)
        })
    }
}

/// The in-memory delivery backend a scenario's `setup.kit` names (README,
/// "Setup"), its bounds in milliseconds and counts.
fn delivery_backend(kit: &Value) -> Option<crate::redelivering_queue::Queue> {
    let spec = kit.get("delivery_backend")?;
    let defaults = roomkit::InMemoryDeliveryBackendOptions::default();
    let millis = |key: &str| spec[key].as_u64().map(Duration::from_millis);
    let count = |key: &str| spec[key].as_u64().and_then(|n| usize::try_from(n).ok());
    let options = roomkit::InMemoryDeliveryBackendOptions {
        retry_delay: millis("retry_delay_ms").unwrap_or(defaults.retry_delay),
        max_retry_delay: millis("max_retry_delay_ms").unwrap_or(defaults.max_retry_delay),
        max_queue_size: count("max_queue_size").unwrap_or(defaults.max_queue_size),
        max_dead_letter_size: count("max_dead_letter_size")
            .unwrap_or(defaults.max_dead_letter_size),
    };
    let memory = roomkit::InMemoryDeliveryBackend::new(options).ok()?;
    Some(crate::redelivering_queue::Queue::new(
        memory,
        spec["redelivers_acknowledged"] == true,
    ))
}

/// The kit's options a scenario's setup names, over `options`: its
/// chain-depth limit, its `process_timeout`, its router, its inbound rate
/// limit and its persistence policy.
fn kit_options<S: ConversationStore>(
    mut options: RoomKitOptions<S>,
    kit: &Value,
    slot: &RunSlot,
    telemetry: Option<&Arc<roomkit::telemetry::MockTelemetryProvider>>,
) -> RoomKitOptions<S> {
    options.telemetry = telemetry.cloned().map(|recorder| {
        if kit["injects_context"] == true {
            Arc::new(crate::telemetry_calls::InjectingTelemetry(recorder)).into()
        } else {
            recorder.into()
        }
    });
    if let Some(names) = kit.get("error_classes") {
        let names: Vec<crate::channel_verbs::turn_errors::FixtureClass> =
            serde_json::from_value(names.clone()).unwrap();
        options.error_classes = crate::channel_verbs::turn_errors::classes(&names);
    }
    if let Some(router) = kit.get("router") {
        // A malformed answer is a broken fixture, never the default router.
        let answer = router.get("room_id").unwrap();
        let room: Option<RoomId> = serde_json::from_value(answer.clone()).unwrap();
        options.inbound_router = Some(Arc::new(ScriptedRouter {
            room,
            gate: kit["router"]["gate"].as_str().map(str::to_owned),
            run: slot.clone(),
        }));
    }
    if let Some(depth) = kit["max_chain_depth"].as_u64() {
        options.max_chain_depth = u32::try_from(depth).unwrap_or(u32::MAX);
    }
    if let Some(timeout) = kit["process_timeout_ms"].as_u64() {
        options.process_timeout = Duration::from_millis(timeout);
    }
    if let Some(grace) = kit["close_grace_ms"].as_u64() {
        options.close_grace = Duration::from_millis(grace);
    }
    if let Some(runner) = crate::task_runner::task_runner(kit) {
        options.task_runner = Some(runner);
    }
    if let Some(limit) = kit.get("inbound_rate_limit") {
        // A limit the model refuses is a broken fixture, as Python's runner
        // raises on it.
        options.inbound_rate_limit = Some(serde_json::from_value(limit.clone()).unwrap());
    }
    if let Some(policy) = kit.get("persistence_policy") {
        // A policy naming a type the model lacks is a broken fixture, as
        // Python's runner raises on it.
        options.persistence_policy = Some(serde_json::from_value(policy.clone()).unwrap());
    }
    let options = identity::kit_options(options, kit, slot);
    let options = crate::verification_calls::kit_options(options, kit);
    let options = crate::media::kit_options(options, kit, slot);
    crate::locks::kit_options(options, kit)
}

/// Per room, the answer's text its realtime was handed.
type TextEvents = Arc<Mutex<BTreeMap<String, Vec<Value>>>>;

/// The kit's in-memory realtime backend (README, `kit.realtime`): its queue
/// bound, each publication held at its `publish_gate` first, and the
/// answer's text it is handed, a room minted during the scenario included,
/// which nothing could subscribe to ahead (README: `text_events`).
struct ScriptedRealtime {
    realtime: InMemoryRealtime,
    recorded: Option<TextEvents>,
    publish_gate: Option<String>,
    run: RunSlot,
}

impl ScriptedRealtime {
    fn of(spec: &Value, recorded: Option<TextEvents>, run: &RunSlot) -> Self {
        let mut options = roomkit::realtime::InMemoryRealtimeOptions::default();
        if let Some(bound) = spec["max_queue_size"].as_u64() {
            options.max_queue_size = usize::try_from(bound).unwrap_or(usize::MAX);
        }
        Self {
            realtime: InMemoryRealtime::new(options),
            recorded,
            publish_gate: spec["publish_gate"].as_str().map(str::to_owned),
            run: run.clone(),
        }
    }
}

impl RealtimeBackend for ScriptedRealtime {
    fn publish<'a>(
        &'a self,
        channel: &'a str,
        event: EphemeralEvent,
    ) -> RealtimeFuture<'a, Result<(), roomkit::ChannelError>> {
        Box::pin(async move {
            // Once the steps start: the setup's publications go on.
            if let (Some(gate), Some(run)) = (&self.publish_gate, self.run.run())
                && run.recording.load(Ordering::SeqCst)
                && !run.torn_down.load(Ordering::SeqCst)
            {
                run.gates.hold(gate).await;
            }
            if let Some(recorded) = &self.recorded
                && event.r#type == EphemeralEventType::TextDelta
            {
                lock(recorded)
                    .entry(event.room_id.to_string())
                    .or_default()
                    .push(Value::Object(event.data.clone()));
            }
            self.realtime.publish(channel, event).await
        })
    }

    fn subscribe<'a>(
        &'a self,
        channel: &'a str,
        callback: EphemeralCallback,
    ) -> RealtimeFuture<'a, String> {
        self.realtime.subscribe(channel, callback)
    }

    fn unsubscribe<'a>(&'a self, subscription_id: &'a str) -> RealtimeFuture<'a, bool> {
        self.realtime.unsubscribe(subscription_id)
    }
}

/// Runs `scenario`; returns every mismatch with its expectations.
pub(crate) async fn run(scenario: &Value) -> Vec<String> {
    run_with(scenario, RunSlot::default(), None, std::convert::identity).await
}

/// Use the same steps and assertions with the supplied turn transport.
/// A worker's model obtains its observation sink through the shared weak slot.
pub(crate) async fn run_with(
    scenario: &Value,
    slot: RunSlot,
    workers: Option<Arc<dyn crate::run::WorkerControl>>,
    configure: impl FnOnce(RoomKitOptions<crate::Store>) -> RoomKitOptions<crate::Store>,
) -> Vec<String> {
    // The store's file, when it has one, goes once the run is over; another
    // process opens it too.
    let setup = scenario.get("setup").cloned().unwrap_or_default();
    let backend = delivery_backend(&setup["kit"]);
    let queue = backend.clone();
    let (strategies, default) = match crate::strategy_calls::strategies(&setup, &slot) {
        Ok(read) => read,
        Err(problem) => return vec![format!("setup: {problem}")],
    };
    let held = match crate::held_ends::HeldEnds::of(&setup, &slot, workers.is_some()) {
        Ok(held) => held,
        Err(problem) => return vec![format!("setup: {problem}")],
    };
    let mut shared_store = None;
    let text_events = TextEvents::default();
    let telemetry = (setup["kit"]["telemetry"] == true)
        .then(|| Arc::new(roomkit::telemetry::MockTelemetryProvider::default()));
    let (kit, store_file) = crate::new_kit(|mut options| {
        shared_store = Some(Arc::clone(&options.store));
        let recorded = scenario["expect"]
            .get("text_events")
            .map(|_| Arc::clone(&text_events));
        if recorded.is_some() || setup["kit"].get("realtime").is_some() {
            let realtime = ScriptedRealtime::of(&setup["kit"]["realtime"], recorded, &slot);
            options.realtime = Some(Arc::new(realtime));
        }
        let options = kit_options(options, &setup["kit"], &slot, telemetry.as_ref());
        let mut options = crate::delivery_strategy::kit_delivery(options, &setup["kit"], queue);
        options.orchestration = default;
        crate::held_ends::carry(configure(options), held)
    })
    .await;
    let Some(store) = shared_store else {
        return vec!["setup: the kit took no store".to_owned()];
    };
    declare_store(&store, &setup["kit"]);
    let snapshot_store = crate::observer_store(&store, &store_file).await;
    let mut run = Run::new(kit, store, snapshot_store, scenario);
    run.workers = workers;
    run.clock = crate::clock::of(&setup, run.kit());
    if let Some(recorder) = telemetry {
        lock(&run.telemetry).insert("owner".to_owned(), recorder);
    }
    let run = Arc::new(run);
    slot.set(&run);
    *lock(&run.backend) = backend;
    *lock(&run.strategies) = strategies;
    if let Err(problem) = set_up(&run, &setup).await {
        run.mcp.close().await;
        return vec![format!("setup: {problem}")];
    }
    for process in setup["processes"].as_array().into_iter().flatten() {
        let id = process["id"].as_str().unwrap_or_default();
        if let Err(problem) = open_process(&run, &setup, &store_file, id, false).await {
            return vec![format!("setup: process {id}: {problem}")];
        }
    }
    if let Err(problem) = subscribe_rooms(&run, scenario, &setup).await {
        return vec![format!("setup: {problem}")];
    }
    crate::platform::mark(&run);
    run.recording.store(true, Ordering::SeqCst);
    let mut step_outcomes = Vec::new();
    for (position, step) in scenario["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if let Some(name) = step["restart_process"].as_str() {
            if let Err(problem) = open_process(&run, &setup, &store_file, name, true).await {
                run.problem(problem);
            }
            continue;
        }
        step_outcomes.extend(run_step(&run, step, &format!("steps[{position}]")).await);
    }
    run.idle().await;
    // A fault no call took tested nothing (README, "Steps").
    for problem in run.store().faults().untaken() {
        run.problem(problem);
    }
    if records_ephemerals(scenario) || scenario["expect"].get("subscribers").is_some() {
        settle_ephemerals(&run).await;
    }
    // The runner's own reads read what a store the kit closed holds.
    run.store().faults().reopen();
    let mut observed = observe(&run, step_outcomes).await;
    run.torn_down.store(true, Ordering::SeqCst);
    for kit in run.open_kits() {
        kit.close().await.unwrap();
    }
    collect_conference_close(&run, &mut observed);
    if run.store().faults().owned_by("integrator") {
        // Its owner closes a store the kit left open.
        run.store().close_owned().await;
    }
    close_fixtures(&run, &mut observed).await;
    run.observer_store().close().await;
    observed.text_events = std::mem::take(&mut *lock(&text_events));
    let mut found = lock(&run.problems).clone();
    found.extend(compare(&run, scenario, &observed));
    found
}

fn collect_conference_close(run: &Run, observed: &mut Observed) {
    if run.has_conference {
        // The Python fixture retains hook reports through the final kit close.
        let mut tail = lock(&run.observed);
        observed.hook_order.append(&mut tail.hook_order);
        for (name, mut calls) in std::mem::take(&mut tail.hooks) {
            observed.hooks.entry(name).or_default().append(&mut calls);
        }
    }
}

/// Closes the agents' MCP servers, then reads what they were sent and
/// what the fixture processes reported, once each ended (README,
/// `mcp_calls`, `mcp_listings`, `processes`).
async fn close_fixtures(run: &Run, observed: &mut Observed) {
    run.mcp.close().await;
    observed.mcp_calls = run.mcp.calls();
    observed.mcp_listings = run.mcp.listings();
    observed.processes = run.fixtures.observe().await;
    run.fixtures.close();
}

/// What the setup says of the kit's store: its faults declared
/// (`kit.store_faults`), its cursor traced (`kit.store_spans`), who owns it
/// (`kit.store_owner`).
fn declare_store(store: &crate::Store, kit: &Value) {
    if kit["store_voice_reservations"] == false {
        store.disable_voice_reservations();
    }
    // The ownership fixture wraps the store with the same operation gates.
    if kit["store_faults"] == Value::Bool(true) || kit["store_owner"].is_string() {
        store.faults().declare();
    }
    if kit["store_spans"] == Value::Bool(true) {
        store.cursor_spans().declare();
    }
    if let Some(owner) = kit["store_owner"].as_str() {
        store.faults().own(owner);
    }
}

async fn subscribe_rooms(run: &Arc<Run>, scenario: &Value, setup: &Value) -> Result<(), String> {
    if records_ephemerals(scenario) {
        for room in setup["rooms"].as_array().into_iter().flatten() {
            subscribe_thinking(run, room["id"].as_str().unwrap_or_default()).await?;
        }
    }
    Ok(())
}

/// Open a new configured connection to the same store and turn network.
async fn open_process(
    run: &Arc<Run>,
    setup: &Value,
    store_file: &crate::StoreLocation,
    id: &str,
    restart: bool,
) -> Result<(), String> {
    if restart {
        if let Some(workers) = &run.workers {
            workers
                .close_process_workers(id)
                .await
                .map_err(|error| error.to_string())?;
        }
        let previous = run.kit_of(&json!({"call":"close", "kit":id}))?;
        if !run.process_is_closed(id) {
            previous.close().await.map_err(|error| error.to_string())?;
        }
    }
    let connection = run
        .workers
        .as_ref()
        .map(|workers| workers.connection(id, restart))
        .transpose()
        .map_err(|error| error.to_string())?;
    let process = setup["processes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|process| process["id"] == id)
        .cloned()
        .unwrap_or_default();
    let kit = if process["store"] == "own" {
        crate::process_kit_of_its_own(connection, &process)
    } else {
        crate::process_kit(
            &run.store(),
            store_file,
            run.kit().lock_manager(),
            connection,
            &process,
        )
        .await
    };
    for channel in setup["channels"].as_array().into_iter().flatten() {
        calls::register_process_channel(run, &kit, id, channel)?;
    }
    run.add_process(id.to_owned(), kit);
    Ok(())
}

/// `options` with what a process of `setup.processes` names for its own
/// kit (README, `processes`): its identity verification policy and the
/// grace its close gives its running work, `close_grace_ms`.
pub(crate) fn process_options<S>(options: RoomKitOptions<S>, process: &Value) -> RoomKitOptions<S> {
    let mut options = crate::verification_calls::kit_options(options, process);
    if let Some(grace) = process["close_grace_ms"].as_u64() {
        options.close_grace = Duration::from_millis(grace);
    }
    options
}

async fn set_up(run: &Arc<Run>, setup: &Value) -> Result<(), String> {
    if setup["kit"]["scoring"] == true {
        crate::kit_executor::scorer()
            .attach(run.kit())
            .map_err(|e| e.to_string())?;
    }
    run.capture.setup(&setup["capture_sources"])?;
    run.auditors
        .set_up(&setup["session_auditor"], &setup["audit_files"], run.kit())?;
    run.mcp.connect(&setup["channels"], &run.fixtures).await?;
    for channel in setup["channels"].as_array().into_iter().flatten() {
        calls::register_channel(run, channel)?
            .map_err(|error| format!("register {channel}: {error}"))?;
    }
    if let Some(workers) = &run.workers {
        workers
            .start_all()
            .await
            .map_err(|error| error.to_string())?;
    }
    crate::member_calls::store_identities(run, &setup["identities"]).await?;
    for room in setup["rooms"].as_array().into_iter().flatten() {
        if let Err(error) = calls::create_room(run, room, None).await? {
            return Err(format!("create {room}: {error}"));
        }
        calls::patch_store_metadata(run, room).await?;
        for binding in room["bindings"].as_array().into_iter().flatten() {
            calls::attach_binding(run, room, binding).await?;
        }
        for participant in room["participants"].as_array().into_iter().flatten() {
            calls::add_participant(run, room, participant).await?;
        }
        crate::room_calls::seed_status(run, room).await?;
    }
    for hook in setup["hooks"].as_array().into_iter().flatten() {
        calls::register_hook(run, hook)?.map_err(|error| format!("register {hook}: {error}"))?;
    }
    for hook in setup["identity_hooks"].as_array().into_iter().flatten() {
        identity::register_identity_hook(run, hook)
            .map_err(|error| format!("register {hook}: {error}"))?;
    }
    for handler in setup["event_handlers"].as_array().into_iter().flatten() {
        crate::scripted::register_event_handler(run, handler)?;
    }
    for source in setup["sources"].as_array().into_iter().flatten() {
        crate::sources::attach(run, source)
            .await?
            .map_err(|error| format!("attach source: {error}"))?;
    }
    // Entered, as Python's `async with` starts its delivery backend.
    run.kit()
        .start()
        .await
        .map_err(|error| format!("start: {error}"))?;
    run.idle().await;
    Ok(())
}

/// Runs `work`, telling `started` once its first poll returned: it ran to
/// its first wait, or to its end.
async fn first_polled<T>(
    work: impl Future<Output = T>,
    started: tokio::sync::oneshot::Sender<()>,
) -> T {
    let mut work = std::pin::pin!(work);
    let mut started = Some(started);
    std::future::poll_fn(move |cx| {
        let polled = work.as_mut().poll(cx);
        if let Some(started) = started.take() {
            let _ = started.send(());
        }
        polled
    })
    .await
}

/// Starts the caller and lets it run to its first wait before the next step.
async fn start_background(run: &Arc<Run>, call: Value, label: &str) {
    let (started, starting) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(first_polled(caller(Arc::clone(run), call), started));
    lock(&run.background).insert(label.to_owned(), handle);
    let _ = starting.await;
}

/// A background call's caller: the call, then, with `after_gate`, the
/// caller's own work past it, held at that gate (README, Steps).
async fn caller(run: Arc<Run>, call: Value) -> Value {
    let after = call["after_gate"].as_str().map(str::to_owned);
    let outcome = run.invoke(call, Scope::default()).await;
    if let Some(gate) = after {
        run.gates.hold(&gate).await;
    }
    outcome
}

fn pending(run: &Run, label: &str) -> bool {
    lock(&run.background)
        .get(label)
        .is_some_and(|caller| !caller.is_finished())
}

async fn control_pending(run: &Arc<Run>, step: &Value, label: &str, path: &str) {
    if !pending(run, label) {
        run.problem(format!("{path}: no pending background call {label}"));
        return;
    }
    if step.get("cancel").is_some() {
        let caller = lock(&run.background).remove(label);
        if let Some(caller) = caller {
            caller.abort();
            // The caller's future must drop before a later step opens any gate.
            drop(caller.await);
        }
    } else {
        start_background(
            run,
            json!({"call": "close"}),
            step["as"].as_str().unwrap_or_default(),
        )
        .await;
    }
}

/// Starts the kit's close on a runtime of its own, waits until it reaches
/// `gate`, then drops that runtime, as a process's end cuts every task: the
/// shutdown is cut itself (README, "Steps", `close_cut_at`).
async fn close_cut_at(run: &Arc<Run>, gate: &str, path: &str) {
    run.closed(&json!({ "call": "close" }));
    let (kit, waiting, gate) = (run.kit().clone(), Arc::clone(run), gate.to_owned());
    let reached = tokio::task::spawn_blocking(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return false;
        };
        let reached = runtime.block_on(async move {
            tokio::spawn(async move { drop(kit.close().await) });
            waiting.gates.wait_for(&gate).await
        });
        drop(runtime);
        reached
    })
    .await;
    if !matches!(reached, Ok(true)) {
        run.problem(format!("{path}: the close never reached its gate"));
    }
}

async fn wait_at_gate(run: &Run, step: &Value, gate: &str, path: &str) {
    let times = step["times"]
        .as_u64()
        .map_or(1, |times| usize::try_from(times).unwrap_or(usize::MAX));
    if !run.gates.wait_for_times(gate, times).await {
        run.problem(format!("{path}: no call reached the gate {gate}"));
        return;
    }
    if let Some(earlier) = step["after"].as_str()
        && !run.gates.reached_after(gate, earlier)
    {
        run.problem(format!("{path}: {gate} did not follow {earlier}"));
    }
    if let Some(label) = step["pending"].as_str()
        && !pending(run, label)
    {
        run.problem(format!("{path}: no pending background call {label}"));
    }
}

/// Runs one step; returns the outcomes of the calls it made, in order.
async fn run_step(run: &Arc<Run>, step: &Value, path: &str) -> Vec<Value> {
    let mut outcomes = Vec::new();
    let mut check = |path: String, expect: Option<&Value>, outcome: Value| {
        outcomes.push(outcome.clone());
        lock(&run.checks).push(Check {
            path,
            expect: expect.cloned(),
            outcome,
        });
    };
    if let Some(label) = step["cancel"]
        .as_str()
        .or(step["close_while_pending"].as_str())
    {
        control_pending(run, step, label, path).await;
        return outcomes;
    }
    if let Some(gate) = step["close_cut_at"].as_str() {
        close_cut_at(run, gate, path).await;
        return outcomes;
    }
    if step.get("call").is_some() {
        if step.get("background") == Some(&Value::Bool(true)) {
            start_background(run, step.clone(), step["as"].as_str().unwrap_or_default()).await;
            return outcomes;
        }
        let outcome = run.invoke(step.clone(), Scope::default()).await;
        check(path.to_owned(), step.get("expect"), outcome);
    } else if let Some(label) = step["await"].as_str() {
        let handle = lock(&run.background).remove(label);
        let outcome = match handle {
            Some(handle) => handle
                .await
                .unwrap_or_else(|_| json!({ "result": null, "error": { "name": "<panicked>" } })),
            None => json!({ "result": null, "error": { "name": "<no such call>" } }),
        };
        check(path.to_owned(), step.get("expect"), outcome);
    } else if let Some(calls) = step["concurrent"].as_array() {
        let handles: Vec<JoinHandle<Value>> = calls
            .iter()
            .map(|call| tokio::spawn(run.invoke(call.clone(), Scope::default())))
            .collect();
        for (position, (call, handle)) in calls.iter().zip(handles).enumerate() {
            let outcome = handle
                .await
                .unwrap_or_else(|_| json!({ "result": null, "error": { "name": "<panicked>" } }));
            check(
                format!("{path}.concurrent[{position}]"),
                call.get("expect"),
                outcome,
            );
        }
    } else if let Some(gate) = step["wait_for"].as_str() {
        wait_at_gate(run, step, gate, path).await;
    } else if step["wait_for_lock"].is_string() {
        let room = run
            .resolve(step["wait_for_lock"].clone(), &Scope::default())
            .await;
        let room_id = room.as_str().unwrap_or_default();
        let waiters = step["waiters"]
            .as_u64()
            .map_or(1, |waiters| usize::try_from(waiters).unwrap_or(usize::MAX));
        if !wait_for_lock(run, room_id, waiters).await {
            run.problem(format!(
                "{path}: {waiters} calls never waited for {room_id}'s lock"
            ));
        }
    } else if let Some(releases) = step["lock_releases"].as_str() {
        if !crate::locks::set_lock_releases(run.kit(), releases) {
            run.problem(format!(
                "{path}: a lock_releases step needs setup.kit.lock_manager"
            ));
        }
    } else if step.get("store_fault").is_some() {
        arm_store_fault(run, step, path).await;
    } else if let Some(gate) = step["open"].as_str() {
        run.gates.open(gate);
    } else if let Some(channel) = step["acp_disconnect"].as_str() {
        let pipe = lock(&run.acp_pipes).get(channel).cloned();
        if let Some(pipe) = pipe {
            pipe.close().await;
        } else {
            run.problem(format!("{path}: no scripted ACP transport for {channel}"));
        }
    } else if step.get("idle").is_some() {
        run.idle().await;
    } else if step["under_lock"].is_string() {
        let calls = step["do"].as_array().cloned().unwrap_or_default();
        let made = under_lock(run, step, path).await;
        for (position, (call, outcome)) in calls.iter().zip(made).enumerate() {
            check(
                format!("{path}.do[{position}]"),
                call.get("expect"),
                outcome,
            );
        }
    }
    outcomes
}

/// Arms a fault on the kit's store for the next call it matches (README,
/// "Steps", `store_fault`), held at the run's gates.
async fn arm_store_fault(run: &Arc<Run>, step: &Value, path: &str) {
    let room_id = match step.get("room_id") {
        Some(room) => run
            .resolve(room.clone(), &Scope::default())
            .await
            .as_str()
            .map(str::to_owned),
        None => None,
    };
    let weak = Arc::downgrade(run);
    let holds_at_gate: crate::store_faults::Hold = Arc::new(move |gate: String| {
        let weak = Weak::clone(&weak);
        Box::pin(async move {
            if let Some(run) = weak.upgrade() {
                run.gates.hold(&gate).await;
            }
        })
    });
    if let Err(problem) = run.store().faults().arm(step, path, room_id, holds_at_gate) {
        run.problem(problem);
    }
}

/// Makes an `under_lock` step's calls under the room lock the host takes
/// from the kit's lock manager, outside any pass (README, "Steps", RFC
/// §13.5), each waited for, then releases the lock, once a call reached
/// the step's `until` gate when it names one: their outcomes, in order.
async fn under_lock(run: &Arc<Run>, step: &Value, path: &str) -> Vec<Value> {
    let room = run
        .resolve(step["under_lock"].clone(), &Scope::default())
        .await;
    let Ok(room_id) = RoomId::new(room.as_str().unwrap_or_default()) else {
        run.problem(format!("{path}: no room id {room}"));
        return Vec::new();
    };
    let manager = run.kit().lock_manager();
    let lock = match manager.locked(&room_id).await {
        Ok(lock) => lock,
        Err(error) => {
            run.problem(format!(
                "{path}: the lock of {room_id} was refused: {error}"
            ));
            return Vec::new();
        }
    };
    let mut outcomes = Vec::new();
    for call in step["do"].as_array().into_iter().flatten() {
        outcomes.push(run.invoke(call.clone(), Scope::default()).await);
    }
    if let Some(gate) = step["until"].as_str()
        && !run.gates.wait_for(gate).await
    {
        run.problem(format!(
            "{path}: no call reached the gate {gate} while the host held {room_id}'s lock"
        ));
    }
    if let Err(error) = lock.release().await {
        run.problem(format!(
            "{path}: releasing the lock of {room_id} failed: {error}"
        ));
    }
    outcomes
}

/// Waits until `waiters` calls wait for the lock of the room `room_id`:
/// whether they did within the gates' bound.
async fn wait_for_lock(run: &Arc<Run>, room_id: &str, waiters: usize) -> bool {
    let Ok(room_id) = RoomId::new(room_id) else {
        return false;
    };
    let kit = run.kit();
    let waited = async {
        while roomkit::testing::room_lock_waiters(kit, &room_id) < waiters {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(crate::scripted::GATE_BOUND, waited)
        .await
        .is_ok()
}

/// Whether the scenario expects what a room's subscribers read of a turn's
/// reasoning or of its tool calls (README: `thinking_events`, `tool_events`).
/// Waits until the realtime backend's own tasks, on any of the runtime's
/// workers, have handed the subscribers what was published: what they read
/// holds still over 20 checks a millisecond apart, within two seconds.
async fn settle_ephemerals(run: &Arc<Run>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let (mut read, mut still) = (run.ephemerals_read(), 0);
    while still < 20 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let now = run.ephemerals_read();
        if now == read {
            still += 1;
        } else {
            (read, still) = (now, 0);
        }
    }
}

fn records_ephemerals(scenario: &Value) -> bool {
    [
        "thinking_events",
        "tool_events",
        "custom_events",
        "presence_events",
    ]
    .iter()
    .any(|kind| scenario["expect"].get(kind).is_some())
}

/// Records the room's thinking and tool call events, for a scenario that
/// expects them.
async fn subscribe_thinking(run: &Arc<Run>, room: &str) -> Result<(), String> {
    let id = RoomId::new(room).map_err(|e| e.to_string())?;
    let (recorder, room) = (Arc::downgrade(run), room.to_owned());
    let record = move |event: EphemeralEvent| {
        let (recorder, room) = (Weak::clone(&recorder), room.clone());
        async move {
            let tool = matches!(
                event.r#type,
                EphemeralEventType::ToolCallStart
                    | EphemeralEventType::ToolCallEnd
                    | EphemeralEventType::ToolCallDelta
            );
            let thinking = matches!(
                event.r#type,
                EphemeralEventType::ThinkingStart
                    | EphemeralEventType::ThinkingDelta
                    | EphemeralEventType::ThinkingEnd
            );
            let presence = matches!(
                event.r#type,
                EphemeralEventType::PresenceOnline | EphemeralEventType::PresenceOffline
            );
            let custom = event.r#type == EphemeralEventType::Custom;
            let Some(run) = recorder
                .upgrade()
                .filter(|_| thinking || tool || custom || presence)
            else {
                return;
            };
            if presence {
                run.record_presence_event(
                    &room,
                    json!({"type": event.r#type, "user_id": event.user_id}),
                );
                return;
            }
            if custom {
                run.record_custom_event(&room, json!({"room_id": event.room_id, "channel_id": event.channel_id, "data": event.data}));
                return;
            }
            let mut read = event.data;
            read.insert("type".to_owned(), json!(event.r#type));
            if tool {
                run.record_tool_event(&room, Value::Object(read));
            } else {
                run.record_thinking_event(&room, Value::Object(read));
            }
        }
    };
    let options = SubscribeRoomOptions::default();
    let subscribed = run.kit().subscribe_room(&id, record, options).await;
    subscribed.map(drop).map_err(|e| e.to_string())
}

async fn observe(run: &Arc<Run>, step_outcomes: Vec<Value>) -> Observed {
    let store = run.observer_store();
    let rooms = crate::room_queries::all_rooms(run).await.unwrap();
    let mut timelines = Vec::new();
    for room in &rooms {
        timelines.push((room.id.to_string(), run.timeline(room.id.as_str()).await));
    }
    let mut observed = std::mem::take(&mut *lock(&run.observed));
    observed.steps = step_outcomes;
    observed.provider_sends = crate::platform::sends(run);
    let mut problems = Vec::new();
    let models = lock(&run.models).clone();
    let dialects = lock(&run.chat_dialects).clone();
    for (channel, model) in &models {
        let mut requests = match dialects.get(channel) {
            None => crate::agents::requests(model),
            Some(dialect) => {
                crate::agents::requests_on_the_wire(model, dialect).unwrap_or_else(|problem| {
                    problems.push(format!("models.{channel}: {problem}"));
                    Vec::new()
                })
            }
        };
        if let Some(methods) = lock(&run.model_methods).get(channel) {
            for (request, method) in requests.iter_mut().zip(lock(methods).iter()) {
                request["method"] = json!(method);
            }
        }
        observed.models.insert(channel.clone(), requests);
    }
    for (channel, pipe) in lock(&run.acp_pipes).iter() {
        observed
            .acp_prompts
            .insert(channel.clone(), lock(&pipe.attempts).clone());
    }
    collect_acp_permissions(run, &mut observed);
    collect_acp_mcp(run, &mut observed);
    collect_acp_context(run, &mut observed);
    for (channel, wire) in lock(&run.acp_wires).iter() {
        let received = lock(wire).clone();
        observed.acp_wire.insert(channel.clone(), received);
    }
    // What each fixture agent received, from its report (README, `acp.process`).
    for (channel, report) in lock(&run.acp_process_reports).iter() {
        let received = crate::processes::received(report);
        observed.acp_wire.insert(channel.clone(), received);
    }
    (observed.tool_audit, observed.session_audit) = run.auditors.observe(&mut problems);
    observed.own_audit = run.auditors.own_entries();
    lock(&run.problems).extend(problems);
    for ((room_key, timeline), room) in timelines.into_iter().zip(&rooms) {
        observed.timelines.insert(room_key.clone(), timeline);
        observed.rooms.insert(
            room_key.clone(),
            serde_json::to_value(room).unwrap_or_default(),
        );
        let bindings = store.list_bindings(&room.id).await.unwrap();
        observed.bindings.insert(
            room_key.clone(),
            bindings
                .iter()
                .map(|binding| {
                    (
                        binding.channel_id.to_string(),
                        serde_json::to_value(binding).unwrap_or_default(),
                    )
                })
                .collect(),
        );
        let observations = store.list_observations(&room.id).await.unwrap();
        observed.observations.insert(
            room_key.clone(),
            observations
                .iter()
                .map(|o| serde_json::to_value(o).unwrap_or_default())
                .collect(),
        );
        let participants = store.list_participants(&room.id).await.unwrap();
        observed.participants.insert(
            room_key.clone(),
            participants
                .iter()
                .map(|p| serde_json::to_value(p).unwrap_or_default())
                .collect(),
        );
        let tasks = store
            .list_tasks(&room.id, roomkit::store::ListTasksOptions::default())
            .await
            .unwrap();
        observed.tasks.insert(
            room_key,
            tasks
                .iter()
                .map(|t| serde_json::to_value(t).unwrap_or_default())
                .collect(),
        );
    }
    observed
}

/// The room ids a scenario writes itself; any other room a run creates is
/// aliased.
pub(crate) fn literal_rooms(scenario: &Value) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for room in scenario["setup"]["rooms"].as_array().into_iter().flatten() {
        if let Some(id) = room["id"].as_str() {
            found.insert(id.to_owned());
        }
    }
    for part in [
        &scenario["steps"],
        &scenario["setup"]["hooks"],
        &scenario["setup"]["channels"],
    ] {
        walk_rooms(part, &mut found);
    }
    found
}

fn walk_rooms(value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(object) => {
            for (key, item) in object {
                if key == "room_id"
                    && let Some(room) = item.as_str()
                    && !room.starts_with('$')
                {
                    found.insert(room.to_owned());
                }
                if let (true, Some(room)) = (key == "room", item.get("id").and_then(Value::as_str))
                {
                    found.insert(room.to_owned());
                }
                walk_rooms(item, found);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| walk_rooms(item, found)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn collect_acp_permissions(run: &Run, observed: &mut Observed) {
    for (channel, calls) in lock(&run.external_handlers).iter() {
        observed
            .external_handlers
            .insert(channel.clone(), lock(calls).clone());
    }
    for (channel, calls) in lock(&run.acp_handlers).iter() {
        observed
            .acp_handlers
            .insert(channel.clone(), lock(calls).clone());
    }
    for (channel, pipe) in lock(&run.acp_pipes).iter() {
        observed
            .acp_permissions
            .insert(channel.clone(), lock(&pipe.permissions.received).clone());
    }
}

fn collect_acp_mcp(run: &Run, observed: &mut Observed) {
    for (channel, requests) in lock(&run.acp_mcp_requests).iter() {
        observed
            .acp_mcp_requests
            .insert(channel.clone(), lock(requests).clone());
    }
}

fn collect_acp_context(run: &Run, observed: &mut Observed) {
    for (channel, requests) in lock(&run.acp_context_requests).iter() {
        observed
            .acp_context_requests
            .insert(channel.clone(), lock(requests).clone());
    }
}
