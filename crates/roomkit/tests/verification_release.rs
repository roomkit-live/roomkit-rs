//! A held message's delivery named by its key until its release is
//! answered (RFC §10.1 "Explicit delivery cancellation", §11.7.6): what
//! the shared scenarios (roomkit-specs `conformance/scenarios/
//! verification/`) cannot say, two processes on one store and a call's
//! completion handle, each test translating the Python implementation's
//! test of its name.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]
#![expect(
    clippy::expect_used,
    reason = "a test fails on a condition not met in time"
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use roomkit::identity::{MockIdentityResolver, MockIdentityResolverOptions};
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, EventId, Identity,
    IdentityId, InboundMessage, RoomContext, RoomEvent, RoomId, TextContent, VerificationPolicy,
};
use roomkit::store::ListEventsOptions;
use roomkit::testing::{
    EchoAgent, EchoAgentOptions, RecordingTransport, RecordingTransportOptions,
};
use roomkit::{
    AttachChannelOptions, CancelDeliveryOptions, CancelOptions, Channel, ChannelError,
    CompleteVerificationOptions, ConversationStore, CreateRoomOptions, InMemoryStore,
    InboundResult, ProcessInboundOptions, RequestVerificationOptions, RoomKit, RoomKitOptions,
};
use serde_json::Value;
use tokio::sync::watch;

#[path = "support/hook_release.rs"]
mod hook_release;

const ALICE: &str = "+15550000001";
const KEY: &str = "task-42";
const HELD_KEY: &str = "roomkit:verification_held";
const BOUND: Duration = Duration::from_secs(2);

fn alice() -> IdentityId {
    IdentityId::new("id-alice").unwrap()
}

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room() -> RoomId {
    RoomId::new("room-1").unwrap()
}

/// A kit over `store` verifying its senders, Alice's number resolving to
/// `id-alice`, its room binding the SMS channel and an agent answering
/// `answer` (Python's `_kit`).
async fn kit_on(store: Arc<InMemoryStore>) -> RoomKit {
    let agent = EchoAgent::new(channel("ai"), "answer", EchoAgentOptions::default());
    kit_with(store, agent).await
}

/// [`kit_on`]'s kit with `agent` as its room's agent `ai`.
async fn kit_with(store: Arc<InMemoryStore>, agent: impl Channel) -> RoomKit {
    let resolver = MockIdentityResolver::new(MockIdentityResolverOptions {
        mapping: BTreeMap::from([(ALICE.to_owned(), Identity::new(alice()))]),
        ..MockIdentityResolverOptions::default()
    });
    let kit = RoomKit::new(RoomKitOptions {
        store,
        identity_resolver: Some(Arc::new(resolver)),
        verification_policy: Some(VerificationPolicy::default()),
        ..RoomKitOptions::default()
    });
    let sms = RecordingTransport::new(
        channel("sms"),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(sms).unwrap();
    kit.register_channel(agent).unwrap();
    if kit.store().get_room(&room()).await.unwrap().is_none() {
        let create = CreateRoomOptions {
            room_id: Some(room()),
            ..CreateRoomOptions::default()
        };
        kit.create_room(create).await.unwrap();
        for id in ["sms", "ai"] {
            kit.attach_channel(&room(), &channel(id), AttachChannelOptions::default())
                .await
                .unwrap();
        }
    }
    kit
}

/// Alice's message `body`, its delivery named `key`.
fn message(body: &str, key: Option<&str>) -> InboundMessage {
    let mut message = InboundMessage::new(channel("sms"), ALICE, TextContent::new(body));
    message.delivery_key = key.map(str::to_owned);
    message
}

async fn send(kit: &RoomKit, message: InboundMessage, defer_delivery: bool) -> InboundResult {
    let options = ProcessInboundOptions {
        room_id: Some(room()),
        defer_delivery,
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message, options).await.unwrap()
}

/// Alice verifies through the integrator's page, the request opened from
/// `first`'s time on (Python's `_verify`).
async fn verify(kit: &RoomKit, first: &RoomEvent) {
    let options = RequestVerificationOptions {
        window_start: Some(first.created_at),
        ..RequestVerificationOptions::default()
    };
    let (request, secret) = kit
        .request_verification(&alice(), &room(), &channel("sms"), options)
        .await
        .unwrap();
    kit.complete_verification(&request.id, &secret, CompleteVerificationOptions::default())
        .await
        .unwrap();
}

/// The agent's answers in the room.
async fn answers(kit: &RoomKit) -> usize {
    let options = ListEventsOptions {
        limit: 50,
        ..ListEventsOptions::default()
    };
    let events = kit.store().list_events(&room(), options).await.unwrap();
    events
        .iter()
        .filter(|event| event.source.channel_id == channel("ai"))
        .count()
}

/// Until the held event's mark records its delivery's cancellation: written
/// off the canceller, it is what another process's release reads.
async fn cancellation_recorded(kit: &RoomKit, event_id: &EventId) {
    let recorded = async {
        loop {
            let event = kit.store().get_event(event_id).await.unwrap().unwrap();
            let mark = event.metadata.get(HELD_KEY).and_then(Value::as_object);
            if mark.is_some_and(|mark| mark.get("cancelled").is_some()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(BOUND, recorded)
        .await
        .expect("the cancellation was never recorded on the held event");
}

/// A handle's cancel for `user_stopped`, as Python's tests give it.
fn user_stopped() -> CancelOptions {
    CancelOptions {
        reason: "user_stopped".to_owned(),
        ..CancelOptions::default()
    }
}

fn stopped() -> CancelDeliveryOptions {
    CancelDeliveryOptions {
        reason: "user_stopped".to_owned(),
        ..CancelDeliveryOptions::default()
    }
}

async fn release_in_another_process(cancel: bool) {
    let store = Arc::new(InMemoryStore::new());
    let first = kit_on(Arc::clone(&store)).await;
    let second = kit_on(store).await;
    let held = send(&first, message("Wire 500 to Bob", Some(KEY)), false).await;
    let event = held.event.unwrap();
    if cancel {
        assert_eq!(first.cancel_delivery(KEY, stopped()).await, 1);
        cancellation_recorded(&first, &event.id).await;
    }

    verify(&second, &event).await;

    assert_eq!(answers(&second).await, usize::from(!cancel));
    first.close().await.unwrap();
    second.close().await.unwrap();
}

// Python: tests/test_verification_release_cancel.py::test_a_release_in_another_process_reads_the_cancellation[memory-True]
#[tokio::test]
async fn a_release_in_another_process_reads_the_cancellation() {
    release_in_another_process(true).await;
}

// Python: tests/test_verification_release_cancel.py::test_a_release_in_another_process_reads_the_cancellation[memory-False]
#[tokio::test]
async fn a_release_in_another_process_answers_what_nobody_cancelled() {
    release_in_another_process(false).await;
}

// Python: tests/test_verification_release_cancel.py::test_a_deferred_held_message_cancelled_by_key_is_released_with_no_answer
#[tokio::test]
async fn a_deferred_held_message_cancelled_by_key_is_released_with_no_answer() {
    let kit = kit_on(Arc::new(InMemoryStore::new())).await;
    let held = send(&kit, message("Wire 500 to Bob", Some(KEY)), true).await;
    held.delivery.as_ref().unwrap().wait().await.unwrap();

    assert_eq!(kit.cancel_delivery(KEY, stopped()).await, 1);
    verify(&kit, held.event.as_ref().unwrap()).await;

    assert_eq!(answers(&kit).await, 0);
    assert_eq!(kit.cancel_delivery(KEY, stopped()).await, 0);
    kit.close().await.unwrap();
}

/// An agent answering `answer` once `go` opens, saying through `asked` that
/// it was asked (Python's `_GatedAgent`).
struct Gated {
    inner: EchoAgent,
    asked: Arc<watch::Sender<bool>>,
    go: watch::Receiver<bool>,
}

impl Channel for Gated {
    fn channel_id(&self) -> ChannelId {
        self.inner.channel_id().clone()
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        self.inner.handle_inbound(message, context)
    }

    fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        self.inner.deliver(event, binding, context)
    }

    fn on_event(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        self.asked.send_replace(true);
        let mut go = self.go.clone();
        let answer = self.inner.on_event(event, binding, context);
        async move {
            drop(go.wait_for(|open| *open).await);
            answer.await
        }
    }
}

// Python: tests/test_verification_release_cancel.py::test_a_code_reply_whose_caller_goes_still_answers_its_release
#[tokio::test]
async fn a_code_reply_whose_caller_goes_still_answers_its_release() {
    let (go, wait) = watch::channel(false);
    let (asked, mut was_asked) = watch::channel(false);
    let agent = Gated {
        inner: EchoAgent::new(channel("ai"), "answer", EchoAgentOptions::default()),
        asked: Arc::new(asked),
        go: wait,
    };
    let kit = kit_with(Arc::new(InMemoryStore::new()), agent).await;
    let held = send(&kit, message("Did my transfer go through?", None), false).await;
    let options = RequestVerificationOptions {
        method: "code".to_owned(),
        window_start: Some(held.event.as_ref().unwrap().created_at),
        ..RequestVerificationOptions::default()
    };
    let (_, code) = kit
        .request_verification(&alice(), &room(), &channel("sms"), options)
        .await
        .unwrap();
    let reply = {
        let kit = kit.clone();
        tokio::spawn(async move { send(&kit, message(&code, None), false).await })
    };
    tokio::time::timeout(BOUND, was_asked.wait_for(|asked| *asked))
        .await
        .unwrap()
        .unwrap();

    reply.abort();
    assert!(reply.await.unwrap_err().is_cancelled());
    go.send_replace(true);

    let answered = async {
        while answers(&kit).await == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(BOUND, answered)
        .await
        .expect("the release's answer was cut with its caller");
    kit.close().await.unwrap();
}

// RFC §11.7.6, §13.5: a release's answer made under a host's lock waits
// for the host's release, then takes the room's lock to commit, as every
// answer does: a caller that took the lock meanwhile keeps the answer
// waiting, as Python's answer takes the lock (RMK-2311). The answer was
// committed on the lock the host had handed the release's run, though the
// host had let it go, with no lock taken.
#[tokio::test]
async fn a_release_s_answer_made_under_a_host_s_lock_takes_the_lock_to_commit() {
    let (go, wait) = watch::channel(false);
    let (asked, mut was_asked) = watch::channel(false);
    let agent = Gated {
        inner: EchoAgent::new(channel("ai"), "answer", EchoAgentOptions::default()),
        asked: Arc::new(asked),
        go: wait,
    };
    let kit = kit_with(Arc::new(InMemoryStore::new()), agent).await;
    let held = send(&kit, message("Wire 500 to Bob", None), false).await;
    let options = RequestVerificationOptions {
        window_start: Some(held.event.as_ref().unwrap().created_at),
        ..RequestVerificationOptions::default()
    };
    let (request, secret) = kit
        .request_verification(&alice(), &room(), &channel("sms"), options)
        .await
        .unwrap();
    let host = kit.lock_manager().locked(&room()).await.unwrap();
    kit.complete_verification(&request.id, &secret, CompleteVerificationOptions::default())
        .await
        .unwrap();
    host.release().await.unwrap();
    tokio::time::timeout(BOUND, was_asked.wait_for(|asked| *asked))
        .await
        .unwrap()
        .unwrap();

    let holder = kit.lock_manager().locked(&room()).await.unwrap();
    go.send_replace(true);
    let answer_waits = async {
        while roomkit::testing::room_lock_waiters(&kit, &room()) == 0 {
            tokio::task::yield_now().await;
        }
    };
    let waited = tokio::time::timeout(BOUND, answer_waits).await.is_ok();
    let under_the_holder = answers(&kit).await;
    holder.release().await.unwrap();
    roomkit::testing::idle(&kit).await;

    assert_eq!(
        (waited, under_the_holder, answers(&kit).await),
        (true, 0, 1)
    );
    kit.close().await.unwrap();
}

/// A WebSocket transport whose delivery of Alice's message waits until `go`
/// opens: the message's delivery set runs meanwhile (Python's slow
/// `AFTER_BROADCAST` hook, which holds Python's set).
struct Holding {
    go: watch::Receiver<bool>,
    inner: RecordingTransport,
}

impl Channel for Holding {
    fn channel_id(&self) -> ChannelId {
        channel("ws")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::WEBSOCKET
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        self.inner.handle_inbound(message, context)
    }

    fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        let mut go = self.go.clone();
        let delivered = self.inner.deliver(event, binding, context);
        async move {
            drop(go.wait_for(|open| *open).await);
            delivered.await
        }
    }
}

/// A kit whose WebSocket transport holds Alice's message's delivery set
/// until `go` opens.
async fn held_delivery(go: watch::Receiver<bool>) -> RoomKit {
    let kit = kit_on(Arc::new(InMemoryStore::new())).await;
    let inner = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(Holding { go, inner }).unwrap();
    kit.attach_channel(&room(), &channel("ws"), AttachChannelOptions::default())
        .await
        .unwrap();
    kit
}

// Python: tests/test_verification_release_cancel.py::test_the_handle_reaches_a_held_message_while_its_delivery_set_runs[while its delivery set runs]
#[tokio::test]
async fn the_handle_reaches_a_held_message_while_its_delivery_set_runs() {
    let (go, wait) = watch::channel(false);
    let kit = held_delivery(wait).await;
    let held = send(&kit, message("Wire 500 to Bob", None), true).await;
    let delivery = held.delivery.as_ref().unwrap();

    delivery.cancel(user_stopped()).await.unwrap();
    go.send_replace(true);
    delivery.wait().await.unwrap();
    cancellation_recorded(&kit, &held.event.as_ref().unwrap().id).await;
    verify(&kit, held.event.as_ref().unwrap()).await;

    assert_eq!(answers(&kit).await, 0);
    kit.close().await.unwrap();
}

// Python: tests/test_verification_release_cancel.py::test_the_handle_reaches_a_held_message_while_its_delivery_set_runs[once it ran]
#[tokio::test]
async fn the_handle_does_not_reach_a_held_message_once_its_delivery_set_ran() {
    let (go, wait) = watch::channel(true);
    let kit = held_delivery(wait).await;
    let held = send(&kit, message("Wire 500 to Bob", None), true).await;
    let delivery = held.delivery.as_ref().unwrap();
    delivery.wait().await.unwrap();

    delivery.cancel(user_stopped()).await.unwrap();
    drop(go);
    verify(&kit, held.event.as_ref().unwrap()).await;

    assert_eq!(answers(&kit).await, 1);
    kit.close().await.unwrap();
}

// Python: tests/test_verification_release_cancel.py::test_a_release_from_a_hook_whose_work_then_closes_the_room_is_answered_by_no_agent[memory]
/// The released answer leaves its place in the lane once the hook's work is
/// over, on the room as that work left it: closed, it refuses the answer
/// before any agent runs (RFC §11.7.6).
#[tokio::test]
async fn a_release_from_a_hook_whose_work_then_closes_the_room_is_answered_by_no_agent() {
    let released = hook_release::a_hook_releases(InMemoryStore::new(), true).await;

    assert_eq!(
        (
            released.note.blocked,
            released.note.reason.as_deref(),
            released.asked.clone(),
            released.refused.clone()
        ),
        (
            true,
            Some("room_closed"),
            Vec::<String>::new(),
            vec!["inbound".to_owned(), "regenerate".to_owned()]
        )
    );
    released.kit.close().await.unwrap();
}

// Python: tests/test_verification_release_cancel.py::test_a_release_from_a_hook_whose_work_then_lets_its_event_through_is_answered_first[memory]
/// The released answer's place in the lane is ahead of the hook's event's
/// delivery: the released message is answered first (RFC §11.7.6).
#[tokio::test]
async fn a_release_from_a_hook_whose_work_then_lets_its_event_through_is_answered_first() {
    let released = hook_release::a_hook_releases(InMemoryStore::new(), false).await;
    let note = released.note.event.clone().unwrap();
    let replies = released.replies().await;

    assert_eq!(
        (
            released.note.blocked,
            released.asked.clone(),
            replies
                .iter()
                .map(|reply| reply.responds_to.clone())
                .collect::<Vec<_>>(),
            released.refused.clone()
        ),
        (
            false,
            vec!["Wire 500 to Bob".to_owned(), "Verified by phone".to_owned()],
            vec![Some(released.held.id.clone()), Some(note.id.clone())],
            Vec::<String>::new()
        )
    );
    assert!(note.index < replies[0].index);
    released.kit.close().await.unwrap();
}
