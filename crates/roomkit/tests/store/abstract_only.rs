//! A store implementing what Python's `ConversationStore` makes abstract
//! and nothing else, over the in-memory store: the trait's provided
//! methods serve the kit, as Python's base class serves a store that
//! overrides none of them (RFC §14.1). `get_event_by_idempotency_key` among
//! them reads no event back (`None`), a store that cannot resolve a key.

use crate::abstract_only_store::AbstractOnly;
use pretty_assertions::assert_eq;
use std::future::{Future, ready};
use std::sync::Arc;

use crate::abstract_only_store::RewriteHold;
use roomkit::model::{
    ChannelCapabilities, ChannelId, ChannelType, EditContent, EventType, IdentityId,
    InboundMessage, ParticipantId, ProviderResult, Room, RoomEvent, RoomId, TextContent, Timestamp,
    Verification, VerificationRequest,
};
use roomkit::providers::telegram::TelegramProvider;
use roomkit::testing::{
    EchoAgent, EchoAgentOptions, RecordingTransport, RecordingTransportOptions,
};
use roomkit::{
    AttachChannelOptions, ChannelError, ConversationStore, CreateRoomOptions,
    ProcessInboundOptions, RoomKit, RoomKitOptions, SendEventOptions, StoreError, TransportChannel,
    TransportChannelOptions, TransportProvider, store,
};

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room_id() -> RoomId {
    RoomId::new("room_1").unwrap()
}

/// A kit on the store, with `room_1` binding an SMS transport and an echo
/// agent.
async fn sms_and_agent() -> (RoomKit<AbstractOnly>, RecordingTransport) {
    let kit = RoomKit::new(RoomKitOptions::with_store(AbstractOnly::default()));
    let sms = RecordingTransport::new(
        channel("sms"),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    );
    let agent = EchoAgent::new(
        channel("ai"),
        "You said: ",
        EchoAgentOptions { quote: true },
    );
    kit.register_channel(sms.clone()).unwrap();
    kit.register_channel(agent).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room_id()),
        ..Default::default()
    })
    .await
    .unwrap();
    for bound in ["sms", "ai"] {
        kit.attach_channel(&room_id(), &channel(bound), AttachChannelOptions::default())
            .await
            .unwrap();
    }
    (kit, sms)
}

/// `text` from Alice's number on SMS, with the idempotency key `key`.
fn keyed(text: &str, key: &str) -> InboundMessage {
    let mut message = InboundMessage::new(channel("sms"), "+15551234567", TextContent::new(text));
    message.idempotency_key = Some(key.to_owned());
    message
}

/// RFC §13.4, Python's pipeline: a store that holds a key and cannot read
/// its event back answers a redelivery as a blocked duplicate, never
/// processed again: no second event, no second answer.
#[tokio::test]
async fn seen_key_without_event_reads_blocked() {
    let (kit, sms) = sms_and_agent().await;
    let routed = || ProcessInboundOptions {
        room_id: Some(room_id()),
        ..Default::default()
    };
    let count = async || {
        kit.store()
            .get_event_count(&room_id(), store::GetEventCountOptions::default())
            .await
            .unwrap()
    };
    kit.process_inbound(keyed("Bonjour", "SM1"), routed())
        .await
        .unwrap();
    let before = count().await;
    let again = kit
        .process_inbound(keyed("Bonjour", "SM1"), routed())
        .await
        .unwrap();
    let after = count().await;
    kit.close().await.unwrap();
    assert_eq!(
        (
            (again.duplicate, again.blocked, again.reason.as_deref()),
            again.event.is_none(),
            sms.texts(),
            after - before
        ),
        (
            (true, true, Some("duplicate")),
            true,
            vec!["You said: Bonjour".to_owned()],
            0
        )
    );
}

/// RFC §13.4, Python's `send_event`: a direct injection whose key the
/// store holds, its event unread, is not processed again: the call returns
/// the event it injected, nothing stored, nothing delivered.
#[tokio::test]
async fn a_direct_injection_of_a_seen_key_is_not_stored_again() {
    let (kit, sms) = sms_and_agent().await;
    let options = || SendEventOptions {
        idempotency_key: Some("WS1".to_owned()),
        ..SendEventOptions::default()
    };
    let count = async || {
        kit.store()
            .get_event_count(&room_id(), store::GetEventCountOptions::default())
            .await
            .unwrap()
    };
    kit.send_event(
        &room_id(),
        &channel("sms"),
        TextContent::new("Hi"),
        options(),
    )
    .await
    .unwrap();
    let before = count().await;
    let again = kit
        .send_event(
            &room_id(),
            &channel("sms"),
            TextContent::new("Hi"),
            options(),
        )
        .await;
    let after = count().await;
    kit.close().await.unwrap();
    assert_eq!(
        (
            again.map(|event| event.idempotency_key),
            after - before,
            sms.texts().len()
        ),
        (Ok(Some("WS1".to_owned())), 0, 1)
    );
}

/// The provided reads serve a conversation: a message naming no room is
/// routed to the room whose binding names its sender, through the
/// provided `find_room_id_by_binding`, and answered there; the room's
/// register of authors is kept by the provided private state, in the
/// room's metadata.
#[tokio::test]
async fn a_store_of_the_abstract_methods_alone_serves_a_conversation() {
    let (kit, sms) = sms_and_agent().await;
    let mut binding = kit
        .store()
        .get_binding(&room_id(), &channel("sms"))
        .await
        .unwrap()
        .unwrap();
    binding.participant_id = Some(ParticipantId::new("+15551234567").unwrap());
    kit.store().update_binding(binding).await.unwrap();
    let routed = kit
        .process_inbound(keyed("Bonjour", "SM1"), ProcessInboundOptions::default())
        .await
        .unwrap();
    let register = kit
        .store()
        .get_private_state(&room_id(), "author_register")
        .await
        .unwrap();
    kit.close().await.unwrap();
    assert_eq!(
        (
            routed.event.map(|event| event.room_id),
            sms.texts(),
            register.is_some()
        ),
        (Some(room_id()), vec!["You said: Bonjour".to_owned()], true)
    );
}

/// RFC §14.1, Python's base class: a store that overrides neither
/// `room_exists`, `binding_exists` nor `get_timeline` answers them through
/// `get_room`, `get_binding` and `list_events`, as the in-memory store
/// answers them.
#[tokio::test]
async fn the_provided_reads_answer_through_the_abstract_ones() {
    let (kit, _sms) = sms_and_agent().await;
    kit.process_inbound(
        keyed("Bonjour", "SM1"),
        ProcessInboundOptions {
            room_id: Some(room_id()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let store = kit.store();
    let other = RoomId::new("room_2").unwrap();
    let exists = (
        store.room_exists(&room_id()).await.unwrap(),
        store.room_exists(&other).await.unwrap(),
        store
            .binding_exists(&room_id(), &channel("sms"))
            .await
            .unwrap(),
        store
            .binding_exists(&room_id(), &channel("email"))
            .await
            .unwrap(),
    );
    let read = store::GetTimelineOptions {
        newest_first: true,
        limit: 1,
        ..Default::default()
    };
    let timeline = store.get_timeline(&room_id(), read.clone()).await.unwrap();
    let held = store.store.get_timeline(&room_id(), read).await.unwrap();
    kit.close().await.unwrap();
    assert_eq!((exists, timeline), ((true, false, true, false), held));
}

/// Python's base class: a store that does not override
/// `add_event_auto_index` gives the event the room's count of rows as its
/// index, through `get_event_count` and `add_event`.
#[tokio::test]
async fn the_provided_auto_index_takes_the_room_s_count() {
    let (kit, _sms) = sms_and_agent().await;
    kit.process_inbound(
        keyed("Bonjour", "SM1"),
        ProcessInboundOptions {
            room_id: Some(room_id()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let store = kit.store();
    let count = store
        .get_event_count(&room_id(), store::GetEventCountOptions::default())
        .await
        .unwrap();
    let mut event = RoomEvent::new(
        room_id(),
        roomkit::model::EventSource::new(channel("sms"), ChannelType::SMS),
        TextContent::new("added"),
    );
    event.index = 99;
    let added = store.add_event_auto_index(&room_id(), event).await.unwrap();
    kit.close().await.unwrap();
    assert_eq!(added.index, count);
}

/// An event of `room_1` from SMS saying `text`.
fn said(text: &str) -> RoomEvent {
    RoomEvent::new(
        room_id(),
        roomkit::model::EventSource::new(channel("sms"), ChannelType::SMS),
        TextContent::new(text),
    )
}

/// The store over `room_1`, with `said(text)` committed; the event as
/// committed.
async fn with_said(text: &str) -> (AbstractOnly, RoomEvent) {
    let store = AbstractOnly::default();
    store.create_room(Room::new(room_id())).await.unwrap();
    let options = store::CommitEventOptions::default();
    let event = store
        .commit_event(&room_id(), said(text), options)
        .await
        .unwrap();
    (store, event)
}

/// `results`, a channel's delivery result in the serialized form.
fn results(status: &str) -> roomkit::model::Metadata {
    serde_json::from_value(serde_json::json!({ "sms": { "status": status } })).unwrap()
}

/// Python: `tests/test_store_binding_contract.py::test_the_default_delivery_record_writes_the_results_or_says_it_cannot`.
/// The default record writes the results through `update_event`, which a
/// store writing the row as given lets it do; over one keeping the stored
/// results it fails, nothing written, rather than record nothing.
#[tokio::test]
async fn the_default_delivery_record_writes_the_results_or_says_it_cannot() {
    let (keeps, kept) = with_said("hi").await;
    let refused = keeps
        .record_delivery_results(&room_id(), &kept.id, results("failed"))
        .await;
    let unwritten = keeps.get_event(&kept.id).await.unwrap().unwrap();

    let (mut as_given, given) = with_said("hi").await;
    as_given.writes_the_row_as_given = true;
    as_given
        .record_delivery_results(&room_id(), &given.id, results("failed"))
        .await
        .unwrap();
    let written = as_given.get_event(&given.id).await.unwrap().unwrap();

    assert!(
        matches!(&refused, Err(StoreError::Value(message)) if message.contains("override record_delivery_results")),
        "{refused:?}"
    );
    assert_eq!(
        (unwritten.delivery_results, written.delivery_results),
        (roomkit::model::Metadata::new(), results("failed"))
    );
}

/// Python: `tests/test_store_binding_contract.py::test_the_default_target_write_keeps_the_recorded_results`.
/// A change's target written through the provided method keeps the
/// delivery results recorded on the row since its copy was read.
#[tokio::test]
async fn the_default_target_write_keeps_the_recorded_results() {
    let (store, read_before) = with_said("v1").await;
    store
        .store
        .record_delivery_results(&room_id(), &read_before.id, results("failed"))
        .await
        .unwrap();
    let mut edited = read_before.clone();
    edited.content = TextContent::new("changed").into();

    store
        .write_change_target(&room_id(), edited.clone())
        .await
        .unwrap();

    let after = store.get_event(&read_before.id).await.unwrap().unwrap();
    assert_eq!(
        (after.content, after.delivery_results),
        (edited.content, results("failed"))
    );
}

/// Python: `tests/test_store_binding_contract.py::test_the_default_target_write_marks_a_deleted_target_s_edits`.
/// The provided method marks a deleted target's edits, told by their
/// content's target, a row typed otherwise that carries an edit included;
/// a target the room lacks is not found.
#[tokio::test]
async fn the_default_target_write_marks_a_deleted_target_s_edits() {
    let (store, target) = with_said("v1").await;
    let edit_content = EditContent::new(target.id.clone(), TextContent::new("v2"));
    let mut edit = said("edit");
    edit.r#type = EventType::Edit;
    edit.content = edit_content.clone().into();
    let mut untyped = said("untyped");
    untyped.content = edit_content.into();
    let options = store::CommitEventOptions::default;
    let edit = store
        .commit_event(&room_id(), edit, options())
        .await
        .unwrap();
    let untyped = store
        .commit_event(&room_id(), untyped, options())
        .await
        .unwrap();
    let mut deleted = target.clone();
    deleted.metadata.insert("deleted".to_owned(), true.into());

    store
        .write_change_target(&room_id(), deleted)
        .await
        .unwrap();
    let missing = store.write_change_target(&room_id(), said("nowhere")).await;

    let mut marks = Vec::new();
    for row in [&edit, &untyped] {
        let read = store.get_event(&row.id).await.unwrap().unwrap();
        marks.push(read.metadata.get("deleted").cloned());
    }
    assert_eq!(
        (
            marks,
            missing.map_err(|error| matches!(error, StoreError::EventNotFound(_)))
        ),
        (vec![Some(true.into()), Some(true.into())], Err(true))
    );
}

/// Python: `tests/test_store_binding_contract.py::test_a_room_is_written_if_it_still_holds_what_the_write_was_computed_from`,
/// on the provided method: a room is written only while it holds the
/// status, the pause and the last activity the write was computed from, its
/// counters kept.
#[tokio::test]
async fn the_default_conditional_room_write_holds_to_what_it_read() {
    let (store, _event) = with_said("hi").await;
    let stored = store.get_room(&room_id()).await.unwrap().unwrap();
    let mut closed = Room::new(room_id());
    closed.status = roomkit::model::RoomStatus::Closed;
    let last = stored.timers.last_activity_at;

    let refused = store
        .update_room_if(closed.clone(), stored.status, stored.paused_at, None)
        .await
        .unwrap();
    let written = store
        .update_room_if(closed, stored.status, stored.paused_at, last)
        .await
        .unwrap();

    assert_eq!(
        (refused, written.map(|room| (room.status, room.event_count))),
        (None, Some((roomkit::model::RoomStatus::Closed, 1)))
    );
}

/// Python: `tests/test_identity_verification.py::test_a_store_without_verification_refuses_by_name`.
/// A store that keeps no verifications refuses each of their operations,
/// naming itself, as Python's `_verification_unsupported` (RFC §11.7,
/// Level 2): a kit that reads them meets the refusal, never an empty answer.
#[tokio::test]
async fn a_store_without_verification_refuses_by_name() {
    let store = AbstractOnly::default();
    let alice = IdentityId::new("alice").unwrap();
    let instant = Timestamp::UNIX_EPOCH;
    let request = VerificationRequest::new(
        "req-1",
        alice.clone(),
        room_id(),
        channel("sms"),
        "link",
        "hash",
        instant,
        instant,
        instant,
        3,
    );
    let refusals = [
        store
            .put_verification(Verification::new(alice.clone()))
            .await
            .err(),
        store
            .get_verification(&alice, store::GetVerificationOptions::default())
            .await
            .err(),
        store.list_verifications_in_force().await.err(),
        store
            .create_verification_request(request.clone())
            .await
            .err(),
        store.get_verification_request("req-1").await.err(),
        store.update_verification_request(request).await.err(),
    ];
    let refusal = || {
        StoreError::Value(
            "AbstractOnly does not store identity verifications (RFC §11.7)".to_owned(),
        )
    };
    assert_eq!(refusals, [(); 6].map(|()| Some(refusal())));
}

/// Python: `tests/test_verification_lifecycle.py::test_a_kit_whose_store_keeps_no_verification_still_starts`.
/// Resuming the verifications in force never stops a kit from starting: a
/// store that keeps none (RFC §11.7 is Level 2) has none to resume.
#[tokio::test]
async fn a_kit_whose_store_keeps_no_verification_still_starts() {
    let kit = RoomKit::new(RoomKitOptions::with_store(AbstractOnly::default()));

    kit.start().await.unwrap();

    assert_eq!(
        kit.store()
            .get_room(&RoomId::new("nope").unwrap())
            .await
            .unwrap(),
        None
    );
    kit.close().await.unwrap();
}

/// A Telegram stand-in whose every send leaves the platform message `m1`.
struct Platform;

impl TelegramProvider for Platform {
    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let mut result = ProviderResult::new(true);
        result.provider_message_id = Some("m1".to_owned());
        ready(Ok(result))
    }
}

// Python: tests/test_native_changes.py::test_a_store_whose_record_rewrites_
// the_event_loses_no_edit_meanwhile[default-record] (RMK-2456, RFC §5.13). A
// store on the provided record reads the event and writes it back whole, and
// says it does not write the map alone: the ids a set keeps are written under
// the room lock once the set has left its place, so an edit committed
// meanwhile is never written over. Written under the claim, it was.
#[tokio::test]
async fn a_store_on_the_provided_record_loses_no_edit_committed_meanwhile() {
    let hold = Arc::new(RewriteHold::default());
    let store = AbstractOnly {
        writes_the_row_as_given: true,
        hold: Some(Arc::clone(&hold)),
        ..AbstractOnly::default()
    };
    let kit = RoomKit::new(RoomKitOptions::with_store(store));
    let source = RecordingTransport::new(
        channel("in"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(source).unwrap();
    let capabilities = ChannelCapabilities {
        supports_edit: true,
        supports_delete: true,
        changes_by_provider_message_id: true,
        ..ChannelCapabilities::default()
    };
    let platform = TransportChannel::new(
        channel("tg"),
        ChannelType::TELEGRAM,
        TransportChannelOptions {
            provider: Some(TransportProvider::telegram(Platform)),
            capabilities: Some(capabilities),
            ..TransportChannelOptions::default()
        },
    );
    kit.register_channel(platform).unwrap();
    let create = CreateRoomOptions {
        room_id: Some(room_id()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room_id(), &channel("in"), AttachChannelOptions::default())
        .await
        .unwrap();
    let mut metadata = roomkit::model::Metadata::new();
    metadata.insert("telegram_chat_id".to_owned(), "9".into());
    let attach = AttachChannelOptions {
        metadata,
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id(), &channel("tg"), attach)
        .await
        .unwrap();
    let as_u1 = |event_type| SendEventOptions {
        event_type,
        participant_id: Some(ParticipantId::new("u1").unwrap()),
        ..SendEventOptions::default()
    };

    let hello = tokio::spawn({
        let kit = kit.clone();
        async move {
            kit.send_event(
                &room_id(),
                &channel("in"),
                TextContent::new("Hello"),
                as_u1(EventType::Message),
            )
            .await
        }
    });
    hold.recording.notified().await;
    let events = kit
        .store()
        .list_events(&room_id(), store::ListEventsOptions::default())
        .await
        .unwrap();
    let target = events.into_iter().find(|e| e.r#type == EventType::Message);
    let target = target.unwrap();
    let edit = EditContent::new(target.id.clone(), TextContent::new("Hi"));
    kit.send_event(&room_id(), &channel("in"), edit, as_u1(EventType::Edit))
        .await
        .unwrap();
    hello.await.unwrap().unwrap();
    let stored = kit.store().get_event(&target.id).await.unwrap().unwrap();
    kit.close().await.unwrap();

    assert_eq!(stored.content, TextContent::new("Hi").into());
}
