//! The JSON form of the model's records (docs/architecture.md, gap G-001).
//!
//! Each test writes a record's documented form in full, every field present,
//! and checks it both ways: the record serializes to it, and it parses back
//! to the record. A change to the form fails here first.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "the fixture helpers fail the test on a malformed fixture"
)]

use pretty_assertions::assert_eq;
use roomkit_core::model::hook::BlockOptions;
use roomkit_core::model::{
    Access, AgentResponsePolicy, AudioContent, ChannelBinding, ChannelCategory, ChannelData,
    ChannelDirection, ChannelId, ChannelMediaType, ChannelOutput, ChannelSet, ChannelType,
    Confidence, DeleteContent, DeleteType, DeliveryError, DeliveryResult, DeliveryResultStatus,
    EditContent, EditSource, EventContent, EventId, EventSource, EventStatus, EventType,
    HookResult, IdentificationStatus, Identity, InboundMessage, InjectedEvent, Latitude,
    LocationContent, Longitude, MediaContent, Metadata, Observation, ObservationId, Participant,
    ParticipantId, ParticipantRole, ParticipantStatus, RichContent, Room, RoomEvent, RoomId,
    RoomStatus, RoomTimers, SystemContent, Task, TaskId, TaskStatus, TemplateContent, TextContent,
    Timestamp, ToolCallContent, VerificationStatus, VideoContent, Visibility,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

fn assert_json_form<T>(record: &T, form: &Value)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    assert_eq!(
        &serde_json::to_value(record).unwrap(),
        form,
        "serialized form"
    );
    assert_eq!(
        &serde_json::from_value::<T>(form.clone()).unwrap(),
        record,
        "parsed form"
    );
}

fn at(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn metadata(value: Value) -> Metadata {
    let Value::Object(map) = value else {
        panic!("metadata must be an object, got {value}");
    };
    map
}

fn room_id() -> RoomId {
    RoomId::new("room_1").unwrap()
}

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn full_event() -> RoomEvent {
    let mut source = EventSource::new(channel("sms"), ChannelType::SMS);
    source.participant_id = Some(ParticipantId::new("p_jean").unwrap());
    source.verification = Some(VerificationStatus::Unverified);
    source.external_id = Some("ext_9".to_owned());
    source.provider = Some("TwilioSMS".to_owned());
    source.raw_payload = metadata(json!({ "Body": "Bonjour" }));
    source.provider_message_id = Some("SM123".to_owned());

    let mut event = RoomEvent::at(
        EventId::new("evt_2").unwrap(),
        room_id(),
        EventType::Message,
        source,
        TextContent::new("Bonjour"),
        at("2026-10-22T14:03:00Z"),
    );
    event.status = EventStatus::Delivered;
    event.blocked_by = None;
    event.visibility = ChannelSet::new([channel("ws_advisor")])
        .map(Visibility::Channels)
        .unwrap();
    event.addressed_to = Some(vec![channel("ai")]);
    event.response_visibility = Some(Visibility::Transport);
    event.index = 4;
    event.chain_depth = 1;
    event.parent_event_id = Some(EventId::new("evt_0").unwrap());
    event.responds_to = Some(EventId::new("evt_1").unwrap());
    event.correlation_id = Some("crm_77".to_owned());
    event.idempotency_key = Some("msg_SM123".to_owned());
    event.metadata = metadata(json!({ "edited": false }));
    event.channel_data = ChannelData {
        thread_id: Some("1189".to_owned()),
        extra_data: metadata(json!({ "segments": 1 })),
        ..ChannelData::default()
    };
    event.delivery_results = Metadata::new();
    event
}

fn full_event_form() -> Value {
    json!({
        "id": "evt_2",
        "room_id": "room_1",
        "type": "message",
        "source": {
            "channel_id": "sms",
            "channel_type": "sms",
            "direction": "inbound",
            "participant_id": "p_jean",
            "verification": "unverified",
            "external_id": "ext_9",
            "provider": "TwilioSMS",
            "raw_payload": { "Body": "Bonjour" },
            "provider_message_id": "SM123",
        },
        "content": { "type": "text", "body": "Bonjour", "language": null },
        "status": "delivered",
        "blocked_by": null,
        "visibility": "ws_advisor",
        "addressed_to": ["ai"],
        "response_visibility": "transport",
        "index": 4,
        "chain_depth": 1,
        "parent_event_id": "evt_0",
        "responds_to": "evt_1",
        "correlation_id": "crm_77",
        "idempotency_key": "msg_SM123",
        "created_at": "2026-10-22T14:03:00Z",
        "metadata": { "edited": false },
        "channel_data": {
            "provider": null,
            "external_id": null,
            "thread_id": "1189",
            "extra": {},
            "segments": 1,
        },
        "delivery_results": {},
    })
}

#[test]
fn room_event() {
    assert_json_form(&full_event(), &full_event_form());
}

/// The `channel_data` Python writes for the event of `full_event_form()`
/// read with each `channel_data` below (`None`: the key absent), as roomkit
/// 6d7f6444 writes it back: `RoomEvent.model_validate_json(read)
/// .model_dump_json()` (RMK-2424). Its four members always, one not set as
/// `null`, then the keys no member names, in their order.
const PYTHON_CHANNEL_DATA: [(Option<&str>, &str); 5] = [
    (
        None,
        r#"{"provider":null,"external_id":null,"thread_id":null,"extra":{}}"#,
    ),
    (
        Some("{}"),
        r#"{"provider":null,"external_id":null,"thread_id":null,"extra":{}}"#,
    ),
    (
        Some(r#"{"thread_id":"1189"}"#),
        r#"{"provider":null,"external_id":null,"thread_id":"1189","extra":{}}"#,
    ),
    (
        Some(r#"{"segments":1,"carrier":"acme","route":{"hops":["edge-1"],"cost":0.5}}"#),
        r#"{"provider":null,"external_id":null,"thread_id":null,"extra":{},"segments":1,"carrier":"acme","route":{"hops":["edge-1"],"cost":0.5}}"#,
    ),
    (
        Some(
            r#"{"z_last":true,"provider":"sms-provider","external_id":"ext_9","thread_id":"1189","extra":{"k":"v"},"a_first":[1,null]}"#,
        ),
        r#"{"provider":"sms-provider","external_id":"ext_9","thread_id":"1189","extra":{"k":"v"},"z_last":true,"a_first":[1,null]}"#,
    ),
];

/// An event's channel data is read and written as Python's `ChannelData`,
/// byte for byte, whatever form it was read from (RMK-2424).
#[test]
fn an_event_s_channel_data_is_written_as_python_s() {
    for (read, python) in PYTHON_CHANNEL_DATA {
        let mut form = full_event_form();
        let members = form.as_object_mut().unwrap();
        members.shift_remove("channel_data");
        if let Some(read) = read {
            members.insert(
                "channel_data".to_owned(),
                serde_json::from_str(read).unwrap(),
            );
        }
        let event: RoomEvent = serde_json::from_value(form).unwrap();
        let written = serde_json::to_value(&event).unwrap();
        assert_eq!(
            serde_json::to_string(&written["channel_data"]).unwrap(),
            python,
            "read {read:?}"
        );
    }
    // Python's `ChannelData()` and `ChannelData(provider="sms-provider",
    // thread_id="1189", segments=2)`, built rather than read.
    let built = ChannelData {
        provider: Some("sms-provider".to_owned()),
        thread_id: Some("1189".to_owned()),
        extra_data: metadata(json!({ "segments": 2 })),
        ..ChannelData::default()
    };
    assert_eq!(
        (
            serde_json::to_string(&ChannelData::default()).unwrap(),
            serde_json::to_string(&built).unwrap()
        ),
        (
            r#"{"provider":null,"external_id":null,"thread_id":null,"extra":{}}"#.to_owned(),
            r#"{"provider":"sms-provider","external_id":null,"thread_id":"1189","extra":{},"segments":2}"#
                .to_owned()
        )
    );
}

/// A key given twice is read as its last value, at its first place, as
/// roomkit 47129c07 reads it: in an event's channel data as in a
/// `ChannelData` read alone (RMK-2424).
#[test]
fn a_key_given_twice_is_read_as_its_last_value() {
    let read = r#"{"thread_id":"a","segments":1,"thread_id":"b","segments":2}"#;
    let python = r#"{"provider":null,"external_id":null,"thread_id":"b","extra":{},"segments":2}"#;
    let committed = r#""channel_data":{"provider":null,"external_id":null,"thread_id":"1189","extra":{},"segments":1}"#;
    let event = serde_json::to_string(&full_event_form()).unwrap();
    assert!(event.contains(committed));
    let event: RoomEvent =
        serde_json::from_str(&event.replace(committed, &format!(r#""channel_data":{read}"#)))
            .unwrap();
    let alone: ChannelData = serde_json::from_str(read).unwrap();
    assert_eq!(
        (
            serde_json::to_string(&event.channel_data).unwrap(),
            serde_json::to_string(&alone).unwrap()
        ),
        (python.to_owned(), python.to_owned())
    );
}

/// An event giving a key twice: a direct `serde_json::from_str` refuses it,
/// as any model serde derives does, and `json::read` reads it as Python's
/// `RoomEvent.model_validate_json` does, the last value at the key's first
/// place, its channel data as `ChannelData` reads it alone (RMK-2470).
#[test]
fn an_event_giving_a_key_twice_is_read_as_python_by_the_shared_read_only() {
    let plain = serde_json::to_string(&full_event_form()).unwrap();
    let read = r#"{"thread_id":"a","segments":1,"thread_id":"b","segments":2}"#;
    let committed = r#""channel_data":{"provider":null,"external_id":null,"thread_id":"1189","extra":{},"segments":1}"#;
    let doubled = format!(r#"{{"id":"decoy",{}"#, plain.strip_prefix('{').unwrap())
        .replace(committed, &format!(r#""channel_data":{read}"#));
    let strict = serde_json::from_str::<RoomEvent>(&doubled).unwrap_err();
    let mut expected: RoomEvent = serde_json::from_str(&plain).unwrap();
    expected.channel_data = serde_json::from_str(read).unwrap();
    assert_eq!(
        (
            strict.to_string().split(" at ").next(),
            roomkit_core::json::read::<RoomEvent>(&doubled).ok()
        ),
        (Some("duplicate field `id`"), Some(expected))
    );
}

/// A key of `extra_data` named as a member is that member's, as roomkit
/// 47129c07's `ChannelData(**data)` takes it: written once, in the member's
/// place, over the field's value (Python reads the key written twice as its
/// last value), and read back as the member. A value the member does not
/// take fails the write, as Python's model refuses it (RMK-2424), and the
/// read of a channel data or of an event that holds it, naming the member
/// as Python's `ValidationError` names it (`channel_data.thread_id`), never
/// the value (RMK-2518).
#[test]
fn a_member_s_key_in_extra_data_is_written_as_that_member() {
    let thread = |id: &str| ChannelData {
        thread_id: Some(id.to_owned()),
        ..ChannelData::default()
    };
    let cases = [
        // The old map's mechanical migration: `extra_data.insert("thread_id", …)`.
        (
            ChannelData {
                extra_data: metadata(json!({ "thread_id": "1189" })),
                ..ChannelData::default()
            },
            r#"{"provider":null,"external_id":null,"thread_id":"1189","extra":{}}"#,
            thread("1189"),
        ),
        // The field and the key: Python reads `{"thread_id":"a",…,"thread_id":"b"}` as "b".
        (
            ChannelData {
                extra_data: metadata(json!({ "thread_id": "b" })),
                ..thread("a")
            },
            r#"{"provider":null,"external_id":null,"thread_id":"b","extra":{}}"#,
            thread("b"),
        ),
        (
            ChannelData {
                extra_data: metadata(json!({ "extra": { "k": "v" }, "segments": 2 })),
                ..ChannelData::default()
            },
            r#"{"provider":null,"external_id":null,"thread_id":null,"extra":{"k":"v"},"segments":2}"#,
            ChannelData {
                extra: metadata(json!({ "k": "v" })),
                extra_data: metadata(json!({ "segments": 2 })),
                ..ChannelData::default()
            },
        ),
    ];
    for (data, python, member) in cases {
        let written = serde_json::to_string(&data).unwrap();
        assert_eq!(
            (
                written.as_str(),
                serde_json::from_str::<ChannelData>(&written).unwrap()
            ),
            (python, member)
        );
    }
    let refusal = |name: &str, takes: &str, got: &str| {
        format!("channel data's key {name:?} is its member's, which takes {takes}, not {got}")
    };
    for (refused, message) in [
        (
            json!({ "thread_id": 5 }),
            refusal("thread_id", "a text or null", "a number"),
        ),
        (
            json!({ "provider": { "token": "s3cr3t" } }),
            refusal("provider", "a text or null", "an object"),
        ),
        (
            json!({ "extra": 5 }),
            refusal("extra", "an object", "a number"),
        ),
        (
            json!({ "extra": null }),
            refusal("extra", "an object", "null"),
        ),
    ] {
        let data = ChannelData {
            extra_data: metadata(refused.clone()),
            ..ChannelData::default()
        };
        assert_eq!(
            serde_json::to_string(&data).map_err(|error| error.to_string()),
            Err(message.clone()),
            "{refused}"
        );
        let mut event = full_event_form();
        event["channel_data"] = refused.clone();
        let read = (
            serde_json::from_value::<ChannelData>(refused.clone())
                .map_err(|error| error.to_string()),
            serde_json::from_value::<RoomEvent>(event).map_err(|error| error.to_string()),
        );
        assert_eq!(read, (Err(message.clone()), Err(message)), "{refused}");
    }
}

/// RFC §7.3: an empty visibility that reaches an event other than through
/// a door, a store's among others, reads as `none`, so that it restricts
/// rather than opens; the doors refuse it.
#[test]
fn a_room_event_s_empty_visibilities_read_none() {
    let mut form = full_event_form();
    form["visibility"] = json!("");
    form["response_visibility"] = json!(" ");
    let event: RoomEvent = serde_json::from_value(form).unwrap();
    let message = serde_json::from_value::<InboundMessage>(json!({
        "channel_id": "sms",
        "sender_id": "+15551234567",
        "content": { "type": "text", "body": "Hi" },
        "visibility": "",
    }));
    assert_eq!(
        (
            event.visibility,
            event.response_visibility,
            message.is_err()
        ),
        (Visibility::None, Some(Visibility::None), true)
    );
}

#[test]
fn room() {
    let mut room = Room::at(room_id(), at("2026-10-22T14:00:00Z"));
    room.organization_id = Some("org_1".to_owned());
    room.status = RoomStatus::Paused;
    room.updated_at = at("2026-10-22T14:30:00Z");
    room.paused_at = Some(at("2026-10-22T14:30:00Z"));
    room.timers = RoomTimers {
        inactive_after_seconds: Some(1800),
        closed_after_seconds: Some(86_400),
        last_activity_at: Some(at("2026-10-22T14:03:00Z")),
    };
    room.agent_response_policy = AgentResponsePolicy::AddressedOnly;
    room.metadata = metadata(json!({ "crm": "c_1" }));
    room.event_count = 5;
    room.latest_index = Some(4);
    room.delivered_index = 3;

    assert_json_form(
        &room,
        &json!({
            "id": "room_1",
            "organization_id": "org_1",
            "status": "paused",
            "created_at": "2026-10-22T14:00:00Z",
            "updated_at": "2026-10-22T14:30:00Z",
            "closed_at": null,
            "paused_at": "2026-10-22T14:30:00Z",
            "timers": {
                "inactive_after_seconds": 1800,
                "closed_after_seconds": 86400,
                "last_activity_at": "2026-10-22T14:03:00Z",
            },
            "agent_response_policy": "addressed_only",
            "metadata": { "crm": "c_1" },
            "event_count": 5,
            "latest_index": 4,
            "delivered_index": 3,
        }),
    );
}

#[test]
fn channel_binding() {
    let mut binding = ChannelBinding::at(
        channel("ws_advisor"),
        room_id(),
        ChannelType::WEBSOCKET,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        at("2026-10-22T14:00:00Z"),
    );
    binding.access = Access::ReadOnly;
    binding.muted = true;
    binding.visibility = Visibility::Transport;
    binding.participant_id = Some(ParticipantId::new("p_advisor").unwrap());
    binding.last_read_index = Some(3);
    binding.capabilities.media_types = [ChannelMediaType::Text, ChannelMediaType::Rich].into();
    binding.capabilities.max_length = Some(4096);
    binding.capabilities.supports_edit = true;
    binding.metadata = metadata(json!({ "persona": "formal" }));

    assert_json_form(
        &binding,
        &json!({
            "channel_id": "ws_advisor",
            "room_id": "room_1",
            "channel_type": "websocket",
            "category": "transport",
            "direction": "bidirectional",
            "access": "read_only",
            "muted": true,
            "output_muted": false,
            "visibility": "transport",
            "participant_id": "p_advisor",
            "group": false,
            "last_read_index": 3,
            "attached_at": "2026-10-22T14:00:00Z",
            "capabilities": {
                "media_types": ["text", "rich"],
                "max_length": 4096,
                "caption_max_length": null,
                "supports_rich_text": false,
                "supports_buttons": false,
                "max_buttons": null,
                "supports_cards": false,
                "supports_quick_replies": false,
                "supports_templates": false,
                "supports_media": false,
                "supported_media_types": [],
                "max_media_size_bytes": null,
                "supports_audio": false,
                "max_audio_duration_seconds": null,
                "supported_audio_formats": [],
                "supports_video": false,
                "max_video_duration_seconds": null,
                "supported_video_formats": [],
                "supports_threading": false,
                "supports_typing": false,
                "supports_read_receipts": false,
                "supports_reactions": false,
                "supports_edit": true,
                "supports_delete": false,
                "changes_by_provider_message_id": false,
                "custom": {},
            },
            "rate_limit": null,
            "retry_policy": null,
            "metadata": { "persona": "formal" },
        }),
    );
}

#[test]
fn participant() {
    let mut participant = Participant::at(
        ParticipantId::new("p_jean").unwrap(),
        room_id(),
        channel("sms"),
        at("2026-10-22T14:00:00Z"),
    );
    participant.display_name = Some("Jean Tremblay".to_owned());
    participant.role = ParticipantRole::Owner;
    participant.status = ParticipantStatus::Active;
    participant.identification = IdentificationStatus::Identified;
    participant.identity_id = Some("id_jean".parse().unwrap());
    participant.resolved_by = Some("auto".to_owned());

    assert_json_form(
        &participant,
        &json!({
            "id": "p_jean",
            "room_id": "room_1",
            "channel_id": "sms",
            "display_name": "Jean Tremblay",
            "role": "owner",
            "status": "active",
            "identification": "identified",
            "identity_id": "id_jean",
            "candidates": null,
            "connected_via": ["sms"],
            "external_id": null,
            "resolved_at": null,
            "resolved_by": "auto",
            "joined_at": "2026-10-22T14:00:00Z",
            "metadata": {},
        }),
    );
}

/// RFC §5.6: the addresses an identity uses are keyed by channel type.
#[test]
fn identity() {
    let mut identity = Identity {
        organization_id: Some("bank".to_owned()),
        ..Identity::new("id_jean".parse().unwrap())
    };
    identity.display_name = Some("Jean Tremblay".to_owned());
    identity.link(ChannelType::SMS, "+15551234567");
    identity.link(ChannelType::EMAIL, "jean@example.com");
    identity.external_id = Some("crm_42".to_owned());
    identity.email = Some("jean@example.com".to_owned());
    identity.external_ids = [("hubspot".to_owned(), "h_7".to_owned())].into();

    assert_json_form(
        &identity,
        &json!({
            "id": "id_jean",
            "organization_id": "bank",
            "display_name": "Jean Tremblay",
            "email": "jean@example.com",
            "phone": null,
            "channel_addresses": {
                "sms": ["+15551234567"],
                "email": ["jean@example.com"],
            },
            "external_id": "crm_42",
            "external_ids": { "hubspot": "h_7" },
            "metadata": {},
        }),
    );
}

#[test]
fn inbound_message() {
    let mut message =
        InboundMessage::new(channel("sms"), "+15551234567", TextContent::new("Bonjour"));
    message.idempotency_key = Some("msg_SM123".to_owned());
    message.addressed_to = Some(vec![channel("ai")]);
    message.response_visibility = Some(Visibility::Transport);

    assert_json_form(
        &message,
        &json!({
            "channel_id": "sms",
            "sender_id": "+15551234567",
            "content": { "type": "text", "body": "Bonjour", "language": null },
            "event_type": "message",
            "external_id": null,
            "thread_id": null,
            "parent_event_id": null,
            "idempotency_key": "msg_SM123",
            "raw_payload": {},
            "provider_message_id": null,
            "metadata": {},
            "visibility": "all",
            "addressed_to": ["ai"],
            "response_visibility": "transport",
            "chain_depth": 0,
            "standalone": false,
            "report": null,
            "silent": false,
            "delivery_key": null,
        }),
    );
}

#[test]
fn task_and_observation() {
    let mut task = Task::at(
        TaskId::new("task_1").unwrap(),
        room_id(),
        "Call the customer back",
        at("2026-10-22T14:03:00Z"),
    );
    task.status = TaskStatus::InProgress;
    task.assigned_to = Some("advisor_2".to_owned());
    let mut observation = Observation::at(
        ObservationId::new("obs_1").unwrap(),
        room_id(),
        channel("pii_scanner"),
        "SIN sent by SMS",
        at("2026-10-22T14:03:00Z"),
    );
    observation.category = Some("compliance_violation".to_owned());
    observation.confidence = Confidence::new(0.9).unwrap();

    assert_json_form(
        &(task, observation),
        &json!([
            {
                "id": "task_1",
                "room_id": "room_1",
                "title": "Call the customer back",
                "description": null,
                "assigned_to": "advisor_2",
                "status": "in_progress",
                "created_at": "2026-10-22T14:03:00Z",
                "metadata": {},
            },
            {
                "id": "obs_1",
                "room_id": "room_1",
                "channel_id": "pii_scanner",
                "content": "SIN sent by SMS",
                "category": "compliance_violation",
                "confidence": 0.9,
                "created_at": "2026-10-22T14:03:00Z",
                "metadata": {},
            },
        ]),
    );
}

#[test]
fn delivery_result() {
    let result = DeliveryResult {
        channel_id: channel("sms"),
        status: DeliveryResultStatus::Failed,
        provider_message_id: None,
        error: Some(DeliveryError {
            code: "no_recipient".to_owned(),
            message: "the binding names no recipient".to_owned(),
            retryable: false,
        }),
        retry_after: None,
        provider_result: None,
    };

    assert_json_form(
        &result,
        &json!({
            "channel_id": "sms",
            "status": "failed",
            "provider_message_id": null,
            "error": {
                "code": "no_recipient",
                "message": "the binding names no recipient",
                "retryable": false,
            },
            "retry_after": null,
            "provider_result": null,
        }),
    );
}

#[test]
fn channel_output() {
    let output = ChannelOutput {
        responded: true,
        response_events: vec![full_event()],
        ..ChannelOutput::empty()
    };
    let mut form = json!({
        "responded": true,
        "response_events": [],
        "response_metadata": {},
        "provider_result": null,
        "tasks": [],
        "observations": [],
        "metadata_updates": {},
        "error": null,
    });
    form["response_events"] = json!([full_event_form()]);

    assert_json_form(&output, &form);
}

#[test]
fn hook_result_blocking_with_an_injected_event() {
    let result: HookResult = HookResult::block(
        "SIN detected",
        BlockOptions {
            injected: Some(vec![InjectedEvent {
                target_channel_ids: Some(vec![channel("sms")]),
                ..InjectedEvent::new(full_event())
            }]),
            ..Default::default()
        },
    );
    let form = json!({
        "action": "block",
        "event": null,
        "reason": "SIN detected",
        "injected_events": [
            { "event": full_event_form(), "target_channel_ids": ["sms"] },
        ],
        "tasks": [],
        "observations": [],
        "metadata": {},
    });

    assert_json_form(&result, &form);
}

/// RFC §5.3: a content built from its required members is the content its
/// minimal form reads as, every other member at its default: an edit's
/// `edit_source` null, a delete's `delete_type` `SENDER`. Since the
/// contents are `#[non_exhaustive]`, a crate outside the core builds them
/// this way only, and sets an optional member with its `with_*`.
#[test]
fn a_content_s_constructor_reads_as_its_minimal_form() {
    let target = EventId::new("evt_1").unwrap();
    let latitude = Latitude::new(45.5).unwrap();
    let longitude = Longitude::new(-73.6).unwrap();
    let built = [
        EventContent::Text(TextContent::new("Bonjour")),
        EventContent::Rich(RichContent::new("**Bonjour**")),
        EventContent::Media(MediaContent::new("https://example.com/a.png", "image/png").unwrap()),
        EventContent::Location(LocationContent::new(latitude, longitude)),
        EventContent::Audio(AudioContent::new("https://example.com/a.ogg").unwrap()),
        EventContent::Video(VideoContent::new("https://example.com/a.mp4").unwrap()),
        EventContent::System(SystemContent::new("Room paused")),
        EventContent::Template(TemplateContent::new("welcome")),
        EventContent::Edit(EditContent::new(
            target.clone(),
            TextContent::new("Bonsoir"),
        )),
        EventContent::Delete(DeleteContent::new(target.clone())),
        EventContent::ToolCall(ToolCallContent::new("lookup", "call_1")),
        EventContent::Edit(EditContent {
            edit_source: Some(EditSource::System),
            ..EditContent::new(target.clone(), TextContent::new("Bonsoir"))
        }),
        EventContent::Delete(DeleteContent {
            delete_type: DeleteType::Admin,
            ..DeleteContent::new(target)
        }),
    ];
    let minimal = [
        json!({ "type": "text", "body": "Bonjour" }),
        json!({ "type": "rich", "body": "**Bonjour**" }),
        json!({ "type": "media", "url": "https://example.com/a.png", "mime_type": "image/png" }),
        json!({ "type": "location", "latitude": 45.5, "longitude": -73.6 }),
        json!({ "type": "audio", "url": "https://example.com/a.ogg" }),
        json!({ "type": "video", "url": "https://example.com/a.mp4", "mime_type": "video/mp4" }),
        json!({ "type": "system", "body": "Room paused" }),
        json!({ "type": "template", "template_id": "welcome" }),
        json!({
            "type": "edit",
            "target_event_id": "evt_1",
            "new_content": { "type": "text", "body": "Bonsoir" },
        }),
        json!({ "type": "delete", "target_event_id": "evt_1" }),
        json!({ "type": "tool_call", "tool_name": "lookup", "tool_id": "call_1" }),
        json!({
            "type": "edit",
            "target_event_id": "evt_1",
            "new_content": { "type": "text", "body": "Bonsoir" },
            "edit_source": "system",
        }),
        json!({ "type": "delete", "target_event_id": "evt_1", "delete_type": "admin" }),
    ]
    .map(|form| serde_json::from_value::<EventContent>(form).unwrap());
    assert_eq!(built, minimal);
}
