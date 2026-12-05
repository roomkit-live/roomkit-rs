//! The Teams channel over its provider (RFC Appendix A.6, §6.7, §10.2), on
//! the tokio runtime: Python's `TeamsChannel` and `TransportChannel`
//! delivering through a `TeamsProvider`. Each test drives the public API
//! as an integrator does: a kit and a room, or the channel's `deliver`.
//! What every transport channel does alike (a refusal, a missing recipient,
//! the span of a send that raises) is the email channel's tests'.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::future::{Future, ready};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelDirection, ChannelId, ChannelType, DeleteContent,
    EventContent, EventSource, EventType, InboundMessage, Metadata, ParticipantId, ProviderResult,
    Room, RoomContext, RoomEvent, RoomId, TextContent, Timestamp,
};
use roomkit::providers::teams::{MockTeamsProvider, TeamsProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    ProcessInboundOptions, RoomKit, RoomKitOptions, SendEventOptions, TeamsChannelOptions,
    TransportChannel, TransportChannelOptions, TransportProvider, teams_channel,
};
use serde_json::json;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A Teams channel `teams` over `mock`.
fn teams(mock: &MockTeamsProvider) -> TransportChannel {
    let options = TeamsChannelOptions {
        provider: Some(TransportProvider::teams(mock.clone())),
    };
    teams_channel(channel("teams"), options)
}

// Python: TeamsChannel over MockTeamsProvider in a kit (the scenario
// transports/a-teams-channel-hands-its-provider-the-event-and-the-conversation,
// green on roomkit a4c87148b). A room's message reaches the provider: the
// event, and the conversation its binding holds under teams_conversation_id.
#[tokio::test]
async fn a_room_s_message_reaches_the_teams_provider() {
    let mock = MockTeamsProvider::new();
    let (kit, room_id) = kit_with_teams(&mock).await;
    let message = InboundMessage::new(channel("ws"), "u1", TextContent::new("Hello"));
    let inbound = ProcessInboundOptions {
        room_id: Some(room_id),
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();

    let sent = mock.sent();
    let to: Vec<&str> = sent.iter().map(|sent| sent.to.as_str()).collect();
    assert_eq!(to, ["19:room-1@thread.v2"]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
}

// Python (roomkit c477b0c50, RMK-2393): TeamsChannel declares max_length
// 20000, as Teams measures a message in UTF-16 (80 KB recommended) and
// max_length counts code points. 20,001 emoji sent through the kit reach
// the provider cut to 20,000 with the marker (RFC §6.6), within 80,000
// bytes of UTF-16.
#[tokio::test]
async fn a_long_text_reaches_teams_within_its_utf16_budget() {
    let mock = MockTeamsProvider::new();
    let (kit, room_id) = kit_with_teams(&mock).await;
    let text = TextContent::new("\u{1F600}".repeat(20_001));
    kit.send_event(&room_id, &channel("ws"), text, SendEventOptions::default())
        .await
        .unwrap();
    kit.close().await.unwrap();

    let sent = mock.sent();
    let EventContent::Text(text) = &sent[0].event.content else {
        panic!("Teams got {:?}", sent[0].event.content);
    };
    assert_eq!(text.body.chars().count(), 20_000);
    assert!(text.body.ends_with("..."));
    assert!(text.body.encode_utf16().count() * 2 <= 80_000);
}

/// A kit whose room `room-1` binds a websocket channel `ws` and a Teams
/// channel over `mock`, to the conversation `19:room-1@thread.v2`.
async fn kit_with_teams(mock: &MockTeamsProvider) -> (RoomKit, RoomId) {
    let kit = RoomKit::new(RoomKitOptions::default());
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(teams(mock)).unwrap();
    let room_id = room("room-1");
    let create = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room_id, &channel("ws"), AttachChannelOptions::default())
        .await
        .unwrap();
    let attach = AttachChannelOptions {
        metadata: serde_json::from_value(json!({"teams_conversation_id": "19:room-1@thread.v2"}))
            .unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("teams"), attach)
        .await
        .unwrap();
    (kit, room_id)
}

/// What the channel's `deliver` gives for an agent's "Hello" to the
/// conversation `a:1`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("teams"),
        room("room-1"),
        ChannelType::TEAMS,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"teams_conversation_id": "a:1"})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python (probed): send(event, to) takes no keyword: a transport channel's
// default the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_teams_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockTeamsProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::teams(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("teams"), ChannelType::TEAMS, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockTeamsProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python (probed on roomkit a4c87148b): TEAMS_CAPABILITIES, the recipient
// key teams_conversation_id, and no info.
#[test]
fn a_teams_channel_declares_its_type_s_capabilities_and_addressing() {
    let channel = teams(&MockTeamsProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "rich"]));
    assert_eq!(declared["max_length"], json!(20_000));
    let flags = [
        "supports_threading",
        "supports_reactions",
        "supports_read_receipts",
        "supports_rich_text",
    ];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    let absent = ["supports_media", "supports_edit", "supports_delete"];
    assert!(absent.iter().all(|flag| declared[flag] == json!(false)));
    assert_eq!(channel.channel_type(), ChannelType::TEAMS);
    assert_eq!(
        channel.recipient_key().as_deref(),
        Some("teams_conversation_id")
    );
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl TeamsProvider for Closing {
    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        ready(Ok(ProviderResult::new(true)))
    }

    fn close(&self) -> impl Future<Output = ()> + Send {
        // Counted as the close runs, not as it is called: a channel that
        // calls it and never awaits it closes nothing.
        let closed = Arc::clone(&self.0);
        async move {
            closed.fetch_add(1, Ordering::SeqCst);
        }
    }
}

// Python: Channel.close awaits its provider's close.
#[tokio::test]
async fn closing_the_channel_closes_its_provider() {
    let closing = Closing::default();
    let options = TeamsChannelOptions {
        provider: Some(TransportProvider::teams(closing.clone())),
    };
    teams_channel(channel("teams"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}

/// A Teams provider that changes an activity by Teams' ids, as
/// roomkit-providers' Bot Framework provider does: it answers each send
/// with the next activity id and keeps the content it was handed.
#[derive(Clone, Default)]
struct ByIds(Arc<Mutex<Vec<EventContent>>>);

impl TeamsProvider for ByIds {
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        _to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let mut handed = self.0.lock().unwrap();
        handed.push(event.content.clone());
        let mut result = ProviderResult::new(true);
        result.provider_message_id = Some(format!("activity-{}", handed.len()));
        ready(Ok(result))
    }

    fn changes_by_provider_message_id(&self) -> bool {
        true
    }
}

// Python: tests/test_providers/test_teams.py::TestBotFrameworkChanges::
// test_a_message_is_updated_then_deleted_by_its_activity_id_through_the_kit
// (RMK-2456, RFC §6.6, Appendix A.6). A provider that changes an activity
// by Teams' ids makes its channel declare edits and deletes, and a delete
// of a message is handed the activity's id its delivery kept; with the
// mock, which does not, the channel declares neither.
#[tokio::test]
async fn a_provider_that_changes_by_teams_ids_is_handed_the_delete_with_them() {
    let declared = teams(&MockTeamsProvider::new()).capabilities();
    assert!(!declared.supports_delete && !declared.changes_by_provider_message_id);
    let provider = ByIds::default();
    let options = TeamsChannelOptions {
        provider: Some(TransportProvider::teams(provider.clone())),
    };
    let target = teams_channel(channel("teams"), options);
    let declared = target.capabilities();
    assert!(declared.supports_edit && declared.supports_delete);
    assert!(declared.changes_by_provider_message_id);
    let kit = RoomKit::new(RoomKitOptions::default());
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(target).unwrap();
    let room_id = room("room-1");
    let create = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room_id, &channel("ws"), AttachChannelOptions::default())
        .await
        .unwrap();
    let attach = AttachChannelOptions {
        metadata: serde_json::from_value(json!({"teams_conversation_id": "conv-1"})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("teams"), attach)
        .await
        .unwrap();
    let as_u1 = |event_type| SendEventOptions {
        event_type,
        participant_id: Some(ParticipantId::new("u1").unwrap()),
        ..SendEventOptions::default()
    };

    let hello = kit
        .send_event(
            &room_id,
            &channel("ws"),
            TextContent::new("Hello"),
            as_u1(EventType::Message),
        )
        .await
        .unwrap();
    let delete = DeleteContent::new(hello.id.clone());
    kit.send_event(&room_id, &channel("ws"), delete, as_u1(EventType::Delete))
        .await
        .unwrap();
    kit.close().await.unwrap();

    let handed = provider.0.lock().unwrap().clone();
    let deleted = DeleteContent {
        target_provider_message_ids: Some(vec!["activity-1".to_owned()]),
        ..DeleteContent::new(hello.id.clone())
    };
    assert_eq!(handed[1], EventContent::Delete(deleted));
}
