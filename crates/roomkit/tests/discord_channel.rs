//! The Discord channel over its provider (RFC §5.7, §6.7, §10.2), on the
//! tokio runtime: Python's `DiscordChannel` and `TransportChannel`
//! delivering through a `DiscordProvider`. Each test drives the public API
//! as an integrator does: a kit and a room, or the channel's `deliver`.
//! What every transport channel does alike (a refusal, a missing recipient,
//! the span of a send that raises) is the email channel's tests'.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelDirection, ChannelId, ChannelType, EventContent,
    EventSource, InboundMessage, Metadata, ProviderResult, Room, RoomContext, RoomEvent, RoomId,
    TextContent, Timestamp,
};
use roomkit::providers::discord::{DiscordProvider, MockDiscordProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    DiscordChannelOptions, GetBindingOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
    TransportChannel, TransportChannelOptions, TransportProvider, discord_channel,
};
use serde_json::json;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A Discord channel `discord` over `mock`.
fn discord(mock: &MockDiscordProvider) -> TransportChannel {
    let options = DiscordChannelOptions {
        provider: Some(TransportProvider::discord(mock.clone())),
    };
    discord_channel(channel("discord"), options)
}

// Python: DiscordChannel over MockDiscordProvider in a kit (the scenario
// transports/a-discord-channel-hands-its-provider-the-event-and-the-channel,
// green on roomkit). A room's message reaches the provider: the event, and
// the Discord channel its binding holds under discord_channel_id, a
// snowflake past 2^53 given as an integer and handed as a string.
#[tokio::test]
async fn a_room_s_message_reaches_the_discord_provider() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockDiscordProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(discord(&mock)).unwrap();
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
        metadata: serde_json::from_value(
            json!({"discord_channel_id": 1_250_000_000_000_000_003_u64}),
        )
        .unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("discord"), attach)
        .await
        .unwrap();
    let message = InboundMessage::new(channel("ws"), "u1", TextContent::new("Hello"));
    let inbound = ProcessInboundOptions {
        room_id: Some(room_id),
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();

    let sent = mock.sent();
    let to: Vec<&str> = sent.iter().map(|sent| sent.to.as_str()).collect();
    assert_eq!(to, ["1250000000000000003"]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
}

/// A message `sender` posted in the Discord channel `posted_in`.
fn posted(sender: &str, posted_in: &str, text: &str) -> InboundMessage {
    let mut message = InboundMessage::new(channel("discord"), sender, TextContent::new(text));
    message.metadata = Metadata::from_iter([("channel_id".to_owned(), json!(posted_in))]);
    message
}

/// Routes `message` and returns the room it landed in.
async fn routed(kit: &RoomKit, message: InboundMessage) -> RoomId {
    let result = kit
        .process_inbound(message, ProcessInboundOptions::default())
        .await
        .unwrap();
    result.event.unwrap().room_id
}

// Python: DiscordChannel declares the chat key channel_id (the scenario
// transports/a-discord-channel-routes-a-message-by-its-discord-channel). Two
// members of one Discord channel share its room, the first of them in
// another Discord channel opens another, and the binding records the
// Discord channel as its correspondent and recipient.
#[tokio::test]
async fn a_discord_message_is_routed_by_its_discord_channel() {
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(discord(&MockDiscordProvider::new()))
        .unwrap();
    let general = "1250000000000000001";
    let first = routed(&kit, posted("2001", general, "one")).await;
    let second = routed(&kit, posted("2002", general, "two")).await;
    let other = routed(&kit, posted("2001", "1250000000000000002", "three")).await;
    assert_eq!(first, second);
    assert_ne!(first, other);

    let binding = kit
        .get_binding(&first, &channel("discord"), GetBindingOptions::default())
        .await
        .unwrap();
    let correspondent = binding.participant_id.map(|id| id.to_string());
    assert_eq!(correspondent.as_deref(), Some(general));
    assert_eq!(
        binding.metadata.get("discord_channel_id"),
        Some(&json!(general))
    );
    kit.close().await.unwrap();
}

/// What the channel's `deliver` gives for an agent's "Hello" to the
/// Discord channel `999`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("discord"),
        room("room-1"),
        ChannelType::DISCORD,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"discord_channel_id": "999"})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python: send(event, to) takes no keyword: a transport channel's default
// the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_discord_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockDiscordProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::discord(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("discord"), ChannelType::DISCORD, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockDiscordProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: DISCORD_CAPABILITIES, the recipient key discord_channel_id, the
// chat key channel_id, and no info.
#[test]
fn a_discord_channel_declares_its_capabilities_and_addressing() {
    let channel = discord(&MockDiscordProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "rich", "media"]));
    assert_eq!(declared["max_length"], json!(2_000));
    let supported = [
        "supports_threading",
        "supports_reactions",
        "supports_rich_text",
        "supports_media",
    ];
    assert!(supported.iter().all(|flag| declared[flag] == json!(true)));
    let unsupported = [
        "supports_edit",
        "supports_delete",
        "supports_read_receipts",
        "supports_buttons",
    ];
    assert!(
        unsupported
            .iter()
            .all(|flag| declared[flag] == json!(false))
    );
    assert_eq!(channel.channel_type(), ChannelType::DISCORD);
    assert_eq!(
        channel.recipient_key().as_deref(),
        Some("discord_channel_id")
    );
    assert_eq!(channel.addressing().chat_key.as_deref(), Some("channel_id"));
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl DiscordProvider for Closing {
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
    let options = DiscordChannelOptions {
        provider: Some(TransportProvider::discord(closing.clone())),
    };
    discord_channel(channel("discord"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
