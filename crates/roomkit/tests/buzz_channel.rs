//! The Buzz channel over its provider (RFC §5.7, §6.7, §10.2), on the tokio
//! runtime: Python's `BuzzChannel` and `TransportChannel` delivering through
//! a `BuzzRelayProvider`. Each test drives the public API as an integrator
//! does: a kit and a room, or the channel's `deliver`.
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
use roomkit::providers::buzz::{BuzzRelayProvider, MockBuzzProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, BuzzChannelOptions, Channel, ChannelError, ClassedError,
    CreateRoomOptions, GetBindingOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
    TransportChannel, TransportChannelOptions, TransportProvider, buzz_channel,
};
use serde_json::json;

/// A Buzz channel, the relay channel's UUID.
const GENERAL: &str = "e0fc39d0-495e-5d89-bd7a-42080c4eddf8";

/// Another Buzz channel.
const RANDOM: &str = "9a337619-83eb-5a8d-9aff-354bc492f6f7";

/// A member's Nostr public key, 64 hex digits.
const ALICE: &str = "ce80717fe2cda8f88d2a2c98103c8c23129a3ebc846aeec30e802f715d8017fa";

/// Another member's.
const BOB: &str = "ce666cfe456f8b2544eb8c7d4faefa18d7af16c6a32b79162ba62b86f851af84";

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A Buzz channel `buzz` over `mock`.
fn buzz(mock: &MockBuzzProvider) -> TransportChannel {
    let options = BuzzChannelOptions {
        provider: Some(TransportProvider::buzz(mock.clone())),
    };
    buzz_channel(channel("buzz"), options)
}

// Python: BuzzChannel over MockBuzzProvider in a kit (the scenario
// transports/a-buzz-channel-hands-its-provider-the-event-and-the-channel,
// green on roomkit). A room's message reaches the provider: the event, and
// the Buzz channel its binding holds under buzz_channel_id. A text past the
// channel's max_length is cut to it (RFC §6.6), and the cut text fits the
// relay's 65,536 bytes of UTF-8 even when each code point takes four.
#[tokio::test]
async fn a_room_s_message_reaches_the_buzz_provider() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockBuzzProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(buzz(&mock)).unwrap();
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
        metadata: serde_json::from_value(json!({"buzz_channel_id": GENERAL})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("buzz"), attach)
        .await
        .unwrap();
    let long = "😀".repeat(70_000);
    for text in ["Hello", long.as_str()] {
        let message = InboundMessage::new(channel("ws"), "u1", TextContent::new(text));
        let inbound = ProcessInboundOptions {
            room_id: Some(room_id.clone()),
            ..ProcessInboundOptions::default()
        };
        kit.process_inbound(message, inbound).await.unwrap();
    }
    kit.close().await.unwrap();

    let sent = mock.sent();
    let to: Vec<&str> = sent.iter().map(|sent| sent.to.as_str()).collect();
    assert_eq!(to, [GENERAL, GENERAL]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
    let EventContent::Text(cut) = &sent[1].event.content else {
        panic!(
            "the long text reached the provider as {:?}",
            sent[1].event.content
        );
    };
    let bytes = cut.body.len();
    assert!(bytes <= 65_536, "the relay refuses {bytes} bytes");
}

/// A message `sender` posted in the Buzz channel `posted_in`.
fn posted(sender: &str, posted_in: &str, text: &str) -> InboundMessage {
    let mut message = InboundMessage::new(channel("buzz"), sender, TextContent::new(text));
    message.metadata = Metadata::from_iter([("buzz_channel_id".to_owned(), json!(posted_in))]);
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

// Python: BuzzChannel declares buzz_channel_id its chat key (the scenario
// transports/a-buzz-channel-routes-a-message-by-its-buzz-channel). Two
// members of one Buzz channel share its room, the first of them in another
// Buzz channel opens another, and the binding records the Buzz channel as
// its correspondent and recipient.
#[tokio::test]
async fn a_buzz_message_is_routed_by_its_buzz_channel() {
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(buzz(&MockBuzzProvider::new()))
        .unwrap();
    let first = routed(&kit, posted(ALICE, GENERAL, "one")).await;
    let second = routed(&kit, posted(BOB, GENERAL, "two")).await;
    let other = routed(&kit, posted(ALICE, RANDOM, "three")).await;
    assert_eq!(first, second);
    assert_ne!(first, other);

    let binding = kit
        .get_binding(&first, &channel("buzz"), GetBindingOptions::default())
        .await
        .unwrap();
    let correspondent = binding.participant_id.map(|id| id.to_string());
    assert_eq!(correspondent.as_deref(), Some(GENERAL));
    assert_eq!(
        binding.metadata.get("buzz_channel_id"),
        Some(&json!(GENERAL))
    );
    kit.close().await.unwrap();
}

/// What the channel's `deliver` gives for an agent's "Hello" to the Buzz
/// channel [`GENERAL`].
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("buzz"),
        room("room-1"),
        ChannelType::BUZZ,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"buzz_channel_id": GENERAL})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python: send(event, to) takes no keyword: a transport channel's default
// the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_buzz_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockBuzzProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::buzz(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("buzz"), ChannelType::BUZZ, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockBuzzProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: BUZZ_CAPABILITIES, buzz_channel_id both the recipient key and the
// chat key, and no info.
#[test]
fn a_buzz_channel_declares_its_capabilities_and_addressing() {
    let channel = buzz(&MockBuzzProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text"]));
    assert_eq!(declared["max_length"], json!(16_384));
    let supported = ["supports_threading", "supports_reactions"];
    assert!(supported.iter().all(|flag| declared[flag] == json!(true)));
    let unsupported = [
        "supports_rich_text",
        "supports_media",
        "supports_edit",
        "supports_delete",
        "supports_read_receipts",
        "supports_buttons",
        "supports_quick_replies",
    ];
    assert!(
        unsupported
            .iter()
            .all(|flag| declared[flag] == json!(false))
    );
    assert_eq!(channel.channel_type(), ChannelType::BUZZ);
    assert_eq!(channel.recipient_key().as_deref(), Some("buzz_channel_id"));
    assert_eq!(
        channel.addressing().chat_key.as_deref(),
        Some("buzz_channel_id")
    );
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl BuzzRelayProvider for Closing {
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
    let options = BuzzChannelOptions {
        provider: Some(TransportProvider::buzz(closing.clone())),
    };
    buzz_channel(channel("buzz"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
