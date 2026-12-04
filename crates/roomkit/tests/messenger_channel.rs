//! The Messenger channel over its provider (RFC Appendix A.5, §6.7, §10.2),
//! on the tokio runtime: Python's `MessengerChannel` and `TransportChannel`
//! delivering through a `MessengerProvider`. Each test drives the public API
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
use roomkit::providers::messenger::{MessengerProvider, MockMessengerProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    MessengerChannelOptions, ProcessInboundOptions, RoomKit, RoomKitOptions, TransportChannel,
    TransportChannelOptions, TransportProvider, messenger_channel,
};
use serde_json::json;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A Messenger channel `messenger` over `mock`.
fn messenger(mock: &MockMessengerProvider) -> TransportChannel {
    let options = MessengerChannelOptions {
        provider: Some(TransportProvider::messenger(mock.clone())),
    };
    messenger_channel(channel("messenger"), options)
}

// Python: MessengerChannel over MockMessengerProvider in a kit (probed on
// roomkit 0d0ba2f97). A room's message reaches the provider: the event,
// and the recipient its binding holds under facebook_user_id, as written.
#[tokio::test]
async fn a_room_s_message_reaches_the_messenger_provider() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockMessengerProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(messenger(&mock)).unwrap();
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
        metadata: serde_json::from_value(json!({"facebook_user_id": " PSID 1 "})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("messenger"), attach)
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
    assert_eq!(to, [" PSID 1 "]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
}

/// What the channel's `deliver` gives for an agent's "Hello" to `psid-1`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("messenger"),
        room("room-1"),
        ChannelType::MESSENGER,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"facebook_user_id": "psid-1"})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python (probed): send(event, to) takes no keyword: a transport channel's
// default the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_messenger_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockMessengerProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::messenger(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("messenger"), ChannelType::MESSENGER, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockMessengerProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: MESSENGER_CAPABILITIES, the recipient key facebook_user_id, and no
// info (MessengerChannel passes no default; probed: {}).
#[test]
fn a_messenger_channel_declares_its_type_s_capabilities_and_addressing() {
    let channel = messenger(&MockMessengerProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(
        declared["media_types"],
        json!(["text", "rich", "media", "template"])
    );
    assert_eq!(declared["max_length"], json!(2000));
    assert_eq!(declared["max_buttons"], json!(3));
    let flags = [
        "supports_read_receipts",
        "supports_buttons",
        "supports_quick_replies",
        "supports_media",
    ];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    let absent = ["supports_edit", "supports_delete"];
    assert!(absent.iter().all(|flag| declared[flag] == json!(false)));
    assert_eq!(channel.channel_type(), ChannelType::MESSENGER);
    assert_eq!(channel.recipient_key().as_deref(), Some("facebook_user_id"));
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl MessengerProvider for Closing {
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
    let options = MessengerChannelOptions {
        provider: Some(TransportProvider::messenger(closing.clone())),
    };
    messenger_channel(channel("messenger"), options)
        .close()
        .await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
