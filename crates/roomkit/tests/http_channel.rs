//! The webhook channel over its provider (RFC §6.3, §6.7, §10.2), on the
//! tokio runtime: Python's `HTTPChannel` and `TransportChannel` delivering
//! through an `HTTPProvider`. Each test drives the public API as an
//! integrator does: a kit and a room, or the channel's `deliver`. What
//! every transport channel does alike (a refusal, the span of a send that
//! raises) is the email channel's tests'.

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
use roomkit::providers::http::{HttpProvider, MockHttpProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    HttpChannelOptions, ProcessInboundOptions, RoomKit, RoomKitOptions, TransportChannel,
    TransportChannelOptions, TransportProvider, http_channel,
};
use serde_json::{Value, json};

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A webhook channel `hook` over `mock`.
fn hook(mock: &MockHttpProvider) -> TransportChannel {
    let options = HttpChannelOptions {
        provider: Some(TransportProvider::http(mock.clone())),
    };
    http_channel(channel("hook"), options)
}

/// The recipients `mock` was handed once a WebSocket's "Hello" reached a
/// room whose webhook binding holds `metadata`.
async fn delivered_to(metadata: Value) -> Vec<String> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockHttpProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(hook(&mock)).unwrap();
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
        metadata: serde_json::from_value(metadata).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("hook"), attach)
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
    assert!(
        sent.iter()
            .all(|sent| sent.event.content == EventContent::Text(TextContent::new("Hello")))
    );
    sent.into_iter().map(|sent| sent.to).collect()
}

// Python: HTTPChannel over MockHTTPProvider in a kit (probed on roomkit
// 973e1de46). A room's message reaches the provider: the event, and the
// recipient its binding holds under recipient_id, as written.
#[tokio::test]
async fn a_room_s_message_reaches_the_webhook_provider_with_its_recipient() {
    let to = delivered_to(json!({"recipient_id": " USER 1 "})).await;
    assert_eq!(to, [" USER 1 "]);
}

// Python (probed): the provider posts to its own URL, so a binding that
// names no recipient still delivers, the provider handed "".
#[tokio::test]
async fn a_binding_with_no_recipient_still_reaches_the_webhook_provider() {
    let to = delivered_to(json!({})).await;
    assert_eq!(to, [""]);
}

/// What the channel's `deliver` gives for an agent's "Hello" to `user-1`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("hook"),
        room("room-1"),
        ChannelType::WEBHOOK,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"recipient_id": "user-1"})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python (probed): send(event, to) takes no keyword: a transport channel's
// default the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_webhook_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockHttpProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::http(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("hook"), ChannelType::WEBHOOK, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockHTTPProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: HTTP_CAPABILITIES (text and rich alone), an addressing whose
// recipient is written under recipient_id but names no conversation, so the
// channel's recipient_key is None (probed), and no info (HTTPChannel passes
// no default; probed: {}).
#[test]
fn a_webhook_channel_declares_its_type_s_capabilities_and_addressing() {
    let channel = hook(&MockHttpProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "rich"]));
    assert_eq!(declared["max_length"], Value::Null);
    let flags = [
        "supports_read_receipts",
        "supports_delete",
        "supports_edit",
        "supports_buttons",
        "supports_quick_replies",
        "supports_media",
    ];
    assert!(flags.iter().all(|flag| declared[flag] == json!(false)));
    assert_eq!(channel.channel_type(), ChannelType::WEBHOOK);
    let addressing = channel.addressing();
    assert_eq!(addressing.recipient_key.as_deref(), Some("recipient_id"));
    assert!(!addressing.names_conversations());
    assert_eq!(channel.recipient_key(), None);
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl HttpProvider for Closing {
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
    let options = HttpChannelOptions {
        provider: Some(TransportProvider::http(closing.clone())),
    };
    http_channel(channel("hook"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
