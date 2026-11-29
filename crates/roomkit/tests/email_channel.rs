//! The email channel over its provider (RFC Appendix A.2, §6.7, §10.2),
//! on the tokio runtime: Python's `EmailChannel` and `TransportChannel`
//! delivering through an `EmailProvider`. Each test drives the public API
//! as an integrator does: a kit and a room, or the channel's `deliver`.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::future::{Future, ready};
use std::sync::Arc;

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelDirection, ChannelId, ChannelType, EventContent,
    EventSource, InboundMessage, Metadata, ProviderResult, Room, RoomContext, RoomEvent, RoomId,
    TextContent, Timestamp,
};
use roomkit::providers::email::{EmailProvider, MockEmailProvider, SendOptions};
use roomkit::telemetry::{MockTelemetryProvider, SpanKind};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    EmailChannelOptions, ProcessInboundOptions, RoomKit, RoomKitError, RoomKitOptions,
    TransportChannel, TransportChannelOptions, TransportProvider, email_channel,
};
use serde_json::{Value, json};

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// An email channel `mail` over `provider`, sending as `from_address`.
fn mail(provider: TransportProvider, from_address: Option<&str>) -> TransportChannel {
    let options = EmailChannelOptions {
        provider: Some(provider),
        from_address: from_address.map(str::to_owned),
    };
    email_channel(channel("mail"), options)
}

/// A binding of `mail` in `room-1` holding `metadata`.
fn binding(metadata: Value) -> ChannelBinding {
    let mut binding = ChannelBinding::at(
        channel("mail"),
        room("room-1"),
        ChannelType::EMAIL,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(metadata).unwrap();
    binding
}

/// An agent's message "Hello" in `room-1`.
fn hello() -> RoomEvent {
    let source = EventSource::new(channel("agent"), ChannelType::AI);
    RoomEvent::new(
        room("room-1"),
        source,
        EventContent::Text(TextContent::new("Hello")),
    )
}

/// What the channel's `deliver` gives for `hello` and `binding`.
async fn delivered(
    channel: &TransportChannel,
    binding: ChannelBinding,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let context = RoomContext::new(Room::new(room("room-1")));
    channel.deliver(hello(), binding, context).await
}

/// A provider whose send raises a `TimeoutError` of its own.
struct Raising;

impl EmailProvider for Raising {
    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
        _options: SendOptions,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let timed_out = ClassedError::new("TimeoutError", std::io::Error::other("no answer"));
        ready(Err(ChannelError::from(timed_out)))
    }
}

/// The delivery spans of a room's message "Hello" to `channel`, in a kit
/// that reports to a mock.
async fn delivery_spans(mail: TransportChannel) -> Vec<roomkit::telemetry::Span> {
    let telemetry = Arc::new(MockTelemetryProvider::default());
    let kit = RoomKit::new(RoomKitOptions {
        telemetry: Some(Arc::clone(&telemetry).into()),
        ..RoomKitOptions::default()
    });
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(mail).unwrap();
    let room_id = room("room-1");
    let create = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    for (id, metadata) in [
        ("ws", json!({})),
        ("mail", json!({"email_address": "a@x.com"})),
    ] {
        let attach = AttachChannelOptions {
            metadata: serde_json::from_value(metadata).unwrap(),
            ..AttachChannelOptions::default()
        };
        kit.attach_channel(&room_id, &channel(id), attach)
            .await
            .unwrap();
    }
    let message = InboundMessage::new(channel("ws"), "u1", TextContent::new("Hello"));
    let inbound = ProcessInboundOptions {
        room_id: Some(room_id),
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();
    let spans = telemetry.get_spans(SpanKind::Delivery);
    spans
        .into_iter()
        .filter(|span| span.channel_id.as_deref() == Some("mail"))
        .collect()
}

// Python: the span of a send that raised names its error's class,
// span_error's type(exc).__name__, and not its words unless the kit
// records what can hold personal data; a keyword the send takes no option
// for is Python's TypeError.
#[tokio::test]
async fn a_send_that_raises_ends_its_span_with_its_error_s_class() {
    let raising = mail(TransportProvider::email(Raising), None);
    let spans = delivery_spans(raising).await;
    let ended: Vec<(&str, Option<&str>)> = spans
        .iter()
        .map(|span| (span.status.as_str(), span.error_message.as_deref()))
        .collect();
    assert_eq!(ended, [("error", Some("TimeoutError"))]);

    let defaults = Metadata::from_iter([("reply_to".to_owned(), json!("help@example.com"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::email(MockEmailProvider::new())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("mail"), ChannelType::EMAIL, options);
    let spans = delivery_spans(odd).await;
    assert_eq!(spans[0].error_message.as_deref(), Some("TypeError"));
}

/// A provider that refuses every send, as a vendor refuses a message.
struct Refusing;

impl EmailProvider for Refusing {
    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
        _options: SendOptions,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let refused = ProviderResult {
            error: Some("rate_limit".to_owned()),
            metadata: Metadata::from_iter([("code".to_owned(), json!("429"))]),
            ..ProviderResult::new(false)
        };
        ready(Ok(refused))
    }
}

// Python: the probe of lot 10, EmailChannel over MockEmailProvider. A
// room's message reaches the provider through the kit: the event, the
// recipient its binding holds, the channel's sender and the binding's
// subject; the result rides the delivery and names the provider.
#[tokio::test]
async fn a_room_s_message_reaches_the_email_provider_with_its_sender_and_subject() {
    let telemetry = Arc::new(MockTelemetryProvider::default());
    let kit = RoomKit::new(RoomKitOptions {
        telemetry: Some(Arc::clone(&telemetry).into()),
        ..RoomKitOptions::default()
    });
    let mock = MockEmailProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    let provider = TransportProvider::email(mock.clone());
    kit.register_channel(mail(provider, Some("desk@example.com")))
        .unwrap();
    let room_id = room("room-1");
    let create = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room_id, &channel("ws"), AttachChannelOptions::default())
        .await
        .unwrap();
    let metadata = json!({"email_address": "alice@example.com", "subject": "Your order"});
    let attach = AttachChannelOptions {
        metadata: serde_json::from_value(metadata).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("mail"), attach)
        .await
        .unwrap();
    let message = InboundMessage::new(channel("ws"), "u1", TextContent::new("Hello"));
    let inbound = ProcessInboundOptions {
        room_id: Some(room_id.clone()),
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();

    let sent = mock.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        (
            sent[0].to.as_str(),
            sent[0].from.as_str(),
            sent[0].subject.as_str()
        ),
        ("alice@example.com", "desk@example.com", "Your order")
    );
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
    let spans = telemetry.get_spans(SpanKind::Delivery);
    let mail_span = spans
        .iter()
        .find(|span| span.channel_id.as_deref() == Some("mail"));
    let mail_span = mail_span.unwrap();
    assert_eq!(mail_span.name, "framework.delivery");
    assert_eq!(mail_span.attributes["provider"], json!("MockEmailProvider"));
    assert_eq!(mail_span.attributes["delivery.success"], json!(true));
    assert!(
        !mail_span.attributes.contains_key("delivery.recipient"),
        "the recipient is personal data"
    );
    let measured = telemetry.metrics();
    let duration = measured
        .iter()
        .find(|(name, ..)| name == "roomkit.delivery.duration_ms");
    let (_, _, unit, attributes) = duration.unwrap();
    assert_eq!(
        (unit.as_str(), &attributes["provider"]),
        ("ms", &json!("MockEmailProvider"))
    );
}

// Python: EmailChannel with no from_address reads the sender a binding
// holds under from_; the recipient is handed on as the binding writes it.
#[tokio::test]
async fn the_sender_is_the_channel_s_else_the_binding_s() {
    let mock = MockEmailProvider::new();
    let unset = mail(TransportProvider::email(mock.clone()), None);
    let given =
        json!({"email_address": "Bob <Bob@X.com>", "from_": "me@example.com", "subject": "S"});
    delivered(&unset, binding(given.clone())).await.unwrap();
    let fixed = mail(
        TransportProvider::email(mock.clone()),
        Some("desk@example.com"),
    );
    delivered(&fixed, binding(given)).await.unwrap();
    let bare = json!({"email_address": "alice@example.com"});
    delivered(&unset, binding(bare)).await.unwrap();
    // Python's providers read `from_ or ...` and `subject or ""`: a value
    // that is false is none.
    let falsy = json!({"email_address": "alice@example.com", "from_": 0, "subject": false});
    delivered(&unset, binding(falsy)).await.unwrap();
    let read: Vec<(String, String, String)> = mock
        .sent()
        .into_iter()
        .map(|sent| (sent.to, sent.from, sent.subject))
        .collect();
    let row =
        |to: &str, from: &str, subject: &str| (to.to_owned(), from.to_owned(), subject.to_owned());
    assert_eq!(
        read,
        [
            row("Bob <Bob@X.com>", "me@example.com", "S"),
            row("Bob <Bob@X.com>", "desk@example.com", "S"),
            row("alice@example.com", "", ""),
            row("alice@example.com", "", ""),
        ]
    );
}

// Python: a provider's refusal raises ProviderDeliveryError(result), its
// result whole; a binding with no recipient raises NoRecipientError before
// the provider is called; a channel with no provider delivers nothing.
#[tokio::test]
async fn a_refusal_and_a_missing_recipient_fail_the_delivery() {
    let refusing = mail(TransportProvider::email(Refusing), None);
    let error = delivered(&refusing, binding(json!({"email_address": "a@x.com"})))
        .await
        .unwrap_err();
    let Some(RoomKitError::ProviderDelivery { result }) = error.downcast_ref::<RoomKitError>()
    else {
        panic!("not a refusal: {error}");
    };
    assert_eq!(result.error.as_deref(), Some("rate_limit"));
    assert_eq!(result.metadata["code"], json!("429"));

    let mock = MockEmailProvider::new();
    let unbound = mail(TransportProvider::email(mock.clone()), None);
    let error = delivered(&unbound, binding(json!({}))).await.unwrap_err();
    let refused = error.downcast_ref::<RoomKitError>();
    assert!(
        matches!(refused, Some(RoomKitError::NoRecipient { .. })),
        "{error}"
    );
    assert_eq!(error.to_string(), "no_recipient");
    assert_eq!(mock.sent(), Vec::new(), "the provider is not called");

    let nowhere = email_channel(channel("mail"), EmailChannelOptions::default());
    let output = delivered(&nowhere, binding(json!({"email_address": "a@x.com"}))).await;
    assert_eq!(output.unwrap().provider_result, None);
    assert_eq!(nowhere.provider_name(), None);
}

// Python: send(event, to=to, **kwargs) refuses a keyword its signature
// does not take: a transport channel's default the email provider has no
// option for fails the delivery.
#[tokio::test]
async fn a_default_the_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockEmailProvider::new();
    let defaults = Metadata::from_iter([("reply_to".to_owned(), json!("help@example.com"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::email(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("mail"), ChannelType::EMAIL, options);
    let error = delivered(&odd, binding(json!({"email_address": "a@x.com"})))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockEmailProvider.send() got an unexpected keyword argument 'reply_to'"
    );
    assert_eq!(mock.sent(), Vec::new());
}

// Python: EMAIL_CAPABILITIES, and the defaults EmailChannel shows as its
// info once set.
#[test]
fn an_email_channel_declares_its_type_s_capabilities() {
    let channel = mail(
        TransportProvider::email(MockEmailProvider::new()),
        Some("d@x.com"),
    );
    let capabilities = channel.capabilities();
    let declared = serde_json::to_value(&capabilities).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "rich", "media"]));
    let flags = ["supports_threading", "supports_rich_text", "supports_media"];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    assert_eq!(declared["max_length"], Value::Null);
    assert_eq!(
        channel.info(),
        Metadata::from_iter([("from_".to_owned(), json!("d@x.com"))])
    );
    assert_eq!(channel.channel_type(), ChannelType::EMAIL);
}
