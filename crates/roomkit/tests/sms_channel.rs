//! The SMS channel over its provider (RFC Appendix A.1, §6.7, §10.2), on
//! the tokio runtime: Python's `SMSChannel` and `TransportChannel`
//! delivering through an `SMSProvider`. Each test drives the public API as
//! an integrator does: a kit and a room, or the channel's `deliver`. What
//! every transport channel does alike (a refusal, a missing recipient, the
//! span of a send that raises) is the email channel's tests'.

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
use roomkit::providers::sms::{MockSmsProvider, SendOptions, SmsProvider, VerifySignatureOptions};
use roomkit::telemetry::{MockTelemetryProvider, SpanKind};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CountryCode, CreateRoomOptions,
    ProcessInboundOptions, RoomKit, RoomKitOptions, SmsChannelOptions, TransportChannel,
    TransportChannelOptions, TransportProvider, sms_channel,
};
use serde_json::{Value, json};

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// An SMS channel `sms` over `mock`, sending from `from_number`.
fn sms(mock: &MockSmsProvider, from_number: Option<&str>) -> TransportChannel {
    let options = SmsChannelOptions {
        provider: Some(TransportProvider::sms(mock.clone())),
        from_number: from_number.map(str::to_owned),
        ..SmsChannelOptions::default()
    };
    sms_channel(channel("sms"), options)
}

/// A binding of `sms` in `room-1` holding `metadata`.
fn binding(metadata: Value) -> ChannelBinding {
    let mut binding = ChannelBinding::at(
        channel("sms"),
        room("room-1"),
        ChannelType::SMS,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(metadata).unwrap();
    binding
}

/// What the channel's `deliver` gives for an agent's "Hello" and `binding`.
async fn delivered(
    channel: &TransportChannel,
    binding: ChannelBinding,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(
        room("room-1"),
        source,
        EventContent::Text(TextContent::new("Hello")),
    );
    let context = RoomContext::new(Room::new(room("room-1")));
    channel.deliver(hello, binding, context).await
}

// Python: SMSChannel over MockSMSProvider in a kit (probed). A room's
// message reaches the provider: the event, the recipient its binding holds
// under phone_number, which the kit stored normalized as the binding was
// attached, and the channel's sender; the delivery is measured under the
// provider's name.
#[tokio::test]
async fn a_room_s_message_reaches_the_sms_provider_with_its_sender() {
    let telemetry = Arc::new(MockTelemetryProvider::default());
    let kit = RoomKit::new(RoomKitOptions {
        telemetry: Some(Arc::clone(&telemetry).into()),
        ..RoomKitOptions::default()
    });
    let mock = MockSmsProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(sms(&mock, Some("+15550000001")))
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
    let attach = AttachChannelOptions {
        metadata: serde_json::from_value(json!({"phone_number": "+1 555 000 0002"})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("sms"), attach)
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
    let read: Vec<(&str, &str)> = sent
        .iter()
        .map(|sent| (sent.to.as_str(), sent.from.as_str()))
        .collect();
    assert_eq!(read, [("+15550000002", "+15550000001")]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
    let spans = telemetry.get_spans(SpanKind::Delivery);
    let sms_span = spans
        .iter()
        .find(|span| span.channel_id.as_deref() == Some("sms"))
        .unwrap();
    assert_eq!(sms_span.attributes["provider"], json!("MockSMSProvider"));
    assert_eq!(sms_span.attributes["delivery.success"], json!(true));
}

// Python: SMSChannel with no from_number reads the sender a binding holds
// under from_, else none, which the mock records as the empty string.
#[tokio::test]
async fn the_sender_is_the_channel_s_else_the_binding_s() {
    let mock = MockSmsProvider::new();
    let unset = sms(&mock, None);
    let given = json!({"phone_number": "+15550000002", "from_": "+15550000003"});
    delivered(&unset, binding(given.clone())).await.unwrap();
    delivered(&sms(&mock, Some("+15550000001")), binding(given))
        .await
        .unwrap();
    let bare = json!({"phone_number": "+15550000002"});
    delivered(&unset, binding(bare)).await.unwrap();
    let senders: Vec<String> = mock.sent().into_iter().map(|sent| sent.from).collect();
    assert_eq!(senders, ["+15550000003", "+15550000001", ""]);
}

// Python: send(event, to=to, from_=None) takes no subject: a transport
// channel's default the SMS provider has no option for fails the delivery,
// as Python's TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_sms_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockSmsProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("Your order"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::sms(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("sms"), ChannelType::SMS, options);
    let error = delivered(&odd, binding(json!({"phone_number": "+15550000002"})))
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockSMSProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: SMS_CAPABILITIES, the recipient key phone_number, the defaults
// SMSChannel shows as its info once set, and the country code a number
// written without one takes; without one, it is kept as written (probed).
#[test]
fn an_sms_channel_declares_its_type_s_capabilities_and_addressing() {
    let mock = MockSmsProvider::new();
    let channel = sms(&mock, Some("+15550000001"));
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "media"]));
    assert_eq!(declared["max_length"], json!(1600));
    assert_eq!(
        declared["supported_media_types"],
        json!(["image/jpeg", "image/png", "image/gif"])
    );
    let flags = ["supports_read_receipts", "supports_media"];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    let unsupported = ["supports_edit", "supports_delete"];
    assert!(
        unsupported
            .iter()
            .all(|flag| declared[flag] == json!(false))
    );
    assert_eq!(channel.channel_type(), ChannelType::SMS);
    assert_eq!(channel.recipient_key().as_deref(), Some("phone_number"));
    assert_eq!(
        channel.info(),
        Metadata::from_iter([("from_".to_owned(), json!("+15550000001"))])
    );

    let local = SmsChannelOptions {
        default_country_code: Some(CountryCode::new("1").unwrap()),
        ..SmsChannelOptions::default()
    };
    let local = sms_channel(self::channel("sms"), local);
    assert_eq!(local.normalize_address("(514) 555-0000"), "+15145550000");
    let unset = sms_channel(self::channel("sms"), SmsChannelOptions::default());
    assert_eq!(unset.normalize_address("(514) 555-0000"), "(514) 555-0000");
}

// Python: SMSProvider's base parse_webhook and verify_signature raise
// NotImplementedError, the latter in its own words; MockSMSProvider goes
// by its class's name, sends from +15550001234 and reads no webhook.
#[tokio::test]
async fn a_provider_reads_no_webhook_and_checks_no_signature_by_default() {
    let mock = MockSmsProvider::new();
    assert_eq!(mock.name(), "MockSMSProvider");
    assert_eq!(mock.from_number(), "+15550001234");
    let refused = mock
        .verify_signature(b"Body=Hi", "c2lnbmVk", VerifySignatureOptions::default())
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "MockSMSProvider does not support webhook signature verification"
    );
    let class = refused
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("NotImplementedError"));
    let unread = mock.parse_webhook(Metadata::new()).await.unwrap_err();
    let class = unread
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("NotImplementedError"));
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl SmsProvider for Closing {
    fn from_number(&self) -> &'static str {
        "+15550000001"
    }

    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
        _options: SendOptions,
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
    let options = SmsChannelOptions {
        provider: Some(TransportProvider::sms(closing.clone())),
        ..SmsChannelOptions::default()
    };
    sms_channel(channel("sms"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
