//! The RCS channel over its provider (RFC Appendix A.7, §6.7, §10.2), on
//! the tokio runtime: Python's `RCSChannel` and `TransportChannel`
//! delivering through an `RCSProvider`. Each test drives the public API as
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
use roomkit::providers::rcs::{
    MockRcsProvider, MockRcsProviderOptions, RcsDeliveryResult, RcsProvider, SendOptions,
};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    ProcessInboundOptions, RcsChannelOptions, RoomKit, RoomKitOptions, TransportChannel,
    TransportChannelOptions, TransportProvider, rcs_channel,
};
use serde_json::{Value, json};

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A mock that falls back to SMS where a send allows it.
fn falling_back() -> MockRcsProvider {
    MockRcsProvider::new(MockRcsProviderOptions {
        simulate_fallback: true,
        ..MockRcsProviderOptions::default()
    })
}

/// An RCS channel `id` over `mock`, its fallback setting `fallback`.
fn rcs(id: &str, mock: &MockRcsProvider, fallback: bool) -> TransportChannel {
    let options = RcsChannelOptions {
        provider: Some(TransportProvider::rcs(mock.clone())),
        fallback,
        ..RcsChannelOptions::default()
    };
    rcs_channel(channel(id), options)
}

/// A binding of `rcs` in `room-1` holding `metadata`.
fn binding(metadata: Value) -> ChannelBinding {
    let mut binding = ChannelBinding::at(
        channel("rcs"),
        room("room-1"),
        ChannelType::RCS,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(metadata).unwrap();
    binding
}

/// What the channel's `deliver` gives for an agent's "Hello" to
/// `+15550000002`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let binding = binding(json!({"phone_number": "+15550000002"}));
    channel.deliver(hello, binding, context).await
}

/// A kit with a websocket channel `ws` and `channels`, each bound in
/// `room-1` to the phone number beside it.
async fn kit_with(channels: Vec<(TransportChannel, &str)>) -> RoomKit {
    let kit = RoomKit::new(RoomKitOptions::default());
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    let room_id = room("room-1");
    let create = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room_id, &channel("ws"), AttachChannelOptions::default())
        .await
        .unwrap();
    for (transport, number) in channels {
        let id = transport.channel_id().clone();
        kit.register_channel(transport).unwrap();
        let attach = AttachChannelOptions {
            metadata: serde_json::from_value(json!({"phone_number": number})).unwrap(),
            ..AttachChannelOptions::default()
        };
        kit.attach_channel(&room_id, &id, attach).await.unwrap();
    }
    kit
}

// Python: RCSChannel over MockRCSProvider(simulate_fallback=True) in a kit
// (probed on roomkit 3d43ae65f). A room's message reaches each provider:
// the event, the recipient its binding holds under phone_number, stored
// normalized as it was attached, and the channel's fallback setting; the
// delivery result is the ProviderResult part of what the provider answered
// (mock_sms_1 where it fell back, mock_rcs_1 where it could not), as
// Python's serialized result is (HITL ecd2e2ab).
#[tokio::test]
async fn a_room_s_message_reaches_the_rcs_provider_with_its_fallback_setting() {
    let falls = falling_back();
    let only = falling_back();
    let kit = kit_with(vec![
        (rcs("rcs", &falls, true), "+1 555 000 0002"),
        (rcs("rcs-only", &only, false), "+15550000003"),
    ])
    .await;
    let message = InboundMessage::new(channel("ws"), "u1", TextContent::new("Hello"));
    let inbound = ProcessInboundOptions {
        room_id: Some(room("room-1")),
        ..ProcessInboundOptions::default()
    };
    let result = kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();

    let read = |mock: &MockRcsProvider| -> Vec<(String, bool)> {
        let calls = mock.calls();
        calls
            .into_iter()
            .map(|call| (call.to, call.fallback))
            .collect()
    };
    assert_eq!(read(&falls), [("+15550000002".to_owned(), true)]);
    assert_eq!(read(&only), [("+15550000003".to_owned(), false)]);
    assert_eq!(
        falls.calls()[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
    let answered = |id: &str| {
        let delivered = &result.delivery_results[&channel(id)];
        serde_json::to_value(delivered.provider_result.as_ref().unwrap()).unwrap()
    };
    let part = |id: &str| json!({"success": true, "provider_message_id": id, "error": null, "metadata": {}});
    assert_eq!(answered("rcs"), part("mock_sms_1"));
    assert_eq!(answered("rcs-only"), part("mock_rcs_1"));
}

// Python: a provider's send reads its fallback keyword as `if fallback:`,
// and allows the fallback when the channel passes none (send's
// fallback=True). A channel built on TransportChannel with no default, or
// with a default that is not a boolean, hands its provider that reading; a
// null default is read from the binding, which holds none here, so the
// send is handed None.
#[tokio::test]
async fn the_fallback_keyword_is_read_as_python_s_provider_reads_it() {
    let read = |defaults: Option<Value>| {
        let mock = MockRcsProvider::default();
        let defaults = defaults.map(|said| Metadata::from_iter([("fallback".to_owned(), said)]));
        let options = TransportChannelOptions {
            provider: Some(TransportProvider::rcs(mock.clone())),
            defaults,
            ..TransportChannelOptions::default()
        };
        (
            TransportChannel::new(channel("rcs"), ChannelType::RCS, options),
            mock,
        )
    };
    let mut fallbacks = Vec::new();
    let defaults = [
        None,
        Some(json!(false)),
        Some(json!(0)),
        Some(json!("")),
        Some(json!(null)),
        Some(json!("yes")),
    ];
    for said in defaults {
        let (channel, mock) = read(said);
        delivered(&channel).await.unwrap();
        fallbacks.push(mock.calls()[0].fallback);
    }
    assert_eq!(fallbacks, [true, false, false, false, false, true]);
}

// Python: send(event, to, *, fallback=True) takes no from_: a transport
// channel's default the RCS provider has no option for fails the delivery,
// as Python's TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_rcs_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockRcsProvider::default();
    let defaults = Metadata::from_iter([("from_".to_owned(), json!("+15550000001"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::rcs(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("rcs"), ChannelType::RCS, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockRCSProvider.send() got an unexpected keyword argument 'from_'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.calls(), Vec::new());
}

// Python: RCS_CAPABILITIES, the recipient key phone_number, and the
// fallback setting RCSChannel shows as its info (probed: {"fallback":
// True}, {"fallback": False}).
#[test]
fn an_rcs_channel_declares_its_type_s_capabilities_and_addressing() {
    let mock = MockRcsProvider::default();
    let channel = rcs("rcs", &mock, true);
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(declared["media_types"], json!(["text", "rich", "media"]));
    assert_eq!(declared["max_length"], json!(8000));
    let flags = [
        "supports_read_receipts",
        "supports_typing",
        "supports_rich_text",
        "supports_buttons",
        "supports_quick_replies",
        "supports_cards",
        "supports_media",
    ];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    let unsupported = ["supports_edit", "supports_delete"];
    assert!(
        unsupported
            .iter()
            .all(|flag| declared[flag] == json!(false))
    );
    assert_eq!(channel.channel_type(), ChannelType::RCS);
    assert_eq!(channel.recipient_key().as_deref(), Some("phone_number"));
    let info = |fallback| Metadata::from_iter([("fallback".to_owned(), json!(fallback))]);
    assert_eq!(channel.info(), info(true));
    let unset = rcs_channel(self::channel("rcs"), RcsChannelOptions::default());
    assert_eq!(unset.info(), info(true));
    assert_eq!(rcs("rcs", &mock, false).info(), info(false));
}

/// A provider that answers with metadata, and counts how often it was
/// closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl RcsProvider for Closing {
    fn sender_id(&self) -> &'static str {
        "agent"
    }

    fn send<'a>(
        &'a self,
        _event: &'a RoomEvent,
        _to: &'a str,
        _options: SendOptions,
    ) -> impl Future<Output = Result<RcsDeliveryResult, ChannelError>> + Send + 'a {
        let metadata = Metadata::from_iter([("segments".to_owned(), json!(2))]);
        ready(Ok(RcsDeliveryResult {
            provider_message_id: Some("RCS1".to_owned()),
            metadata,
            channel_used: "sms".to_owned(),
            fallback: true,
            ..RcsDeliveryResult::new(true)
        }))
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

// Python: the output's provider_result is the provider's answer; Rust keeps
// its ProviderResult part, its metadata among it (HITL ecd2e2ab).
#[tokio::test]
async fn the_output_holds_the_provider_result_part_of_the_answer() {
    let options = RcsChannelOptions {
        provider: Some(TransportProvider::rcs(Closing::default())),
        ..RcsChannelOptions::default()
    };
    let output = delivered(&rcs_channel(channel("rcs"), options))
        .await
        .unwrap();
    let expected = ProviderResult {
        provider_message_id: Some("RCS1".to_owned()),
        metadata: Metadata::from_iter([("segments".to_owned(), json!(2))]),
        ..ProviderResult::new(true)
    };
    assert_eq!(output.provider_result, Some(expected));
}

// Python: Channel.close awaits its provider's close.
#[tokio::test]
async fn closing_the_channel_closes_its_provider() {
    let closing = Closing::default();
    let options = RcsChannelOptions {
        provider: Some(TransportProvider::rcs(closing.clone())),
        ..RcsChannelOptions::default()
    };
    rcs_channel(channel("rcs"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}
