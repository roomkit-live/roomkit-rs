//! The Telegram channel over its provider (RFC Appendix A.13, §6.7, §10.2),
//! on the tokio runtime: Python's `TelegramChannel` and `TransportChannel`
//! delivering through a `TelegramProvider`. Each test drives the public API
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
    EditContent, EventContent, EventSource, EventType, InboundMessage, MediaContent, Metadata,
    ParticipantId, ProviderResult, Room, RoomContext, RoomEvent, RoomId, TextContent, Timestamp,
};
use roomkit::providers::telegram::{MockTelegramProvider, TelegramProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, ConversationStore,
    CreateRoomOptions, ProcessInboundOptions, RoomKit, RoomKitOptions, SendEventOptions,
    TelegramChannelOptions, TransportChannel, TransportChannelOptions, TransportProvider,
    telegram_channel,
};
use serde_json::json;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room(id: &str) -> RoomId {
    RoomId::new(id).unwrap()
}

/// A Telegram channel `tg` over `mock`.
fn telegram(mock: &MockTelegramProvider) -> TransportChannel {
    let options = TelegramChannelOptions {
        provider: Some(TransportProvider::telegram(mock.clone())),
    };
    telegram_channel(channel("tg"), options)
}

// Python: TelegramChannel over MockTelegramProvider in a kit (probed on
// roomkit 06893b699). A room's message reaches the provider: the event, and
// the chat its binding holds under telegram_chat_id, an integer the attach
// wrote as a string.
#[tokio::test]
async fn a_room_s_message_reaches_the_telegram_provider() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockTelegramProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(telegram(&mock)).unwrap();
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
        metadata: serde_json::from_value(json!({"telegram_chat_id": -100_777})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("tg"), attach)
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
    assert_eq!(to, ["-100777"]);
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Hello"))
    );
}

/// What the Telegram provider receives when a websocket channel of its room
/// sends `content` through `process_inbound`.
async fn reaching_telegram(content: EventContent) -> EventContent {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockTelegramProvider::new();
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(telegram(&mock)).unwrap();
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
        metadata: serde_json::from_value(json!({"telegram_chat_id": 42})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("tg"), attach)
        .await
        .unwrap();
    let inbound = ProcessInboundOptions {
        room_id: Some(room_id),
        ..ProcessInboundOptions::default()
    };
    let message = InboundMessage::new(channel("ws"), "u1", content);
    kit.process_inbound(message, inbound).await.unwrap();
    kit.close().await.unwrap();
    let sent = mock.sent();
    assert_eq!(sent.len(), 1);
    sent.into_iter().next().unwrap().event.content
}

// Python: tests/test_transcoding_rules.py::TestTheDeclarationsChannelsShip::
// test_telegram_and_whatsapp_take_a_caption_of_1024_and_a_text_of_4096. The
// Bot API refuses a caption over 1024 characters and a text over 4096: a
// caption is cut to 1024 with the marker, a text to 4096 (RFC §6.6).
#[tokio::test]
async fn telegram_takes_a_caption_of_1024_and_a_text_of_4096() {
    let grin = "\u{1F600}";
    let photo = |caption: String| {
        let mut photo = MediaContent::new("https://example.com/a.jpg", "image/jpeg").unwrap();
        photo.caption = Some(caption);
        EventContent::Media(photo)
    };
    let text = EventContent::Text(TextContent::new(grin.repeat(4096)));

    assert_eq!(
        reaching_telegram(photo(grin.repeat(1024))).await,
        photo(grin.repeat(1024))
    );
    assert_eq!(
        reaching_telegram(photo(grin.repeat(1025))).await,
        photo(grin.repeat(1021) + "...")
    );
    assert_eq!(reaching_telegram(text.clone()).await, text);
}

/// What the channel's `deliver` gives for an agent's "Hello" to the chat `42`.
async fn delivered(
    channel: &TransportChannel,
) -> Result<roomkit::model::ChannelOutput, ChannelError> {
    let source = EventSource::new(self::channel("agent"), ChannelType::AI);
    let hello = RoomEvent::new(room("room-1"), source, TextContent::new("Hello"));
    let context = RoomContext::new(Room::new(room("room-1")));
    let mut binding = ChannelBinding::at(
        self::channel("tg"),
        room("room-1"),
        ChannelType::TELEGRAM,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    binding.metadata = serde_json::from_value(json!({"telegram_chat_id": "42"})).unwrap();
    channel.deliver(hello, binding, context).await
}

// Python (probed): send(event, to) takes no keyword: a transport channel's
// default the provider has no option for fails the delivery, as Python's
// TypeError, before the provider sends.
#[tokio::test]
async fn a_default_the_telegram_provider_takes_no_option_for_fails_the_delivery() {
    let mock = MockTelegramProvider::new();
    let defaults = Metadata::from_iter([("subject".to_owned(), json!("x"))]);
    let options = TransportChannelOptions {
        provider: Some(TransportProvider::telegram(mock.clone())),
        defaults: Some(defaults),
        ..TransportChannelOptions::default()
    };
    let odd = TransportChannel::new(channel("tg"), ChannelType::TELEGRAM, options);
    let error = delivered(&odd).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "MockTelegramProvider.send() got an unexpected keyword argument 'subject'"
    );
    let class = error
        .downcast_ref::<ClassedError>()
        .map(ClassedError::class);
    assert_eq!(class, Some("TypeError"));
    assert_eq!(mock.sent(), Vec::new());
}

// Python: TELEGRAM_CAPABILITIES, the recipient key telegram_chat_id, and no
// info (TelegramChannel passes no default; probed: {}).
#[test]
fn a_telegram_channel_declares_its_type_s_capabilities_and_addressing() {
    let channel = telegram(&MockTelegramProvider::new());
    let declared = serde_json::to_value(channel.capabilities()).unwrap();
    assert_eq!(
        declared["media_types"],
        json!(["text", "rich", "media", "audio", "video", "location"])
    );
    assert_eq!(declared["max_length"], json!(4096));
    let flags = [
        "supports_buttons",
        "supports_rich_text",
        "supports_typing",
        "supports_reactions",
        "supports_media",
    ];
    assert!(flags.iter().all(|flag| declared[flag] == json!(true)));
    let absent = ["supports_quick_replies", "supports_edit", "supports_delete"];
    assert!(absent.iter().all(|flag| declared[flag] == json!(false)));
    assert_eq!(channel.channel_type(), ChannelType::TELEGRAM);
    assert_eq!(channel.recipient_key().as_deref(), Some("telegram_chat_id"));
    assert_eq!(channel.info(), Metadata::new());
}

/// A provider that counts how often it was closed.
#[derive(Clone, Default)]
struct Closing(Arc<AtomicUsize>);

impl TelegramProvider for Closing {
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
    let options = TelegramChannelOptions {
        provider: Some(TransportProvider::telegram(closing.clone())),
    };
    telegram_channel(channel("tg"), options).close().await;
    assert_eq!(closing.0.load(Ordering::SeqCst), 1);
}

/// A Telegram provider that changes a message by Telegram's ids, as
/// roomkit-providers' `TelegramBotProvider` does: it answers each send with
/// the next message id, from 70, and keeps the content it was handed.
#[derive(Clone, Default)]
struct ByIds(Arc<Mutex<Vec<EventContent>>>);

impl TelegramProvider for ByIds {
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        _to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let mut handed = self.0.lock().unwrap();
        handed.push(event.content.clone());
        let mut result = ProviderResult::new(true);
        result.provider_message_id = Some((69 + handed.len()).to_string());
        ready(Ok(result))
    }

    fn changes_by_provider_message_id(&self) -> bool {
        true
    }
}

// Python: tests/test_providers/test_telegram_bot.py::TestTelegramChanges::
// test_a_message_is_edited_then_deleted_by_its_telegram_id_through_the_kit
// (RMK-2456, RFC §6.6, Appendix A.13). A provider that changes a message by
// Telegram's ids makes its channel declare edits and deletes; the message's
// delivery keeps the id, and the edit and the delete are handed it.
#[tokio::test]
async fn a_provider_that_changes_by_telegram_s_ids_is_handed_the_change_with_them() {
    let provider = ByIds::default();
    let tg = telegram_channel(
        channel("tg"),
        TelegramChannelOptions {
            provider: Some(TransportProvider::telegram(provider.clone())),
        },
    );
    let declared = tg.capabilities();
    assert!(declared.supports_edit && declared.supports_delete);
    assert!(declared.changes_by_provider_message_id);
    let kit = RoomKit::new(RoomKitOptions::default());
    let ws = RecordingTransport::new(
        channel("ws"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(ws).unwrap();
    kit.register_channel(tg).unwrap();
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
        metadata: serde_json::from_value(json!({"telegram_chat_id": "9"})).unwrap(),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("tg"), attach)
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
    let edit = EditContent::new(hello.id.clone(), TextContent::new("Hello, fixed"));
    kit.send_event(&room_id, &channel("ws"), edit, as_u1(EventType::Edit))
        .await
        .unwrap();
    let delete = DeleteContent::new(hello.id.clone());
    kit.send_event(&room_id, &channel("ws"), delete, as_u1(EventType::Delete))
        .await
        .unwrap();
    let stored = kit.store().get_event(&hello.id).await.unwrap().unwrap();
    kit.close().await.unwrap();

    assert_eq!(
        stored.delivery_results["tg"]["provider_message_id"],
        json!("70")
    );
    let handed = provider.0.lock().unwrap().clone();
    let ids = Some(vec!["70".to_owned()]);
    let edited = EditContent {
        target_provider_message_ids: ids.clone(),
        ..EditContent::new(hello.id.clone(), TextContent::new("Hello, fixed"))
    };
    let deleted = DeleteContent {
        target_provider_message_ids: ids,
        ..DeleteContent::new(hello.id.clone())
    };
    assert_eq!(
        handed,
        [
            EventContent::Text(TextContent::new("Hello")),
            EventContent::Edit(edited),
            EventContent::Delete(deleted),
        ]
    );
}
