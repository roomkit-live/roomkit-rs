//! WhatsApp Business and Personal (RFC Appendix A.3 and A.4), through a room and a recording provider.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use roomkit::model::{
    ChannelId, ChannelType, EditContent, EventContent, EventType, InboundMessage, MediaContent,
    ParticipantId, ProviderResult, RichContent, RoomEvent, RoomId, TemplateContent, TextContent,
};
use roomkit::providers::whatsapp::{MockWhatsAppProvider, WhatsAppProvider};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, CountryCode, CreateRoomOptions, RoomKit,
    RoomKitOptions, SendEventOptions, TransportProvider, WhatsappChannelOptions,
    WhatsappPersonalChannelOptions, whatsapp_channel, whatsapp_personal_channel,
};
use serde_json::json;
use std::future::ready;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

struct Changes;

impl WhatsAppProvider for Changes {
    fn changes_by_provider_message_id(&self) -> bool {
        true
    }

    fn send<'a>(
        &'a self,
        _: &'a RoomEvent,
        _: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        ready(Ok(ProviderResult::new(true)))
    }
}

#[test]
fn business_limits_buttons_and_personal_advertises_audio_and_video() {
    let business = whatsapp_channel(channel("business"), WhatsappChannelOptions::default());
    let caps = business.capabilities();
    assert!(caps.supports_buttons && caps.supports_quick_replies);
    assert_eq!(caps.max_buttons, Some(3));
    assert_eq!(caps.caption_max_length, Some(1024));

    let personal = whatsapp_personal_channel(
        channel("personal"),
        WhatsappPersonalChannelOptions::default(),
    );
    let caps = personal.capabilities();
    assert!(caps.supports_audio && caps.supports_video);
    assert_eq!(caps.supported_audio_formats, ["audio/ogg", "audio/mp4"]);
    assert_eq!(caps.supported_video_formats, ["video/mp4"]);
}

#[test]
fn only_personal_uses_native_changes_and_group_addresses() {
    let options = WhatsappPersonalChannelOptions {
        provider: Some(TransportProvider::whatsapp(Changes)),
        default_country_code: Some(CountryCode::new("1").unwrap()),
    };
    let business = whatsapp_channel(
        channel("wa"),
        WhatsappChannelOptions {
            provider: options.provider.clone(),
            default_country_code: options.default_country_code.clone(),
        },
    );
    let personal = whatsapp_personal_channel(channel("private"), options);
    for caps in [
        business.capabilities(),
        whatsapp_personal_channel(channel("bare"), WhatsappPersonalChannelOptions::default())
            .capabilities(),
    ] {
        assert!(
            !caps.supports_edit && !caps.supports_delete && !caps.changes_by_provider_message_id
        );
    }
    let caps = personal.capabilities();
    assert!(caps.supports_edit && caps.supports_delete && caps.changes_by_provider_message_id);
    assert_eq!(business.normalize_address("5550000001"), "+15550000001");
    assert_eq!(personal.normalize_address("5550000001"), "+15550000001");
    let mut incoming =
        InboundMessage::new(channel("private"), "+15550000001", TextContent::new("hi"));
    incoming
        .metadata
        .insert("group_jid".into(), json!("123@g.us"));
    assert_eq!(personal.conversation_address(&incoming), "123@g.us");
    assert_eq!(
        personal.reply_metadata(&incoming)["phone_number"],
        "123@g.us"
    );
    assert_eq!(business.conversation_address(&incoming), "+15550000001");
}

async fn in_room(mock: MockWhatsAppProvider, room: &RoomId) -> RoomKit {
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(RecordingTransport::new(
        channel("bank"),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    ))
    .unwrap();
    kit.register_channel(whatsapp_channel(
        channel("wa"),
        WhatsappChannelOptions {
            provider: Some(TransportProvider::whatsapp(mock)),
            ..WhatsappChannelOptions::default()
        },
    ))
    .unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..CreateRoomOptions::default()
    })
    .await
    .unwrap();
    kit.attach_channel(room, &channel("bank"), AttachChannelOptions::default())
        .await
        .unwrap();
    kit.attach_channel(
        room,
        &channel("wa"),
        AttachChannelOptions {
            metadata: serde_json::from_value(json!({"phone_number": "+15550000001"})).unwrap(),
            ..AttachChannelOptions::default()
        },
    )
    .await
    .unwrap();
    kit
}

// Python: tests/test_channels/test_whatsapp.py::TestWhatsAppMaxLength::test_a_rich_text_a_caption_and_an_edit_reach_the_provider_cut
#[tokio::test]
async fn a_rich_text_a_caption_and_an_edit_reach_the_provider_cut() {
    let mock = MockWhatsAppProvider::new();
    let room = RoomId::new("r1").unwrap();
    let kit = in_room(mock.clone(), &room).await;
    let long = "😀".repeat(30_000);
    let user = |event_type| SendEventOptions {
        event_type,
        participant_id: Some(ParticipantId::new("u1").unwrap()),
        ..SendEventOptions::default()
    };
    let first = kit
        .send_event(
            &room,
            &channel("bank"),
            TextContent::new("Hello"),
            user(EventType::Message),
        )
        .await
        .unwrap();
    let edit = EditContent::new(first.id, TextContent::new(&long));
    kit.send_event(&room, &channel("bank"), edit, user(EventType::Edit))
        .await
        .unwrap();
    let mut rich = RichContent::new(&long);
    rich.plain_text = Some(long.clone());
    rich.quick_replies = vec!["Later".into()];
    let mut photo = MediaContent::new("https://example.com/a.jpg", "image/jpeg").unwrap();
    photo.caption = Some(long.clone());
    let mut template = TemplateContent::new("order_ready");
    template.parameters.insert("1".into(), long.clone());
    template.body = Some(long);
    for content in [
        EventContent::Rich(rich.clone()),
        EventContent::Media(photo.clone()),
        EventContent::Template(template.clone()),
    ] {
        kit.send_event(
            &room,
            &channel("bank"),
            content,
            SendEventOptions::default(),
        )
        .await
        .unwrap();
    }
    kit.close().await.unwrap();
    let sent = mock.sent();
    assert_eq!(sent.len(), 5);
    assert!(sent.iter().all(|send| send.to == "+15550000001"));
    let cut = "😀".repeat(4093) + "...";
    rich.body.clone_from(&cut);
    rich.plain_text = Some(cut);
    photo.caption = Some("😀".repeat(1021) + "...");
    assert_eq!(
        sent[1].event.content,
        EventContent::Text(TextContent::new(format!(
            "Correction: {}...",
            "😀".repeat(4081)
        )))
    );
    assert_eq!(sent[2].event.content, EventContent::Rich(rich));
    assert_eq!(sent[3].event.content, EventContent::Media(photo));
    assert_eq!(sent[4].event.content, EventContent::Template(template));
}
