//! iMessage conversation routing and replies (RFC Appendix A.19).
#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use roomkit::model::{ChannelId, ChannelType, EventContent, InboundMessage, TextContent};
use roomkit::providers::imessage::{IMessageProvider, MockIMessageProvider};
use roomkit::{
    Channel, ImessageChannelOptions, PostOptions, ProcessInboundOptions, RoomKit, RoomKitOptions,
    TransportProvider, imessage_channel,
};
use serde_json::json;

fn inbound(chat: &str) -> InboundMessage {
    let mut message = InboundMessage::new(
        ChannelId::new("line").unwrap(),
        "user@example.com",
        TextContent::new("Hello"),
    );
    message.metadata.insert("chat_id".into(), json!(chat));
    message
}

#[tokio::test]
async fn replies_follow_the_chat_and_preserve_the_author() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let mock = MockIMessageProvider::new();
    let channel = imessage_channel(
        ChannelId::new("line").unwrap(),
        ImessageChannelOptions {
            provider: Some(TransportProvider::imessage(mock.clone())),
        },
    );
    assert_eq!(channel.channel_type(), ChannelType::IMESSAGE);
    assert_eq!(channel.recipient_key().as_deref(), Some("imessage_chat_id"));
    assert_eq!(
        channel.capabilities(),
        roomkit::model::ChannelCapabilities::default()
    );
    assert!(channel.reply_metadata(&inbound("")).is_empty());
    kit.register_channel(channel).unwrap();
    let mut rooms = Vec::new();
    for chat in ["one", "one", "two"] {
        let event = kit
            .process_inbound(inbound(chat), ProcessInboundOptions::default())
            .await
            .unwrap()
            .event
            .unwrap();
        assert_eq!(
            event.source.participant_id.unwrap().to_string(),
            "user@example.com"
        );
        rooms.push(event.room_id);
    }
    assert_eq!(rooms[0], rooms[1]);
    assert_ne!(rooms[0], rooms[2]);
    kit.post(
        &rooms[0],
        TextContent::new("Answer"),
        PostOptions::default(),
    )
    .await
    .unwrap();
    kit.close().await.unwrap();
    let sent = mock.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].to, "one");
    assert_eq!(
        sent[0].event.content,
        EventContent::Text(TextContent::new("Answer"))
    );
    assert!(mock.verify_signature(b"{}", "bad").is_err());
}
