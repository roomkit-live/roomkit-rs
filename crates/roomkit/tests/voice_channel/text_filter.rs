//! A Python-style stateful filter sees one response at a time on all voice paths.
use super::*;
use roomkit::{
    AttachChannelOptions, Channel, CreateRoomOptions, ProcessInboundOptions, RoomKitOptions,
    model::{ChannelType, EventSource, InboundMessage, RoomContext, RoomEvent, TextContent},
    voice::TtsStreamFilter,
};

#[derive(Clone, Default)]
struct HideBrackets {
    inside: bool,
}
impl TtsStreamFilter for HideBrackets {
    fn reset(&mut self) {
        self.inside = false;
    }
    fn feed(&mut self, chunk: &str) -> String {
        assert_ne!(chunk, "private");
        let mut out = String::new();
        for ch in chunk.chars() {
            match ch {
                '[' => self.inside = true,
                ']' => self.inside = false,
                _ if !self.inside => out.push(ch),
                _ => {}
            }
        }
        out
    }
    fn flush(&mut self) -> String {
        String::new()
    }
}

#[tokio::test]
async fn say_whole_delivery_and_stream_filter_only_the_spoken_copy() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("speaker")?;
    let backend = Arc::new(MockRealtimeTransport::new());
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            tts: Some(Arc::new(Speech)),
            backend: Some(Arc::<MockRealtimeTransport>::clone(&backend)),
            tts_filter: Some(Arc::new(HideBrackets::default())),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let ai = ChannelId::new("assistant")?;
    let model = MockAiProvider::new(MockAiProviderOptions {
        responses: vec!["C[hidden words]D[unfinished".into()],
        streaming: true,
        ..Default::default()
    });
    kit.register_channel(AiChannel::new(
        ai.clone(),
        model,
        AiChannelOptions::default(),
    )?)?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    let binding = kit
        .attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;
    kit.attach_channel(&room.id, &ai, AttachChannelOptions::default())
        .await?;
    let ctx = RoomContext::new(room.clone());
    let session = Arc::new(VoiceSession::new(
        "headset".into(),
        room.id.clone(),
        ParticipantId::new("listener")?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    let _input = voice.bind_session(Arc::clone(&session), &room.id, binding.clone())?;
    let source = EventSource::new(ChannelId::new("assistant")?, ChannelType::AI);
    let event = RoomEvent::new(room.id.clone(), source, TextContent::new("B[hidden]"));
    voice.say(&session, "[only hidden]", None).await?;
    assert_eq!(backend.sent_audio().len(), 0);
    voice.say(&session, "A[hidden]", None).await?;
    let mut private = event.clone();
    private.visibility = roomkit::model::Visibility::Internal;
    private.content = TextContent::new("private").into();
    voice.deliver(private, binding.clone(), ctx.clone()).await?;
    voice.deliver(event.clone(), binding, ctx).await?;
    let inbound = InboundMessage::new(id, "listener", TextContent::new("Test."));
    let result = kit
        .process_inbound(
            inbound,
            ProcessInboundOptions {
                room_id: Some(room.id.clone()),
                ..Default::default()
            },
        )
        .await?;
    assert!(
        result
            .response_events
            .iter()
            .any(|e| e.content == TextContent::new("C[hidden words]D[unfinished").into())
    );
    voice.say(&session, "E", None).await?;
    let heard: Vec<u8> = backend
        .sent_audio()
        .into_iter()
        .flat_map(|(_, pcm)| pcm.to_vec())
        .collect();
    assert_eq!(heard, b"ABCDE");
    assert_eq!(event.content, TextContent::new("B[hidden]").into());
    voice.unbind_session(&session);
    kit.close().await?;
    Ok(())
}

#[test]
fn a_plain_filter_accepts_a_complete_utterance_or_one_delta() {
    let mut f = |text: &str| text.replace('*', "");
    assert_eq!(f.apply("Some **words**."), "Some words.");
    assert_eq!(f.feed("*word"), "word");
    assert_eq!(f.feed("s*."), "s.");
    assert_eq!(f.flush(), "");
}
