//! Explicit snapshot boundaries while a recognizer is still working.
use super::*;
use roomkit::{
    AttachChannelOptions, CreateRoomOptions, FlushSttOptions,
    voice::{AudioFrame, VoiceChannelSession},
};
use tokio::sync::Notify;

#[derive(Default)]
struct SlowStt {
    frames: Mutex<Vec<AudioFrame>>,
    started: Notify,
    resume: Notify,
}

impl SttProvider for SlowStt {
    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let SttAudio::Frame(frame) = audio else {
                return Err("expected a complete audio frame".into());
            };
            self.frames.lock().unwrap().push(frame);
            self.started.notify_one();
            self.resume.notified().await;
            Ok(TranscriptionResult::new("hello"))
        })
    }
}

async fn room(
    stt: Arc<SlowStt>,
) -> Result<(RoomKit, VoiceChannel, roomkit::model::ChannelBinding), ChannelError> {
    let kit = RoomKit::new(roomkit::RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            stt: Some(stt),
            batch_mode: true,
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    let binding = kit
        .attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;
    Ok((kit, voice, binding))
}

fn bind(
    channel: &VoiceChannel,
    binding: &roomkit::model::ChannelBinding,
    id: &str,
) -> Result<(Arc<VoiceSession>, VoiceChannelSession), ChannelError> {
    let session = Arc::new(VoiceSession::new(
        id.into(),
        binding.room_id.clone(),
        ParticipantId::new(id)?,
        binding.channel_id.clone(),
        VoiceSessionOptions::default(),
    ));
    let input = channel.bind_session(Arc::clone(&session), &binding.room_id, binding.clone())?;
    Ok((session, input))
}

#[tokio::test]
async fn a_pending_flush_does_not_consume_new_audio_or_another_session() -> Result<(), ChannelError>
{
    let stt = Arc::new(SlowStt::default());
    let (kit, voice, binding) = room(Arc::clone(&stt)).await?;
    let (one, input) = bind(&voice, &binding, "one")?;
    let (two, other) = bind(&voice, &binding, "two")?;
    let frame = AudioChunk::new(vec![1, 2].into());
    input.feed_audio(frame.clone()).await?;
    let flush = tokio::spawn({
        let one = Arc::clone(&one);
        let voice = voice.clone();
        async move { voice.flush_stt(&one, FlushSttOptions::default()).await }
    });
    tokio::time::timeout(Duration::from_secs(3), stt.started.notified()).await?;
    assert_eq!(voice.stt_buffer_size(&one), 0);
    input.feed_audio(frame.clone()).await?;
    other.feed_audio(frame.clone()).await?;
    assert_eq!(voice.clear_stt_buffer(&two)?, 2);
    assert_eq!(voice.stt_buffer_size(&one), 2);
    assert_eq!(
        voice
            .flush_stt(&two, FlushSttOptions::default())
            .await?
            .text,
        ""
    );
    stt.resume.notify_one();
    assert_eq!(flush.await??.text, "hello");
    assert_eq!(voice.clear_stt_buffer(&one)?, 2);
    assert_eq!(stt.frames.lock().unwrap()[0].data, frame.data);
    assert_eq!(stt.frames.lock().unwrap().len(), 1);
    kit.close().await?;
    Ok(())
}

#[test]
fn batch_input_needs_a_recognizer_and_the_caller_owns_its_boundaries() -> Result<(), ChannelError> {
    use roomkit::voice::pipeline::{
        AudioPipelineConfig, EnergyVadProvider, EnergyVadProviderOptions,
    };

    let id = ChannelId::new("phone")?;
    let mut options = VoiceChannelOptions {
        batch_mode: true,
        ..Default::default()
    };
    let missing =
        VoiceChannel::<roomkit::InMemoryStore>::new(id.clone(), options.clone()).unwrap_err();
    assert!(missing.to_string().contains("requires an STT provider"));
    options.stt = Some(Arc::new(SlowStt::default()));
    options.pipeline = Some(AudioPipelineConfig {
        vad: Some(Arc::new(EnergyVadProvider::new(
            EnergyVadProviderOptions::default(),
        ))),
        ..Default::default()
    });
    let incompatible = VoiceChannel::<roomkit::InMemoryStore>::new(id, options).unwrap_err();
    assert!(incompatible.to_string().contains("incompatible with VAD"));
    Ok(())
}
