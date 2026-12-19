use super::*;
use roomkit::{
    AttachChannelOptions, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{ChannelId, ParticipantId},
    recorder::ChannelRecordingConfig,
    voice::{AudioChunk, JoinOptions, PlayOptions, VoiceSession, VoiceSessionOptions},
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    StartSessionOptions,
};

pub(super) async fn join(
    kit: &RoomKit,
    id: &ChannelId,
    rec: &Arc<Recorder>,
    name: &str,
) -> Result<Arc<VoiceSession>, ChannelError> {
    let room = start(kit, rec).await?;
    kit.attach_channel(&room, id, AttachChannelOptions::default())
        .await?;
    let session = Arc::new(VoiceSession::new(
        name.to_owned(),
        room.clone(),
        ParticipantId::new(name)?,
        id.clone(),
        VoiceSessionOptions::default(),
    ));
    kit.join(
        &room,
        id,
        JoinOptions {
            session: Some(session),
            ..Default::default()
        },
    )
    .await
}

fn wav(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::from(b"RIFF\x64\x01\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\x3e\0\0\0\x7d\0\0\x02\0\x10\0data\x40\x01\0\0");
    bytes.extend(sample.to_le_bytes().repeat(160));
    bytes
}

async fn speak(
    voice: &VoiceChannel,
    session: &VoiceSession,
    value: i16,
) -> Result<(), ChannelError> {
    let input = voice.bound_input(session).ok_or("missing voice input")?;
    input
        .feed_audio(AudioChunk::new(value.to_le_bytes().repeat(160).into()))
        .await?;
    input.finish_input();
    tokio::time::timeout(std::time::Duration::from_secs(3), input.wait()).await??;
    Ok(())
}

// Python: tests/test_recording_session_scope.py::test_a_session_writes_only_its_own_track
// Python: tests/test_recording_session_scope.py::test_speech_to_one_room_is_not_mixed_into_another_rooms_recording
#[tokio::test]
async fn a_session_writes_only_its_own_track() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::new(MockRealtimeTransport::new())),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let a = Arc::new(Recorder::default());
    let b = Arc::new(Recorder::default());
    let late = Arc::new(Recorder::default());
    let alice = join(&kit, &id, &a, "alice").await?;
    let bob = join(&kit, &id, &b, "bob").await?;
    voice.play(&bob, wav(2_000), PlayOptions::default()).await?;
    kit.start_room_recording(
        &bob.room_id,
        vec![late.binding()],
        roomkit::StartRoomRecordingOptions::default(),
    )
    .await?;
    speak(&voice, &alice, 1000).await?;
    speak(&voice, &bob, 3000).await?;
    assert_eq!(
        *a.data.lock().unwrap(),
        [("audio:alice".to_owned(), 1000_i16.to_le_bytes().repeat(160))]
    );
    assert_eq!(
        *b.data.lock().unwrap(),
        [("audio:bob".to_owned(), 5000_i16.to_le_bytes().repeat(160))]
    );
    assert_eq!(
        *late.data.lock().unwrap(),
        [("audio:bob".to_owned(), 3000_i16.to_le_bytes().repeat(160))]
    );
    kit.leave(&alice).await?;
    kit.leave(&bob).await?;
    for rec in [a, b, late] {
        assert!(rec.tracks.lock().unwrap().is_empty());
    }
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn classic_recording_can_be_disabled_on_the_channel() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            recording: Some(ChannelRecordingConfig::default()),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice))?;
    let rec = Arc::new(Recorder::default());
    let session = join(&kit, &id, &rec, "alice").await?;
    assert!(rec.tracks.lock().unwrap().is_empty());
    kit.leave(&session).await?;
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn realtime_records_both_directions_only_when_enabled() -> Result<(), ChannelError> {
    for enabled in [false, true] {
        let kit = RoomKit::new(RoomKitOptions::default());
        let id = ChannelId::new("realtime")?;
        let provider = Arc::new(MockRealtimeProvider::default());
        let transport = Arc::new(MockRealtimeTransport::new());
        let voice = RealtimeVoiceChannel::new(
            id.clone(),
            Arc::<MockRealtimeProvider>::clone(&provider),
            Arc::<MockRealtimeTransport>::clone(&transport),
            RealtimeVoiceChannelOptions {
                recording: enabled.then(|| ChannelRecordingConfig {
                    audio: true,
                    ..Default::default()
                }),
                input_sample_rate: 16_000,
                output_sample_rate: 16_000,
                ..Default::default()
            },
        )?;
        kit.register_channel(voice.clone())?;
        let rec = Arc::new(Recorder::default());
        let room = start(&kit, &rec).await?;
        kit.attach_channel(&room, &id, AttachChannelOptions::default())
            .await?;
        let session = voice
            .start_session(
                room,
                ParticipantId::new("alice")?,
                Arc::new(()),
                StartSessionOptions::default(),
            )
            .await?;
        let mic = 1200_i16.to_le_bytes().repeat(320);
        let output = (-700_i16).to_le_bytes().repeat(320);
        transport
            .simulate_client_audio(&session, mic.clone().into())
            .await?;
        provider.simulate_response_start(&session).await?;
        provider
            .simulate_audio(&session, output.clone().into())
            .await?;
        provider.simulate_response_end(&session).await?;
        voice.drain_media(&session).await;
        voice.end_session(&session).await;
        let id = format!("audio:{}", session.id);
        let expected = if enabled {
            vec![(id.clone(), mic), (id, output)]
        } else {
            Vec::new()
        };
        assert_eq!(*rec.data.lock().unwrap(), expected);
        assert!(rec.tracks.lock().unwrap().is_empty());
        kit.close().await?;
    }
    Ok(())
}

#[path = "../support/calls.rs"]
mod calls;

#[tokio::test]
async fn a_combined_call_records_both_tracks_and_releases_them_together() -> Result<(), ChannelError>
{
    use roomkit::{
        AudioVideoChannel, AudioVideoChannelOptions,
        video::{VideoBackend, VideoFrame, VideoFrameOptions},
    };
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("call")?;
    let backend = calls::Calls::new(None);
    let channel = AudioVideoChannel::new(
        id.clone(),
        Arc::<calls::Calls>::clone(&backend),
        AudioVideoChannelOptions::default(),
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let rec = Arc::new(Recorder::default());
    let room = start(&kit, &rec).await?;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let call = backend.incoming(&room, "alice", true)?;
    let session = kit
        .join(
            &room,
            &id,
            JoinOptions {
                session: Some(call),
                ..Default::default()
            },
        )
        .await?;
    let track = backend.tracks.get_session("alice").ok_or("missing video")?;
    let frame = VideoFrame::new(
        vec![1, 2, 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            keyframe: true,
            ..Default::default()
        },
    )?;
    backend.tracks.deliver(&track, &frame);
    speak(&channel, &session, 42).await?;
    kit.leave(&session).await?;
    kit.close().await?;
    let mut chunks = rec.data.lock().unwrap().clone();
    chunks.sort();
    assert_eq!(
        chunks,
        [
            ("audio:alice".to_owned(), 42_i16.to_le_bytes().repeat(160)),
            ("video:alice".to_owned(), vec![1, 2, 3])
        ]
    );
    assert!(rec.tracks.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn a_pending_video_track_cannot_expose_audio_to_a_refused_call() -> Result<(), ChannelError> {
    use roomkit::{AudioVideoChannel, AudioVideoChannelOptions};
    let (release, wait) = std::sync::mpsc::channel();
    let recorder = Arc::new(Recorder {
        refuse_video_after: Some(Mutex::new(wait)),
        ..Default::default()
    });
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("call")?;
    let backend = calls::Calls::new(None);
    let channel = AudioVideoChannel::new(
        id.clone(),
        Arc::<calls::Calls>::clone(&backend),
        AudioVideoChannelOptions {
            voice_kwargs: VoiceChannelOptions {
                bridge: Some(roomkit::voice::AudioBridgeConfig::default()),
                ..Default::default()
            },
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = start(&kit, &recorder).await?;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let alice = backend.incoming(&room, "alice", true)?;
    let mut join = std::pin::pin!(kit.join(
        &room,
        &id,
        JoinOptions {
            session: Some(Arc::clone(&alice)),
            ..Default::default()
        }
    ));
    tokio::select! {
        result = &mut join => return Err(format!("admission ended too early: {result:?}").into()),
        () = recorder.wrote.notified() => {}
    }
    let play = channel.play(&alice, wav(300), PlayOptions::default()).await;
    let input = channel.bound_input(&alice).ok_or("missing reservation")?;
    input
        .feed_audio(AudioChunk::new(42_i16.to_le_bytes().repeat(160).into()))
        .await?;
    release.send(())?;
    assert!(join.await.is_err());
    assert!(play.is_err());
    assert!(channel.bound_input(&alice).is_none());
    kit.close().await?;
    assert!(recorder.data.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn transfer_refused_by_room_recorder_preserves_original_feed() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            backend: Some(Arc::new(MockRealtimeTransport::new())),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let original = Arc::new(Recorder::default());
    let session = join(&kit, &id, &original, "alice").await?;
    let destination = start(
        &kit,
        &Arc::new(Recorder {
            refuse_track: true,
            ..Default::default()
        }),
    )
    .await?;
    kit.attach_channel(&destination, &id, AttachChannelOptions::default())
        .await?;
    let options = JoinOptions {
        session: Some(Arc::clone(&session)),
        ..Default::default()
    };
    assert!(kit.join(&destination, &id, options).await.is_err());
    speak(&voice, &session, 1000).await?;
    assert_eq!(original.data.lock().unwrap().len(), 1);
    kit.close().await?;
    Ok(())
}
