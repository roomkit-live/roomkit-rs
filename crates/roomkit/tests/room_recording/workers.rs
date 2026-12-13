//! Recording consent, cancellation and isolation across queues.
use super::*;
use roomkit::{
    AttachChannelOptions, ConversationStore, VoiceChannel, VoiceChannelOptions, framework_aware,
    model::{ChannelId, ParticipantId},
    recorder::ChannelRecordingConfig,
    voice::AudioChunk,
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    StartSessionOptions,
};
use std::time::Duration;

#[tokio::test]
async fn audio_queued_before_consent_is_not_replayed() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let first = Arc::new(Recorder::default());
    let late = Arc::new(Recorder::default());
    let session = channels::join(&kit, &id, &first, "alice").await?;
    let input = voice.bound_input(&session).ok_or("missing input")?;
    input.feed_audio(AudioChunk::new(vec![1, 2].into())).await?;
    kit.start_room_recording(
        &session.room_id,
        vec![late.binding()],
        roomkit::StartRoomRecordingOptions::default(),
    )
    .await?;
    input.feed_audio(AudioChunk::new(vec![3, 4].into())).await?;
    input.finish_input();
    input.wait().await?;
    assert_eq!(first.data.lock().unwrap().len(), 2);
    assert_eq!(
        *late.data.lock().unwrap(),
        [("audio:alice".into(), vec![3, 4])]
    );
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn resampling_history_stays_with_the_original_recorder() -> Result<(), ChannelError> {
    for rate in [16_000, 48_000] {
        check_history(rate, false).await?;
    }
    check_history(48_000, true).await
}

async fn check_history(rate: u32, pipeline: bool) -> Result<(), ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract, pipeline::AudioPipelineConfig};
    let samples = usize::try_from(rate / 50)?;
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("rt")?;
    let transport = Arc::new(MockRealtimeTransport::new());
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        Arc::new(MockRealtimeProvider::default()),
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions {
            transport_sample_rate: Some(rate),
            pipeline: pipeline.then(|| AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_inbound_format: AudioFormat {
                        sample_rate: rate,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            }),
            recording: Some(ChannelRecordingConfig {
                audio: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(channel.clone())?;
    let first = Arc::new(Recorder::default());
    let late = Arc::new(Recorder::default());
    let room = start(&kit, &first).await?;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let session = channel
        .start_session(
            room.clone(),
            ParticipantId::new("alice")?,
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await?;
    transport
        .simulate_client_audio(&session, 3000_i16.to_le_bytes().repeat(samples).into())
        .await?;
    kit.start_room_recording(
        &room,
        vec![late.binding()],
        roomkit::StartRoomRecordingOptions::default(),
    )
    .await?;
    transport
        .simulate_client_audio(&session, vec![0; samples * 2].into())
        .await?;
    channel.end_session(&session).await;
    kit.close().await?;
    let bytes = |rec: &Recorder| {
        rec.data
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, d)| d.iter().copied())
            .collect::<Vec<_>>()
    };
    assert!(bytes(&first).iter().any(|b| *b != 0));
    let silence = bytes(&late);
    assert!(silence.len() > 960, "the delayed tail was not flushed");
    assert!(silence.iter().all(|b| *b == 0));
    Ok(())
}

#[tokio::test]
async fn a_stalled_writer_cannot_hold_another_or_release_the_provider_early()
-> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let (resume, rx) = std::sync::mpsc::channel();
    let slow = Arc::new(Recorder {
        blocked: Some(Mutex::new(rx)),
        ..Default::default()
    });
    let fast = Arc::new(Recorder::default());
    let session = channels::join(&kit, &id, &slow, "alice").await?;
    kit.start_room_recording(
        &session.room_id,
        vec![fast.binding()],
        roomkit::StartRoomRecordingOptions::default(),
    )
    .await?;
    let input = voice.bound_input(&session).ok_or("missing input")?;
    input.feed_audio(AudioChunk::new(vec![1, 2].into())).await?;
    tokio::time::timeout(Duration::from_secs(3), fast.wrote.notified()).await?;
    assert_ne!(
        *fast.write_thread.lock().unwrap(),
        Some(std::thread::current().id())
    );
    let results = kit
        .stop_room_recording(
            &session.room_id,
            roomkit::StopRoomRecordingOptions::default(),
        )
        .await?;
    assert_eq!(results.len(), 1);
    assert_eq!(fast.stopped.load(Ordering::SeqCst), 1);
    assert_eq!(slow.stopped.load(Ordering::SeqCst), 0);
    kit.close().await?;
    assert_eq!(slow.closed.load(Ordering::SeqCst), 0);
    resume.send(())?;
    tokio::time::timeout(Duration::from_secs(2), slow.released.notified()).await?;
    assert_eq!(slow.stopped_at_close.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn stop_does_not_publish_old_urls_to_a_recreated_room() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let rec = Arc::new(Recorder::default());
    let observed = Arc::new(AtomicUsize::default());
    let counter = Arc::clone(&observed);
    kit.hook(
        HookTrigger::OnRecordingStopped,
        move |_: RecordingStoppedEvent, _: RoomContext| {
            counter.fetch_add(1, Ordering::SeqCst);
            async {}
        },
        observer(),
    )?;
    let room = start(&kit, &rec).await?;
    let mut other = kit
        .get_room(&room, roomkit::GetRoomOptions::default())
        .await?;
    assert!(kit.store().delete_room(&room).await?);
    other.organization_id = Some("other".into());
    kit.store().create_room(other).await?;
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice))?;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let session = roomkit::voice::VoiceSession::new(
        "replacement".into(),
        room.clone(),
        ParticipantId::new("bob")?,
        id.clone(),
        roomkit::voice::VoiceSessionOptions::default(),
    );
    let result = kit
        .join(
            &room,
            &id,
            roomkit::voice::JoinOptions {
                session: Some(Arc::new(session)),
                ..Default::default()
            },
        )
        .await;
    assert!(result.is_err());
    assert!(rec.tracks.lock().unwrap().is_empty());
    assert!(matches!(
        kit.room_recordings(&room, roomkit::RoomRecordingsOptions::default())
            .await,
        Err(RoomKitError::RoomNotFound(_))
    ));
    kit.close().await?;
    assert_eq!(rec.stopped.load(Ordering::SeqCst), 1);
    assert_eq!(observed.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn shutdown_releases_a_shared_provider_after_the_pending_batch_rolls_back()
-> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let rec = Arc::new(Recorder::default());
    let room = start(&kit, &rec).await?;
    let closing = kit.downgrade();
    kit.hook(
        HookTrigger::OnRecordingStarted,
        move |_: RecordingStartedEvent, _: RoomContext| {
            let kit = closing.upgrade().unwrap();
            async move {
                kit.close().await.unwrap();
            }
        },
        observer(),
    )?;
    let result = kit
        .start_room_recording(
            &room,
            vec![rec.binding()],
            roomkit::StartRoomRecordingOptions::default(),
        )
        .await;
    assert_eq!(result, Err(RoomKitError::KitClosed));
    tokio::time::timeout(Duration::from_secs(2), rec.released.notified()).await?;
    assert_eq!(rec.stopped_at_close.load(Ordering::SeqCst), 2);
    assert_eq!(rec.closed.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn classic_normalization_cannot_replay_pre_consent_audio() -> Result<(), ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract, pipeline::AudioPipelineConfig};
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(
        id.clone(),
        VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_inbound_format: AudioFormat {
                        sample_rate: 48_000,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let first = Arc::new(Recorder::default());
    let late = Arc::new(Recorder::default());
    let session = channels::join(&kit, &id, &first, "alice").await?;
    let input = voice.bound_input(&session).ok_or("missing input")?;
    let chunk = |sample: i16| AudioChunk {
        sample_rate: 48_000,
        ..AudioChunk::new(sample.to_le_bytes().repeat(960).into())
    };
    input.feed_audio(chunk(3000)).await?;
    kit.start_room_recording(
        &session.room_id,
        vec![late.binding()],
        roomkit::StartRoomRecordingOptions::default(),
    )
    .await?;
    input.feed_audio(chunk(0)).await?;
    input.finish_input();
    input.wait().await?;
    kit.close().await?;
    let silent = late.data.lock().unwrap();
    assert!(!silent.is_empty());
    assert!(silent.iter().flat_map(|(_, data)| data).all(|b| *b == 0));
    Ok(())
}
