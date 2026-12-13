//! A track ends even if a recording's storage was busy when it left.
use super::*;
use roomkit::{
    VoiceChannel, VoiceChannelOptions, framework_aware, model::ChannelId, voice::AudioChunk,
};

#[tokio::test]
async fn removal_survives_a_full_audio_queue() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let (resume, rx) = std::sync::mpsc::channel();
    let rec = Arc::new(Recorder {
        blocked: Some(Mutex::new(rx)),
        ..Default::default()
    });
    let session = channels::join(&kit, &id, &rec, "alice").await?;
    let input = voice.bound_input(&session).ok_or("missing input")?;
    for _ in 0..400 {
        input.feed_audio(AudioChunk::new(vec![1, 2].into())).await?;
    }
    input.finish_input();
    input.wait().await?;
    kit.leave(&session).await?;
    for _ in 0..400 {
        resume.send(())?;
    }
    let results = kit
        .stop_room_recording(
            &session.room_id,
            roomkit::StopRoomRecordingOptions::default(),
        )
        .await?;
    assert_eq!(results.len(), 1);
    assert!(rec.tracks.lock().unwrap().is_empty());
    assert!(rec.data.lock().unwrap().len() < 400);
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_late_declaration_is_undone_before_reuse() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let id = ChannelId::new("phone")?;
    let voice = VoiceChannel::new(id.clone(), VoiceChannelOptions::default())?;
    kit.register_channel(framework_aware(voice.clone()))?;
    let (resume, rx) = std::sync::mpsc::channel();
    let rec = Arc::new(Recorder {
        blocked: Some(Mutex::new(rx)),
        ..Default::default()
    });
    let session = channels::join(&kit, &id, &rec, "alice").await?;
    let input = voice.bound_input(&session).ok_or("missing input")?;
    input.feed_audio(AudioChunk::new(vec![1, 2].into())).await?;
    input.finish_input();
    input.wait().await?;
    let make_track = || {
        kit.add_room_recording_track(
            &session.room_id,
            RecordingTrack::new("extra".into(), "audio".into(), "phone".into()),
            roomkit::AddRoomRecordingTrackOptions::default(),
        )
    };
    assert!(make_track().await.is_err());
    resume.send(())?;
    let feed = make_track().await?.ok_or("missing track")?;
    assert_eq!(
        rec.tracks.lock().unwrap().as_slice(),
        ["audio:alice", "extra"]
    );
    feed.close();
    kit.close().await?;
    Ok(())
}
