//! Move the original transport handle. A refused move preserves both bridges.
use super::*;

async fn next_room(r: &Room) -> Result<RoomId, ChannelError> {
    let id = r.kit.create_room(CreateRoomOptions::default()).await?.id;
    r.kit
        .attach_channel(
            &id,
            &r.channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await?;
    Ok(id)
}

async fn join(r: &Room, room: &RoomId, session: &Arc<VoiceSession>) -> Result<(), ChannelError> {
    let joined = r
        .kit
        .join(
            room,
            &session.channel_id,
            JoinOptions {
                session: Some(Arc::clone(session)),
                ..Default::default()
            },
        )
        .await?;
    assert!(Arc::ptr_eq(session, &joined));
    assert_eq!(
        r.channel.resolve_trace_room(Some(&session.id)),
        Some(room.clone())
    );
    Ok(())
}

async fn pair(audio: usize, video: usize) -> Result<Room, ChannelError> {
    Room::open(AudioVideoChannelOptions {
        voice_kwargs: VoiceChannelOptions {
            bridge: Some(AudioBridgeConfig {
                max_participants: audio,
                ..Default::default()
            }),
            ..Default::default()
        },
        video_bridge: Some(VideoBridgeConfig {
            max_participants: video,
            ..Default::default()
        }),
        ..Default::default()
    })
    .await
}

fn send(r: &Room, id: &str, sent: usize) -> Result<(), ChannelError> {
    let track = r.backend.tracks.get_session(id).ok_or("no camera")?;
    let mut keyframe = frame()?;
    keyframe.keyframe = true;
    r.backend.tracks.deliver(&track, &keyframe);
    assert_eq!(r.output.sent.load(Relaxed), sent);
    Ok(())
}

// Python: tests/test_av_channel.py::test_a_live_call_moves_to_another_room_with_its_media
#[tokio::test]
async fn transfer_rejoins_both_bridges_without_restarting_the_call() -> Result<(), ChannelError> {
    let r = pair(2, 2).await?;
    let next = next_room(&r).await?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    r.kit.on("video_session_started", move |event| {
        drop(tx.send(event.room_id));
        async {}
    })?;
    let alice = r.join("alice", true).await?;
    let _carol = r.join("carol", true).await?;
    let bob = r.backend.incoming(&next, "bob", true)?;
    join(&r, &next, &bob).await?;
    heard_by(&r, &alice, "carol").await?;
    send(&r, "carol", 1)?;
    join(&r, &next, &alice).await?;
    send(&r, "carol", 1)?;
    heard_by(&r, &alice, "bob").await?;
    heard_by(&r, &bob, "alice").await?;
    send(&r, "bob", 2)?;
    join(&r, &r.id, &alice).await?;
    send(&r, "bob", 2)?;
    send(&r, "carol", 3)?;
    assert_eq!(r.backend.disconnects.load(Relaxed), 0);
    roomkit::testing::idle(&r.kit).await;
    assert_eq!(rx.len(), 3);
    assert!(rx.try_recv().is_ok());
    r.kit.close().await?;
    Ok(())
}

// Python: tests/test_av_channel.py::test_a_call_a_full_room_refuses_stays_where_it_was
#[tokio::test]
async fn transfer_refused_by_either_bridge_preserves_old_room() -> Result<(), ChannelError> {
    for (audio, video) in [(2, 3), (3, 2)] {
        let r = pair(audio, video).await?;
        let next = next_room(&r).await?;
        let alice = r.join("alice", true).await?;
        let _carol = r.join("carol", true).await?;
        let bob = r.backend.incoming(&next, "bob", true)?;
        let dave = r.backend.incoming(&next, "dave", true)?;
        join(&r, &next, &bob).await?;
        join(&r, &next, &dave).await?;
        let err = join(&r, &next, &alice).await.err().ok_or("move accepted")?;
        assert!(err.to_string().contains("max bridge participants"), "{err}");
        assert_eq!(
            r.channel.resolve_trace_room(Some("alice")),
            Some(r.id.clone())
        );
        send(&r, "carol", 1)?;
        r.kit.close().await?;
    }
    Ok(())
}

async fn heard_by(r: &Room, sender: &VoiceSession, expected: &str) -> Result<(), ChannelError> {
    let mut rx = r.backend.audio.subscribe();
    let input = r.channel.bound_input(sender).ok_or("no input")?;
    input
        .feed_audio(roomkit::voice::AudioChunk::new(vec![1; 640].into()))
        .await?;
    let target = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv()).await??;
    assert_eq!(target, expected);
    Ok(())
}

#[tokio::test]
async fn transfer_audio_only_and_reuse_the_id_after_hangup() -> Result<(), ChannelError> {
    let r = pair(2, 2).await?;
    let next = next_room(&r).await?;
    let alice = r.join("alice", false).await?;
    let bob = r.backend.incoming(&next, "bob", false)?;
    join(&r, &next, &bob).await?;
    let stale = r.channel.bound_input(&alice).ok_or("no input")?;
    join(&r, &next, &alice).await?;
    heard_by(&r, &alice, "bob").await?;
    assert!(
        stale
            .feed_audio(roomkit::voice::AudioChunk::new(vec![1; 640].into()))
            .await
            .is_err()
    );
    alice.set_state(roomkit::voice::VoiceSessionState::Ended)?;
    let replacement = r.join("alice", false).await?;
    assert!(r.channel.bound_input(&alice).is_none());
    assert!(r.channel.bound_input(&replacement).is_some());
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn transfer_reusing_a_call_id_never_takes_its_old_video() -> Result<(), ChannelError> {
    for video in [true, false] {
        let r = pair(2, 2).await?;
        let old = r.join("alice", true).await?;
        let camera = r.backend.tracks.get_session("alice").ok_or("no camera")?;
        old.set_state(roomkit::voice::VoiceSessionState::Ended)?;
        let replacement = r.join("alice", video).await?;
        r.backend.tracks.ended(&camera);
        assert!(r.channel.bound_input(&replacement).is_some());
        assert_eq!(r.backend.tracks.get_session("alice").is_some(), video);
        r.kit.close().await?;
    }
    Ok(())
}

struct Once(std::sync::atomic::AtomicBool);

impl roomkit::video::VideoRecorder for Once {
    fn name(&self) -> &'static str {
        "once"
    }
    fn start(
        &self,
        session: &roomkit::video::VideoSession,
        _: &roomkit::video::VideoRecordingConfig,
    ) -> Result<roomkit::video::VideoRecordingHandle, ChannelError> {
        if session.id == "alice" && self.0.swap(true, Relaxed) {
            return Err("recorder refused".into());
        }
        Ok(roomkit::video::VideoRecordingHandle::new(
            "take".into(),
            session.id.clone(),
        ))
    }
    fn tap_frame(
        &self,
        _: &roomkit::video::VideoRecordingHandle,
        _: &VideoFrame,
    ) -> Result<(), ChannelError> {
        Ok(())
    }
    fn stop(
        &self,
        _: &roomkit::video::VideoRecordingHandle,
    ) -> Result<roomkit::video::VideoRecordingResult, ChannelError> {
        Ok(roomkit::video::VideoRecordingResult::new("take".into()))
    }
}

#[tokio::test]
async fn transfer_refused_by_recorder_keeps_the_old_camera() -> Result<(), ChannelError> {
    let r = Room::open(AudioVideoChannelOptions {
        video_bridge: Some(VideoBridgeConfig::default()),
        video_pipeline: Some(VideoPipelineConfig {
            recorder: Some(Arc::new(Once(false.into()))),
            recording_config: Some(roomkit::video::VideoRecordingConfig::default()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await?;
    let alice = r.join("alice", true).await?;
    let _bob = r.join("bob", true).await?;
    assert!(join(&r, &next_room(&r).await?, &alice).await.is_err());
    assert_eq!(
        r.channel.resolve_trace_room(Some("alice")),
        Some(r.id.clone())
    );
    send(&r, "bob", 1)?;
    r.kit.close().await?;
    Ok(())
}

// Python: tests/test_av_channel.py::test_what_a_room_s_hooks_let_through_reaches_no_other_room
#[tokio::test]
async fn transfer_drops_video_held_by_a_hook_even_after_a_round_trip() -> Result<(), ChannelError> {
    use roomkit::model::{HookResult, hook::AllowOptions};
    let r = pair(2, 2).await?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    let ready = Arc::clone(&resume);
    r.kit.hook(
        roomkit::HookTrigger::BeforeBridgeVideo,
        move |_: roomkit::video::BridgeVideoEvent, _| {
            let ready = Arc::clone(&ready);
            let _ = tx.send(());
            async move {
                ready.notified().await;
                HookResult::allow(AllowOptions::default())
            }
        },
        roomkit::HookOptions::default(),
    )?;
    let alice = r.join("alice", true).await?;
    let _bob = r.join("bob", true).await?;
    send(&r, "alice", 0)?;
    tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
        .await?
        .ok_or("no hook")?;
    join(&r, &next_room(&r).await?, &alice).await?;
    join(&r, &r.id, &alice).await?;
    resume.notify_one();
    roomkit::testing::idle(&r.kit).await;
    assert_eq!(r.output.sent.load(Relaxed), 0);
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn transfer_cannot_revive_a_call_ended_while_draining() -> Result<(), ChannelError> {
    let r = pair(2, 2).await?;
    let alice = r.join("alice", true).await?;
    let channel = r.channel.clone();
    // Interrupting playback during teardown can make the transport
    // synchronously report a disconnected call.
    *r.backend
        .on_interrupt
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(move |session| {
        channel.unbind_session(session);
    }));
    let target = next_room(&r).await?;
    assert!(join(&r, &target, &alice).await.is_err());
    assert!(r.channel.bound_input(&alice).is_none());
    assert_eq!(r.channel.resolve_trace_room(Some("alice")), None);
    r.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn transfer_uses_the_admitted_channel_only_for_the_exact_call() -> Result<(), ChannelError> {
    let r = pair(2, 2).await?;
    let (tx, mut starts) = tokio::sync::mpsc::unbounded_channel();
    r.kit.on("voice_session_ready", move |event| {
        drop(tx.send(event.data.clone()));
        async {}
    })?;
    let origin = ChannelId::new("voice")?;
    let alice = r
        .backend
        .incoming_on(&r.id, "alice", true, origin.clone())?;
    let impostor = r
        .backend
        .incoming_on(&r.id, "alice", false, origin.clone())?;
    assert!(r.admit(impostor).await.is_err());
    let unrelated = r
        .backend
        .incoming_on(&r.id, "other", false, origin.clone())?;
    assert!(r.admit(unrelated).await.is_err());
    let admitted = r.admit(Arc::clone(&alice)).await?;
    assert!(Arc::ptr_eq(&alice, &admitted));
    assert_eq!(alice.channel_id, origin);
    roomkit::testing::idle(&r.kit).await;
    assert_eq!(starts.try_recv()?["channel_id"], "call");
    assert!(starts.try_recv().is_err());
    let _bob = r.join("bob", true).await?;
    send(&r, "alice", 1)?;
    r.kit.leave(&admitted).await?;
    assert_eq!(r.backend.disconnects.load(Relaxed), 1);
    assert!(r.channel.bound_input(&alice).is_none());
    send(&r, "bob", 1)?;
    r.kit.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transfer_losing_the_destination_restores_the_original_room() -> Result<(), ChannelError> {
    let r = pair(2, 2).await?;
    let alice = r.join("alice", true).await?;
    let _bob = r.join("bob", true).await?;
    let target = next_room(&r).await?;
    let removed = target.clone();
    let channel = r.channel.channel_id();
    let kit = r.kit.clone();
    *r.backend
        .on_interrupt
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(move |_| {
        tokio::task::block_in_place(|| {
            let result = tokio::runtime::Handle::current().block_on(kit.detach_channel(
                &removed,
                &channel,
                roomkit::DetachChannelOptions::default(),
            ));
            assert!(matches!(result, Ok(true)));
        });
    }));
    assert!(join(&r, &target, &alice).await.is_err());
    assert_eq!(
        r.channel.resolve_trace_room(Some("alice")),
        Some(r.id.clone())
    );
    send(&r, "alice", 1)?;
    r.kit.leave(&alice).await?;
    assert_eq!(r.backend.disconnects.load(Relaxed), 1);
    r.kit.close().await?;
    Ok(())
}
