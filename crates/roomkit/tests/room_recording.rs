//! Lifecycle and cross-session isolation for room recordings (RFC §12.11).
#![expect(clippy::unwrap_used, reason = "a poisoned fixture lock fails its test")]
use roomkit::{
    ChannelError, CreateRoomOptions, HookExecution, HookOptions, HookTrigger, RoomKit,
    RoomKitError, RoomKitOptions,
    model::{RoomContext, RoomId},
    recorder::{
        FeedOptions, MediaRecorder, MediaRecordingConfig, MediaRecordingHandle,
        MediaRecordingResult, RecordingTrack, RoomRecorderBinding,
    },
    voice::{RecordingStartedEvent, RecordingStoppedEvent},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Default)]
struct Recorder {
    fail_stop: bool,
    refuse_track: bool,
    refuse_video_after: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    stopped: AtomicUsize,
    closed: AtomicUsize,
    write_thread: Mutex<Option<std::thread::ThreadId>>,
    blocked: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    stopped_at_close: AtomicUsize,
    released: tokio::sync::Notify,
    wrote: tokio::sync::Notify,
    tracks: Mutex<Vec<String>>,
    data: Mutex<Vec<(String, Vec<u8>)>>,
}
impl Recorder {
    fn binding(self: &Arc<Self>) -> RoomRecorderBinding {
        RoomRecorderBinding::new(Arc::<Self>::clone(self), MediaRecordingConfig::default())
    }
}
impl MediaRecorder for Recorder {
    fn name(&self) -> &'static str {
        "memory"
    }
    fn on_recording_start(
        &self,
        _: &MediaRecordingConfig,
    ) -> Result<MediaRecordingHandle, ChannelError> {
        Ok(MediaRecordingHandle::new("handle".into(), String::new()))
    }
    fn on_track_added(
        &self,
        _: &MediaRecordingHandle,
        t: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        if t.kind == "video"
            && let Some(resume) = &self.refuse_video_after
        {
            self.wrote.notify_one();
            resume
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(5))?;
            return Err("video refused".into());
        }
        if self.refuse_track {
            return Err("track refused".into());
        }
        self.tracks.lock().unwrap().push(t.id.clone());
        Ok(())
    }
    fn on_track_removed(
        &self,
        _: &MediaRecordingHandle,
        t: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        self.tracks.lock().unwrap().retain(|id| *id != t.id);
        Ok(())
    }
    fn on_data(
        &self,
        _: &MediaRecordingHandle,
        t: &RecordingTrack,
        data: &[u8],
        _: Option<f64>,
    ) -> Result<(), ChannelError> {
        *self.write_thread.lock().unwrap() = Some(std::thread::current().id());
        if let Some(blocked) = &self.blocked {
            blocked
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(8))?;
        }
        self.data
            .lock()
            .unwrap()
            .push((t.id.clone(), data.to_vec()));
        self.wrote.notify_one();
        Ok(())
    }
    fn on_recording_stop(
        &self,
        h: &MediaRecordingHandle,
    ) -> Result<MediaRecordingResult, ChannelError> {
        self.stopped.fetch_add(1, Ordering::SeqCst);
        if self.fail_stop {
            return Err("write failure".into());
        }
        Ok(MediaRecordingResult {
            id: h.id.clone(),
            url: "memory://done".into(),
            ..Default::default()
        })
    }
    fn close(&self) {
        self.stopped_at_close
            .store(self.stopped.load(Ordering::SeqCst), Ordering::SeqCst);
        self.closed.fetch_add(1, Ordering::SeqCst);
        self.released.notify_one();
    }
}

async fn start(kit: &RoomKit, rec: &Arc<Recorder>) -> Result<RoomId, RoomKitError> {
    Ok(kit
        .create_room(CreateRoomOptions {
            recorders: vec![rec.binding()],
            ..Default::default()
        })
        .await?
        .id)
}
fn observer() -> HookOptions {
    HookOptions {
        // Recording notifications carry no originating channel event.
        channel_ids: Some(std::collections::BTreeSet::default()),
        execution: HookExecution::Async,
        ..Default::default()
    }
}

// Python: tests/test_room_recording_api.py::test_every_other_path_that_stops_a_recording_announces_its_end
#[tokio::test]
async fn every_other_path_that_stops_a_recording_announces_its_end() -> Result<(), ChannelError> {
    for operation in ["close", "archive", "shutdown"] {
        let kit = RoomKit::new(RoomKitOptions::default());
        let rec = Arc::new(Recorder::default());
        let events = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&events);
        kit.hook(
            HookTrigger::OnRecordingStopped,
            move |e: RecordingStoppedEvent, _: RoomContext| {
                seen.lock().unwrap().push((e.room_id, e.urls));
                async {}
            },
            observer(),
        )?;
        let room = start(&kit, &rec).await?;
        match operation {
            "close" => {
                kit.close_room(&room, roomkit::CloseRoomOptions::default())
                    .await?;
            }
            "archive" => {
                kit.archive_room(&room, roomkit::ArchiveRoomOptions::default())
                    .await?;
            }
            _ => {}
        }
        if operation != "shutdown" {
            assert_eq!(rec.stopped.load(Ordering::SeqCst), 1, "{operation}");
        }
        kit.close().await?;
        assert_eq!(rec.stopped.load(Ordering::SeqCst), 1, "{operation}");
        assert_eq!(
            *events.lock().unwrap(),
            [(room.to_string(), vec!["memory://done".to_owned()])],
            "{operation}"
        );
    }
    Ok(())
}

// Python: tests/test_kit_close_doors.py::test_a_recording_whose_started_hook_closes_the_kit_is_refused
#[tokio::test]
async fn a_recording_whose_started_hook_closes_the_kit_is_refused() -> Result<(), ChannelError> {
    for create in [true, false] {
        let kit = RoomKit::new(RoomKitOptions::default());
        let rec = Arc::new(Recorder::default());
        let announced = Arc::new(AtomicUsize::default());
        let called = Arc::clone(&announced);
        kit.on("recording_started", move |_| {
            called.fetch_add(1, Ordering::SeqCst);
            async {}
        })?;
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
        let result = if create {
            start(&kit, &rec).await.map(drop)
        } else {
            let room = kit.create_room(CreateRoomOptions::default()).await?.id;
            kit.start_room_recording(
                &room,
                vec![rec.binding()],
                roomkit::StartRoomRecordingOptions::default(),
            )
            .await
            .map(drop)
        };
        assert_eq!(result, Err(RoomKitError::KitClosed));
        assert_eq!(rec.stopped.load(Ordering::SeqCst), 1);
        assert_eq!(announced.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

// Python: tests/test_media_recorder.py::TestRoomRecorderManager::test_a_recorder_that_fails_to_stop_does_not_hold_the_others
#[tokio::test]
async fn a_recorder_that_fails_to_stop_does_not_hold_the_others() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let good = Arc::new(Recorder::default());
    let bad = Arc::new(Recorder {
        fail_stop: true,
        ..Default::default()
    });
    let mut disabled = good.binding();
    disabled.enabled = false;
    let room = kit
        .create_room(CreateRoomOptions {
            recorders: vec![bad.binding(), disabled, good.binding()],
            ..Default::default()
        })
        .await?;
    let results = kit
        .stop_room_recording(&room.id, roomkit::StopRoomRecordingOptions::default())
        .await?;
    assert_eq!(results.len(), 1);
    assert_eq!(
        results.first().map(|r| r.url.as_str()),
        Some("memory://done")
    );
    assert_eq!(bad.stopped.load(Ordering::SeqCst), 1);
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn track_replay_failure_keeps_the_live_feed_and_flushes_only_once() -> Result<(), ChannelError>
{
    let kit = RoomKit::new(RoomKitOptions::default());
    let first = Arc::new(Recorder::default());
    let room = start(&kit, &first).await?;
    let track = RecordingTrack::new("mic".into(), "audio".into(), "phone".into());
    let feed = kit
        .add_room_recording_track(
            &room,
            track,
            roomkit::AddRoomRecordingTrackOptions::default(),
        )
        .await?
        .ok_or("missing track")?;
    let second = Arc::new(Recorder {
        refuse_track: true,
        ..Default::default()
    });
    assert!(
        kit.start_room_recording(
            &room,
            vec![second.binding()],
            roomkit::StartRoomRecordingOptions::default()
        )
        .await
        .is_err()
    );
    assert_eq!(second.stopped.load(Ordering::SeqCst), 1);
    feed.feed(&[1, 2], FeedOptions::default())?;
    feed.close();
    feed.feed(&[3, 4], FeedOptions::default())?;
    assert_eq!(
        *first.data.lock().unwrap(),
        [("mic".to_owned(), vec![1, 2])]
    );
    assert!(first.tracks.lock().unwrap().is_empty());
    kit.close().await?;
    Ok(())
}

#[path = "room_recording/channels.rs"]
mod channels;
#[path = "room_recording/workers.rs"]
mod workers;

#[tokio::test]
async fn cancellation_during_consent_discards_the_pending_batch() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    let rec = Arc::new(Recorder::default());
    let entered = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&entered);
    kit.hook(
        HookTrigger::OnRecordingStarted,
        move |_: RecordingStartedEvent, _: RoomContext| {
            signal.notify_one();
            std::future::pending::<()>()
        },
        observer(),
    )?;
    tokio::select! {
        () = entered.notified() => (),
        _ = kit.start_room_recording(&room,vec![rec.binding()],roomkit::StartRoomRecordingOptions::default()) => return Err("passed the consent gate".into()),
    }
    assert_eq!(rec.stopped.load(Ordering::SeqCst), 1);
    assert_eq!(
        kit.room_recordings(&room, roomkit::RoomRecordingsOptions::default())
            .await?,
        Vec::<MediaRecordingHandle>::new()
    );
    kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn replacing_a_room_never_reuses_the_previous_publishers() -> Result<(), ChannelError> {
    use roomkit::ConversationStore;
    let kit = RoomKit::new(RoomKitOptions::default());
    let old = Arc::new(Recorder::default());
    let new = Arc::new(Recorder::default());
    let room = start(&kit, &old).await?;
    let track = RecordingTrack::new("audio".into(), "audio".into(), "device".into());
    let feed = kit
        .add_room_recording_track(
            &room,
            track,
            roomkit::AddRoomRecordingTrackOptions::default(),
        )
        .await?
        .ok_or("no feed")?;
    assert!(kit.store().delete_room(&room).await?);
    kit.create_room(CreateRoomOptions {
        room_id: Some(room),
        organization_id: Some("new".into()),
        recorders: vec![new.binding()],
        ..Default::default()
    })
    .await?;
    feed.feed(&[1, 2], FeedOptions::default())?;
    assert!(new.tracks.lock().unwrap().is_empty());
    assert!(new.data.lock().unwrap().is_empty());
    assert_eq!(old.stopped.load(Ordering::SeqCst), 1);
    kit.close().await?;
    Ok(())
}

#[path = "room_recording/pressure.rs"]
mod pressure;

#[path = "room_recording/handshake.rs"]
mod handshake;
