//! A service can replay publications before its join future returns.
use super::{Meeting, Service};
use roomkit::{
    Channel, ConferenceChannelOptions, ConferenceParticipant, ConferenceTrack, RoomKitError,
    TrackKind,
    model::ParticipantId,
    voice::{SttAudio, SttProvider, TranscriptionResult, VoiceFuture},
};
use std::{sync::Arc, time::Duration};

#[derive(Debug)]
pub(super) struct Listener;
impl SttProvider for Listener {
    fn transcribe<'a>(
        &'a self,
        _: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        unreachable!()
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Err("private-provider-message".into()) })
    }
}
async fn meeting(catch_up: bool, fail: bool) -> Meeting {
    let mut service = Service::default();
    service.catch_up = catch_up;
    service.fail_close = fail;
    let channel = ConferenceChannelOptions {
        stt: Some(Arc::new(Listener)),
        close_providers: fail,
        ..Default::default()
    };
    let m = Meeting::configured(service, roomkit::RoomKitOptions::default(), channel).await;
    roomkit::testing::idle(&m.kit).await;
    m
}
#[tokio::test]
async fn synchronous_join_callbacks_do_not_reenter_the_join() {
    let m = meeting(true, false).await;
    let bot = tokio::time::timeout(Duration::from_secs(2), m.channel.ensure_bot(&m.room))
        .await
        .unwrap()
        .unwrap();
    roomkit::testing::idle(&m.kit).await;
    let lane = m.channel.active_lanes().remove("mic").unwrap();
    assert!(lane.running());
    assert_eq!(m.service.bots.lock().unwrap().len(), 1);
    m.service.bot_session_ended.get().unwrap()(bot, "lost".into())
        .await
        .unwrap();
    assert!(!lane.running());
    m.kit.close().await.unwrap();
}
#[tokio::test]
async fn revoked_service_cannot_reactivate_media() {
    let m = meeting(false, false).await;
    let _previous = m.kit.unregister_channel(&m.channel.channel_id()).unwrap();
    m.detach().await;
    let id = ParticipantId::new("guest").unwrap();
    m.report(&ConferenceParticipant::new(id.clone()), true)
        .await;
    let track = ConferenceTrack::new("old".into(), m.room.clone(), id, TrackKind::Audio);
    m.service.track_published.get().unwrap()(m.room.clone(), track)
        .await
        .unwrap();
    assert!(m.channel.ensure_bot(&m.room).await.is_err());
    assert_eq!(m.channel.active_lanes().len(), 0);
    assert_eq!(m.service.bots.lock().unwrap().len(), 0);
    m.channel.close().await.unwrap();
    m.kit.close().await.unwrap();
}
#[tokio::test]
async fn shutdown_lists_both_provider_and_backend_failures() {
    let m = meeting(false, true).await;
    let Err(RoomKitError::ConferenceClose { issues, .. }) = m.channel.close().await else {
        unreachable!()
    };
    assert_eq!(issues.len(), 2);
    assert!(!format!("{issues:?}").contains("private"));
    assert!(m.kit.close().await.is_err());
}
use roomkit::{
    ChannelError,
    recorder::{
        MediaRecorder, MediaRecordingConfig as Config, MediaRecordingHandle as Handle,
        MediaRecordingResult as Recorded, RecordingTrack as Track,
    },
};
#[derive(Debug, Default)]
struct Recorder {
    output_codec: std::sync::OnceLock<String>,
    input_codec: std::sync::OnceLock<String>,
    stopped: std::sync::atomic::AtomicBool,
    fail_flush: bool,
}
impl MediaRecorder for Recorder {
    fn name(&self) -> &'static str {
        "meeting"
    }
    fn on_recording_start(&self, config: &Config) -> Result<Handle, ChannelError> {
        self.output_codec.set(config.audio_codec.clone()).unwrap();
        Ok(Handle {
            id: "rec".into(),
            ..Handle::default()
        })
    }
    fn on_track_added(&self, _: &Handle, track: &Track) -> Result<(), ChannelError> {
        self.input_codec.set(track.codec.clone()).unwrap();
        Ok(())
    }
    fn on_track_removed(&self, _: &Handle, _: &Track) -> Result<(), ChannelError> {
        if self.fail_flush {
            return Err("flush failed".into());
        }
        Ok(())
    }
    fn on_data(&self, _: &Handle, _: &Track, _: &[u8], _: Option<f64>) -> Result<(), ChannelError> {
        Ok(())
    }
    fn on_recording_stop(&self, _: &Handle) -> Result<Recorded, ChannelError> {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(Recorded::default())
    }
}
async fn recorded(recorder: &Arc<Recorder>) -> Meeting {
    record_format(recorder, roomkit::ConferenceRecordingConfig::default(), 2).await
}

async fn record_format(
    recorder: &Arc<Recorder>,
    config: roomkit::ConferenceRecordingConfig,
    sample_width: u16,
) -> Meeting {
    let mut service = Service::default();
    service.catch_up = true;
    let options = ConferenceChannelOptions {
        recorder: Some(Arc::<Recorder>::clone(recorder)),
        recording: Some(config),
        ..Default::default()
    };
    let m = Meeting::configured(service, roomkit::RoomKitOptions::default(), options).await;
    m.channel.ensure_bot(&m.room).await.unwrap();
    roomkit::testing::idle(&m.kit).await;
    let track = ConferenceTrack::new(
        "mic".into(),
        m.room.clone(),
        ParticipantId::new("guest").unwrap(),
        TrackKind::Audio,
    );
    let frame = roomkit::voice::AudioFrame::new(
        vec![0; 640].into(),
        roomkit::voice::AudioFrameOptions {
            sample_width,
            ..Default::default()
        },
    )
    .unwrap();
    m.service.track_audio.get().unwrap()(track, frame)
        .await
        .unwrap();
    roomkit::testing::drain_conference_recordings(&m.channel, None).await;
    m
}

#[tokio::test]
async fn a_recorder_keeps_its_subscription_when_recognition_joins_and_leaves() {
    let recorder = Arc::new(Recorder::default());
    let m = recorded(&recorder).await;
    for _ in 0..2 {
        assert!(m.channel.active_lanes().is_empty());
        m.channel
            .plug_stt(
                Arc::new(Listener),
                roomkit::conference::PlugSttOptions::default(),
            )
            .await
            .unwrap();
        assert!(m.channel.active_lanes().contains_key("mic"));
        m.channel.unplug_stt().await;
    }
    assert!(!recorder.stopped.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(
        m.service
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|v| v["call"] == "subscribe_track")
            .count(),
        1
    );
    m.kit.close().await.unwrap();
    assert!(recorder.stopped.load(std::sync::atomic::Ordering::Acquire));
}

#[tokio::test]
async fn a_failed_track_flush_still_stops_the_file_and_fails_close() {
    let recorder = Arc::new(Recorder {
        fail_flush: true,
        ..Default::default()
    });
    let m = recorded(&recorder).await;
    assert!(m.channel.close().await.is_err());
    assert!(recorder.stopped.load(std::sync::atomic::Ordering::Acquire));
}

#[tokio::test]
async fn the_container_selects_the_output_codec_without_relabelling_the_source() {
    for (format, codec) in [("WAV", "pcm_s16le"), ("mp4", "aac")] {
        let recorder = Arc::new(Recorder::default());
        let config = roomkit::ConferenceRecordingConfig {
            format: format.into(),
            ..Default::default()
        };
        let m = record_format(&recorder, config, 4).await;
        m.kit.close().await.unwrap();
        assert_eq!(recorder.input_codec.get().unwrap(), "pcm_s32le");
        assert_eq!(recorder.output_codec.get().unwrap(), codec);
    }
}
