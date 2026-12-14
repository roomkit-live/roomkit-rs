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
struct Listener;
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
