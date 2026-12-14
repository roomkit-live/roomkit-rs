//! A detached service cannot grant access or keep writing to a room.
use super::{Meeting, Service};
use roomkit::{
    Channel, ConferenceChannel, ConferenceChannelOptions, ConferenceParticipant, ConversationStore,
    ListBindingsOptions, ProcessInboundOptions, RoomKitError, framework_aware,
    model::{ChannelId, InboundMessage, ParticipantId, TextContent},
};
use std::sync::Arc;

#[tokio::test]
async fn unregistration_then_detach_revokes_the_old_handle() {
    let m = Meeting::new(false).await;
    let _previous = m.kit.unregister_channel(&m.channel.channel_id()).unwrap();
    m.detach().await;
    let bob = ConferenceParticipant::new(ParticipantId::new("bob").unwrap());
    m.report(&bob, true).await;
    assert!(
        m.kit
            .store()
            .get_participant(&m.room, &bob.participant_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        m.mint().await.unwrap_err().downcast_ref::<RoomKitError>(),
        Some(RoomKitError::RoomNotAttached(_))
    ));
    assert_eq!(m.service.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn inbound_cannot_automatically_bind_a_second_conference() {
    let m = Meeting::new(false).await;
    let other = ChannelId::new("second").unwrap();
    let backend = Arc::new(Service::default());
    let channel = ConferenceChannel::new(
        other.clone(),
        Arc::<Service>::clone(&backend),
        ConferenceChannelOptions::default(),
    )
    .unwrap();
    m.kit.register_channel(framework_aware(channel)).unwrap();
    let inbound = InboundMessage::new(other, "bob", TextContent::new("hello"));
    let _outcome = m
        .kit
        .process_inbound(
            inbound,
            ProcessInboundOptions {
                room_id: Some(m.room.clone()),
                ..ProcessInboundOptions::default()
            },
        )
        .await;
    assert_eq!(
        m.kit
            .list_bindings(&m.room, ListBindingsOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(backend.calls.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn detach_allows_a_mint_to_finish_without_handing_over_its_result() {
    let m = Meeting::new(true).await;
    let (result, ()) = tokio::join!(m.mint(), async {
        m.service.requested.notified().await;
        let detach = m.detach();
        tokio::pin!(detach);
        tokio::select! {
            ()=&mut detach=>unreachable!("detach must wait for the backend"),
            ()=tokio::time::sleep(std::time::Duration::from_millis(100))=>{}
        }
        m.service.resume.notify_one();
        detach.await;
    });
    assert!(matches!(
        result.unwrap_err().downcast_ref::<RoomKitError>(),
        Some(RoomKitError::RoomNotAttached(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_first_close_keeps_shutdown_alive_for_every_waiter() {
    let mut service = Service::with_capabilities(roomkit::ConferenceCapability::E2EE, vec![]);
    service.stop = Some(tokio::sync::Notify::new());
    let m = Meeting::with_service(service).await;
    {
        tokio::select! {
            _ = m.channel.close() => unreachable!("the service is still closing"),
            () = m.service.stop.as_ref().unwrap().notified() => {}
        }
    }
    let later = m.channel.close();
    tokio::pin!(later);
    tokio::select! {
        _ = &mut later => unreachable!("a second close must wait"),
        () = tokio::time::sleep(std::time::Duration::from_millis(100))=>{}
    }
    m.service.resume.notify_one();
    later.await.unwrap();
    m.kit.close().await.unwrap();
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_backend_close_failure_is_replayed_to_the_kit() {
    let mut service = Service::with_capabilities(roomkit::ConferenceCapability::E2EE, vec![]);
    service.fail_close = true;
    let m = Meeting::with_service(service).await;
    for _ in 0..2 {
        let error = m.channel.close().await.unwrap_err();
        assert!(!format!("{error:?}").contains("private-token"));
        let RoomKitError::ConferenceClose { issues, .. } = error else {
            unreachable!("expected the shared shutdown report");
        };
        assert_eq!(issues.first().unwrap()["status"], "failed");
        assert!(
            issues.first().unwrap()["detail"]
                .as_str()
                .unwrap()
                .starts_with("backend I/O failure")
        );
    }
    assert!(
        matches!(m.kit.close().await,Err(RoomKitError::ExceptionGroup{failures}) if failures.len()==1)
    );
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}

struct AdmitDuringInstall(ConferenceChannel, ParticipantId);

impl roomkit::Orchestration for AdmitDuringInstall {
    fn agents(&self) -> Vec<roomkit::orchestration::StrategyAgent> {
        Vec::new()
    }

    fn install<'call>(
        &'call self,
        _kit: &'call roomkit::RoomKit,
        room: &'call roomkit::model::RoomId,
    ) -> roomkit::orchestration::StrategyFuture<'call> {
        Box::pin(async move {
            self.0
                .mint_access(
                    room,
                    &self.1,
                    roomkit::conference::MintAccessOptions::default(),
                )
                .await
                .unwrap();
            Ok(())
        })
    }
}

#[tokio::test(start_paused = true)]
async fn admission_in_a_room_section_reuses_its_lock() {
    let m = Meeting::new(false).await;
    let strategy = Arc::new(AdmitDuringInstall(m.channel.clone(), m.alice.clone()));
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        m.kit.install_strategy(
            &m.room,
            strategy,
            roomkit::InstallStrategyOptions::default(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}
#[tokio::test(start_paused = true)]
async fn a_stalled_backend_reports_the_close_deadline() {
    let mut service = Service::with_capabilities(roomkit::ConferenceCapability::E2EE, vec![]);
    service.stop = Some(tokio::sync::Notify::new());
    let m = Meeting::with_service(service).await;
    assert!(matches!(
        m.channel.close().await,
        Err(RoomKitError::ConferenceClose { issues, .. })
            if issues.first().is_some_and(|i| i.get("status") == Some(&serde_json::json!("timed out")))
    ));
}

#[tokio::test(start_paused = true)]
async fn shutdown_defers_service_release_until_room_cleanup_finishes() {
    let mut service = Service::with_capabilities(roomkit::ConferenceCapability::E2EE, vec![]);
    service.room_stop = Some(tokio::sync::Notify::new());
    service.stop = Some(tokio::sync::Notify::new());
    let m = Meeting::with_service(service).await;
    tokio::join!(m.detach(), async {
        m.service.room_stop.as_ref().unwrap().notified().await;
        assert!(matches!(
            m.channel.close().await,
            Err(RoomKitError::ConferenceClose { issues, .. })
                if issues.first().is_some_and(|i| i.get("status") == Some(&serde_json::json!("retained")))
        ));
        assert_eq!(m.service.calls.lock().unwrap().len(), 2);
        m.service.resume.notify_one();
        m.service.stop.as_ref().unwrap().notified().await;
        m.service.resume.notify_one();
    });
    assert_eq!(m.service.calls.lock().unwrap().len(), 3);
}
