//! An announcement in progress belongs to the attachment it started in.
use super::Meeting;
use roomkit::{
    AttachChannelOptions, Channel, ConferenceChannel, ConferenceChannelOptions,
    ConferenceParticipant, DetachChannelOptions, framework_aware, model::ChannelId,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;

const JOINED: &str = "conference_participant_joined";

#[tokio::test(start_paused = true)]
async fn a_detach_waits_for_the_last_presence_handler() {
    let m = Meeting::new(false).await;
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let signal = Arc::clone(&entered);
    let gate = Arc::clone(&resume);
    m.kit
        .on(JOINED, move |_| {
            signal.notify_one();
            Arc::clone(&gate).notified_owned()
        })
        .unwrap();
    let arrival = ConferenceParticipant::new(m.alice.clone());
    tokio::join!(m.report(&arrival, true), async {
        entered.notified().await;
        let detach = m.detach();
        tokio::pin!(detach);
        tokio::select! {
            () = &mut detach => unreachable!("room closed during an announcement"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        resume.notify_one();
        detach.await;
    });
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_handler_can_detach_without_waiting_for_itself() {
    let m = Meeting::new(false).await;
    let weak = m.kit.downgrade();
    let room = m.room.clone();
    let id = m.channel.channel_id();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let service = Arc::clone(&m.service);
    m.kit
        .on(JOINED, move |_| {
            let kit = weak.upgrade().unwrap();
            let (room, id, tx, service) =
                (room.clone(), id.clone(), tx.clone(), Arc::clone(&service));
            async move {
                kit.detach_channel(&room, &id, DetachChannelOptions::default())
                    .await
                    .unwrap();
                tx.send(service.calls.lock().unwrap().len()).unwrap();
            }
        })
        .unwrap();
    let arrival = ConferenceParticipant::new(m.alice.clone());
    tokio::time::timeout(Duration::from_secs(1), m.report(&arrival, true))
        .await
        .unwrap();
    assert_eq!(rx.recv().await, Some(1));
    m.channel.close().await.unwrap();
    let calls = m.service.calls.lock().unwrap();
    assert_eq!(calls.get(1).unwrap()["call"], "close_room");
    assert_eq!(calls.get(2).unwrap()["call"], "close");
}

#[tokio::test(start_paused = true)]
async fn deferred_cleanup_cannot_destroy_a_replacement() {
    let m = Meeting::new(false).await;
    let weak = m.kit.downgrade();
    let room = m.room.clone();
    let id = m.channel.channel_id();
    let other = ChannelId::new("another").unwrap();
    let second = ConferenceChannel::new(
        other.clone(),
        Arc::new(super::Service::default()),
        ConferenceChannelOptions::default(),
    )
    .unwrap();
    m.kit.register_channel(framework_aware(second)).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    m.kit
        .on(JOINED, move |_| {
            let kit = weak.upgrade().unwrap();
            let (room, id, other, tx) = (room.clone(), id.clone(), other.clone(), tx.clone());
            async move {
                kit.detach_channel(&room, &id, DetachChannelOptions::default())
                    .await
                    .unwrap();
                let blocked = matches!(
                    kit.attach_channel(&room, &other, AttachChannelOptions::default()).await,
                    Err(roomkit::RoomKitError::ConferenceAlreadyAttached(r, c)) if r == room && c == id
                );
                let restored = kit
                    .attach_channel(&room, &id, AttachChannelOptions::default())
                    .await
                    .is_ok();
                tx.send((blocked, restored)).unwrap();
            }
        })
        .unwrap();
    let arrival = ConferenceParticipant::new(m.alice.clone());
    tokio::time::timeout(Duration::from_secs(1), m.report(&arrival, true))
        .await
        .unwrap();
    assert_eq!(rx.recv().await, Some((true, true)));
    m.channel.close().await.unwrap();
    let calls = m.service.calls.lock().unwrap();
    assert_eq!(calls.get(1).unwrap()["call"], "ensure_room");
    assert_eq!(calls.get(2).unwrap()["call"], "close");
}

// A callback is not a kit task. Its lease must span the lock wait, too.
#[tokio::test(start_paused = true)]
async fn a_presence_waiting_for_its_lock_cannot_resume_after_shutdown() {
    use roomkit::{InMemoryLockManager, RoomKitError, RoomKitOptions, RoomLockManager};

    let locks = Arc::new(InMemoryLockManager::default());
    let m = Meeting::with_options(
        super::Service::with_capabilities(roomkit::ConferenceCapability::E2EE, vec![]),
        RoomKitOptions {
            lock_manager: Some(Arc::<InMemoryLockManager>::clone(&locks)),
            ..Default::default()
        },
    )
    .await;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    let room = m.room.clone();
    let holder = tokio::spawn(async move {
        let held = locks.locked(&room).await.unwrap();
        tx.send(()).unwrap();
        resume.await.unwrap();
        held.release().await.unwrap();
    });
    rx.await.unwrap();
    let report = m
        .service
        .callback(&m.room, ConferenceParticipant::new(m.alice.clone()), true);
    tokio::pin!(report);
    assert!(futures_util::poll!(&mut report).is_pending());
    // Python: tests/conference/test_conference_races.py::TestARosterWriteOutlivingTheChannel
    let wait = Duration::from_millis(100);
    assert!(tokio::time::timeout(wait, m.channel.close()).await.is_err());
    assert!(
        m.service
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c["call"] == "close")
    );
    let begin = tokio::time::Instant::now();
    m.kit.close().await.unwrap();
    assert!(begin.elapsed() >= Duration::from_millis(100));
    release.send(()).unwrap();
    holder.await.unwrap();
    assert!(matches!(
        report.await.unwrap_err().downcast_ref::<RoomKitError>(),
        Some(RoomKitError::KitClosed)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_stalled_notification_cannot_turn_into_a_clean_shutdown() {
    let m = Meeting::new(false).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(Notify::new());
    let gate = Arc::clone(&resume);
    m.kit
        .on(JOINED, move |_| {
            tx.send(()).unwrap();
            Arc::clone(&gate).notified_owned()
        })
        .unwrap();
    let arrival = ConferenceParticipant::new(m.alice.clone());
    tokio::join!(m.report(&arrival, true), async {
        rx.recv().await.unwrap();
        assert!(matches!(
            m.channel.close().await,
            Err(roomkit::RoomKitError::ConferenceClose { .. })
        ));
        resume.notify_one();
    });
    assert!(m.channel.close().await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_mint_cancelled_before_backend_release_allows_a_clean_close() {
    let m = Meeting::new(true).await;
    let (result, closed) = tokio::join!(m.mint(), async {
        m.service.requested.notified().await;
        m.kit.close().await
    });
    closed.unwrap();
    assert!(matches!(
        result.unwrap_err().downcast_ref::<roomkit::RoomKitError>(),
        Some(roomkit::RoomKitError::RoomNotAttached(_))
    ));
    assert_eq!(m.service.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_late_arrival_cannot_announce_again_on_a_closed_kit() {
    let m = Meeting::new(false).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    m.kit
        .on(JOINED, move |_| {
            tx.send(()).unwrap();
            async {}
        })
        .unwrap();
    m.kit.close().await.unwrap();
    let arrival = ConferenceParticipant::new(m.alice.clone());
    m.report(&arrival, true).await;
    assert!(rx.try_recv().is_err());
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}
