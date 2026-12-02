//! A websocket transport may host a model and reenter delivery during submission.
use super::*;
use crate::model::ParticipantId;
use crate::voice::{
    InjectionStatus, SessionInjectTextOptions, VoiceFuture, VoiceInjectionResult, VoiceSession,
    WaitIdleOptions,
};
use crate::{Channel, ChannelError, RealtimeModelHost};
use tokio::sync::Semaphore;

const BOUND: Duration = Duration::from_secs(3);

// A manager may hold an ordinary, non-reentrant lock. The kit lends it to nested submissions.
#[derive(Default)]
struct PlainManager(Arc<crate::InMemoryLockManager>);

impl crate::RoomLockManager for PlainManager {
    fn locked<'a>(
        &'a self,
        id: &'a RoomId,
    ) -> crate::channel::BoxFuture<'a, Result<Box<dyn crate::RoomLock>, RoomKitError>> {
        self.0.locked(id)
    }
}

struct Idle {
    waiting: Notify,
    release: Semaphore,
}

struct Host {
    session: Arc<VoiceSession>,
    reenter: Mutex<Option<RoomKit>>,
    idle: Arc<Idle>,
}

impl Channel for Host {
    fn channel_id(&self) -> ChannelId {
        self.session.channel_id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::WEBSOCKET
    }
    fn realtime_model_host(&self) -> Option<&dyn RealtimeModelHost> {
        Some(self)
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        std::future::ready(Ok(crate::default_inbound_event(self, &message, &context)))
    }
    fn deliver(
        &self,
        _: RoomEvent,
        _: ChannelBinding,
        _: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        std::future::ready(Ok(ChannelOutput::empty()))
    }
}

impl RealtimeModelHost for Host {
    fn get_room_sessions(&self, id: &RoomId) -> Vec<Arc<VoiceSession>> {
        assert_eq!(id, &self.session.room_id);
        vec![Arc::clone(&self.session)]
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        _: &'a SessionInjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        Box::pin(async move {
            let nested = self.reenter.lock().unwrap().take();
            if let Some(kit) = nested {
                let result = kit.deliver(&session.room_id, text, keyed(session)).await?;
                assert_eq!(result.status, DeliveryOutcomeStatus::Unknown);
                assert_eq!(result.reason.as_deref(), Some("voice_delivery_unresolved"));
                assert!(result.duplicate);
            }
            Ok(Some(VoiceInjectionResult::new(InjectionStatus::Sent)))
        })
    }
    fn wait_idle<'a>(&'a self, _: &'a RoomId, _: &'a WaitIdleOptions) -> VoiceFuture<'a> {
        Box::pin(async {
            self.idle.waiting.notify_one();
            self.idle.release.acquire().await.unwrap().forget();
            Ok(())
        })
    }
}

fn keyed(session: &VoiceSession) -> DeliverOptions {
    DeliverOptions {
        channel_id: Some(session.channel_id.clone()),
        session_id: Some(session.id.clone()),
        idempotency_key: Some("key".into()),
        ..Default::default()
    }
}

async fn setup(reenter: bool) -> (RoomKit, Arc<VoiceSession>, Arc<Idle>) {
    let kit = RoomKit::new(RoomKitOptions {
        lock_manager: Some(Arc::new(PlainManager::default())),
        ..RoomKitOptions::default()
    });
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        ..Default::default()
    })
    .await
    .unwrap();
    let text = ChannelId::new("text").unwrap();
    kit.register_channel(RecordingTransport::new(
        text.clone(),
        ChannelType::WEBSOCKET,
        RecordingTransportOptions::default(),
    ))
    .unwrap();
    kit.attach_channel(&room(), &text, AttachChannelOptions::default())
        .await
        .unwrap();
    let session = Arc::new(VoiceSession::new(
        "session".into(),
        room(),
        ParticipantId::new("user").unwrap(),
        ChannelId::new("model").unwrap(),
        crate::voice::VoiceSessionOptions::default(),
    ));
    let idle = Arc::new(Idle {
        waiting: Notify::new(),
        release: Semaphore::new(0),
    });
    kit.register_channel(Host {
        session: Arc::clone(&session),
        reenter: Mutex::new(reenter.then(|| kit.clone())),
        idle: Arc::clone(&idle),
    })
    .unwrap();
    kit.attach_channel(
        &room(),
        &session.channel_id,
        AttachChannelOptions::default(),
    )
    .await
    .unwrap();
    (kit, session, idle)
}

// Python: tests/test_voice_delivery_idempotency.py::test_reentrant_same_key_does_not_deadlock_or_start_another_attempt
#[tokio::test]
async fn same_key_reentry_observes_the_pending_submission() {
    let (kit, session, _) = setup(true).await;
    let result = tokio::time::timeout(BOUND, kit.deliver(&room(), "hello", keyed(&session)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.status, DeliveryOutcomeStatus::Sent);
}

#[tokio::test]
async fn cancelling_a_handed_drain_waiting_for_idle_releases_the_next_caller() {
    let (kit, session, idle) = setup(false).await;
    let request = DeliveryContext::new(kit.clone(), room(), "automatic");
    assert_eq!(
        request.find_transport_channel_id().await.unwrap(),
        Some(session.channel_id.clone())
    );
    let strategy = Arc::new(Queued::new(QueuedOptions {
        buffer: Duration::ZERO,
        ..Default::default()
    }));
    let first = start(&kit, &strategy, "first", Some("first"));
    tokio::time::timeout(BOUND, idle.waiting.notified())
        .await
        .unwrap();
    let second = start(&kit, &strategy, "second", Some("second"));
    until_queued(&strategy, 2).await;
    let third = start(&kit, &strategy, "third", Some("third"));
    until_queued(&strategy, 3).await;
    idle.release.add_permits(1);
    assert_eq!(first.await.unwrap().status, DeliveryOutcomeStatus::Sent);
    tokio::time::timeout(BOUND, idle.waiting.notified())
        .await
        .unwrap();
    second.abort();
    assert!(second.await.unwrap_err().is_cancelled());
    idle.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(BOUND, third)
            .await
            .unwrap()
            .unwrap()
            .status,
        DeliveryOutcomeStatus::Sent
    );
}
