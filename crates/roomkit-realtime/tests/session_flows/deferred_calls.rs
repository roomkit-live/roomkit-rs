//! A queued provider tool call belongs to its deferred handshake, even on rollback.
use super::*;
use roomkit::{
    CreateRoomOptions, HookExecution, HookOptions, HookTrigger, RoomKit, RoomKitOptions,
};
use tokio::sync::{Notify, mpsc, oneshot};

#[tokio::test]
async fn a_deferred_connection_holds_its_call_and_reports_a_failed_start_once() {
    for accept in [false, true] {
        let kit = RoomKit::new(RoomKitOptions::default());
        let issued = Arc::new(Notify::new());
        let provider = Arc::new(StartupProvider {
            mock: MockRealtimeProvider::default(),
            script: HandshakeScript::ToolCall(Arc::clone(&issued)),
        });
        let served = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&served);
        let channel = RealtimeVoiceChannel::new(
            "rt".parse().unwrap(),
            Arc::<StartupProvider>::clone(&provider),
            Arc::new(MockRealtimeTransport::new()),
            RealtimeVoiceChannelOptions {
                tool_handler: Some(roomkit_ai::ToolHandler::new(move |_, _| {
                    counted.fetch_add(1, Ordering::Relaxed);
                    async { Ok("answer".into()) }
                })),
                ..Default::default()
            },
        )
        .unwrap();
        kit.register_channel(channel.clone()).unwrap();
        kit.create_room(CreateRoomOptions {
            room_id: Some(room()),
            ..Default::default()
        })
        .await
        .unwrap();
        let (events, mut reports) = mpsc::unbounded_channel();
        kit.hook(
            HookTrigger::OnToolCall,
            move |event: roomkit::ToolCallEvent, _| {
                events.send((event.tool_call_id, event.cancelled)).unwrap();
                async {}
            },
            HookOptions {
                execution: HookExecution::Async,
                ..Default::default()
            },
        )
        .unwrap();
        let (ready, answer) = oneshot::channel();
        let connection = SessionConnection::Deferred(Box::pin(async move {
            if answer.await? {
                let handle: roomkit::voice::VoiceConnection = Arc::new(());
                Ok(handle)
            } else {
                Err("transport declined".into())
            }
        }));
        let start = channel.start_session(
            room(),
            "alice".parse().unwrap(),
            connection,
            StartSessionOptions::default(),
        );
        tokio::pin!(start);
        tokio::select! {
            result=&mut start=>panic!("premature start: {result:?}"),
            ()=issued.notified()=>{}
        }
        tokio::task::yield_now().await;
        assert_eq!(served.load(Ordering::Relaxed), 0);
        ready.send(accept).unwrap();
        let result = start.await;
        assert_eq!(result.is_ok(), accept);
        let report = tokio::time::timeout(Duration::from_secs(2), reports.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report, ("early".into(), !accept));
        if let Ok(session) = result {
            channel.drain_media(&session).await;
        }
        kit.close().await.unwrap();
        assert_eq!(served.load(Ordering::Relaxed), usize::from(accept));
        assert_eq!(provider.mock.tool_results().len(), usize::from(accept));
        assert!(reports.try_recv().is_err());
    }
}
