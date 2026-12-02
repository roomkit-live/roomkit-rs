//! The provider frees an id before the old occurrence finishes cleaning up.
use super::*;
use tokio::sync::Notify;

#[tokio::test]
async fn an_abandoned_call_cannot_release_or_answer_its_replacement() {
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let handler = ToolHandler::new({
        let started = Arc::clone(&started);
        let resume = Arc::clone(&resume);
        move |name, _| {
            let (started, resume) = (Arc::clone(&started), Arc::clone(&resume));
            async move {
                if name != "old" {
                    started.notify_one();
                }
                resume.notified().await;
                Ok(ToolResult::Text(name))
            }
        }
    });
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions {
            tool_handler: Some(handler),
            ..Default::default()
        },
    )
    .unwrap();
    let session = channel
        .start_session(
            RoomId::new("room").unwrap(),
            ParticipantId::new("p").unwrap(),
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await
        .unwrap();

    // No yield: the second occurrence owns the id before the first task is polled.
    let abandoned = ["shared".to_owned()];
    provider
        .simulate_tool_call(&session, "shared", "old", None)
        .await
        .unwrap();
    provider
        .simulate_tool_call_cancellation(&session, &abandoned)
        .await
        .unwrap();
    provider
        .simulate_tool_call(&session, "shared", "new", None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .unwrap();
    provider
        .simulate_tool_call(&session, "shared", "duplicate", None)
        .await
        .unwrap();
    resume.notify_one();
    tokio::time::timeout(Duration::from_secs(1), channel.drain_media(&session))
        .await
        .unwrap();
    provider
        .simulate_tool_call_cancellation(&session, &abandoned)
        .await
        .unwrap();
    assert_eq!(
        provider.tool_results(),
        [(session.id.clone(), "shared".to_owned(), "new".to_owned())]
    );
    channel.close().await;
}
