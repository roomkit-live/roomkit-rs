//! A room hook receives the same live session the provider called.
use super::*;

#[tokio::test]
async fn tool_hooks_receive_the_session_that_issued_or_was_refused_the_call() {
    let (kit, channel, provider, _) = setup().await;
    let (tx, mut observed) = mpsc::unbounded_channel();
    for (trigger, execution) in [
        (HookTrigger::BeforeToolUse, HookExecution::Sync),
        (HookTrigger::OnToolCall, HookExecution::Async),
    ] {
        let tx = tx.clone();
        kit.hook(
            trigger,
            move |event: roomkit::ToolCallEvent, _| {
                tx.send((event.tool_call_id, event.session.unwrap()))
                    .unwrap();
                async {}
            },
            HookOptions {
                execution,
                ..Default::default()
            },
        )
        .unwrap();
    }
    channel.set_tool_handler(Some(roomkit_ai::ToolHandler::new(|_, _| async {
        Ok("answer".into())
    })));
    let session = start(&channel).await.unwrap();
    provider
        .simulate_tool_call(&session, "served", "lookup", None)
        .await
        .unwrap();
    channel.drain_media(&session).await;
    for _ in 0..2 {
        let (id, reported) = within(observed.recv()).await.unwrap();
        assert_eq!(id, "served");
        assert!(Arc::ptr_eq(&reported, &session));
    }
    provider
        .simulate_tool_call(&session, "refused", "", None)
        .await
        .unwrap();
    let (id, reported) = within(observed.recv()).await.unwrap();
    assert_eq!(id, "refused");
    assert!(Arc::ptr_eq(&reported, &session));
    channel.end_session(&session).await;
    kit.close().await.unwrap();
}
