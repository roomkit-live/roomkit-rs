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

// A spared call may join the same kit close that is waiting for it (§12.10.4).
#[tokio::test]
async fn a_spared_handler_can_join_a_kit_close_already_waiting_for_it() {
    let (kit, channel, provider, _) = setup().await;
    let session = start(&channel).await.unwrap();
    let waiting = Arc::new(Notify::new());
    let join = Arc::new(Notify::new());
    let returned = Arc::new(Notify::new());
    let handler = {
        let (kit, channel, session) = (kit.clone(), channel.clone(), Arc::clone(&session));
        let (waiting, join, returned) = (
            Arc::clone(&waiting),
            Arc::clone(&join),
            Arc::clone(&returned),
        );
        roomkit_ai::ToolHandler::new(move |_, _| {
            let (kit, channel, session) = (kit.clone(), channel.clone(), Arc::clone(&session));
            let (waiting, join, returned) = (
                Arc::clone(&waiting),
                Arc::clone(&join),
                Arc::clone(&returned),
            );
            async move {
                channel.end_session(&session).await;
                waiting.notify_one();
                join.notified().await;
                kit.close().await.unwrap();
                returned.notify_one();
                Ok("done".into())
            }
        })
    };
    channel.set_tool_handler(Some(handler));
    provider
        .simulate_tool_call(&session, "end", "lookup", None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), waiting.notified())
        .await
        .unwrap();
    let mut closing = Box::pin(kit.close());
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut closing)
            .await
            .is_err()
    );
    join.notify_one();
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), returned.notified())
        .await
        .unwrap();
    channel.set_tool_handler(None);
}
