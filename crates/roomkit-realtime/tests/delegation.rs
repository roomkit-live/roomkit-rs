//! A voice tool is installed on the channel and runs in the session that called it.
#![expect(clippy::unwrap_used, reason = "a failed setup must fail the test")]
use roomkit::{
    RoomKit, RoomKitError, RoomKitOptions,
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    tasks::{DelegateHandler, DelegateHandlerOptions},
};
use roomkit_ai::{ToolHandler, ToolResult, tasks::build_delegate_tool};
use roomkit_realtime::{
    ConfigureOptions, MockRealtimeProvider, MockRealtimeTransport, RealtimeToolArguments,
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    tasks::{SetupRealtimeDelegationOptions, setup_realtime_delegation},
};
use serde_json::json;
use std::sync::Arc;

fn channel(
    options: RealtimeVoiceChannelOptions,
) -> (RealtimeVoiceChannel, Arc<MockRealtimeProvider>) {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("phone").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        options,
    )
    .unwrap();
    (channel, provider)
}

// Python: tests/tasks/test_delegate.py::TestSetupRealtimeDelegation.
#[tokio::test]
async fn setup_before_registration_preserves_the_host_and_serves_the_custom_delegate_name() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let handler = DelegateHandler::new(&kit, DelegateHandlerOptions::default());
    let echo = ToolHandler::new(|_, _| async {
        let session = roomkit::get_current_voice_session().unwrap();
        let inherited = tokio::spawn(roomkit::keep_context(async {
            roomkit::get_current_voice_session().unwrap()
        }))
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&session, &inherited));
        Ok(ToolResult::Text(session.id.clone()))
    });
    let (channel, provider) = channel(RealtimeVoiceChannelOptions {
        tools: Some(vec![
            json!({"name":"who","description":"Identify this call","parameters":{"type":"object","properties":{}}}),
        ]),
        tool_handler: Some(echo),
        ..Default::default()
    });
    let mut tool = build_delegate_tool(&[("worker".to_owned(), None)]);
    tool.name = "assign_work".to_owned();
    setup_realtime_delegation(
        &channel,
        &handler,
        SetupRealtimeDelegationOptions { tool: Some(tool) },
    )
    .unwrap();
    setup_realtime_delegation(
        &channel,
        &handler,
        SetupRealtimeDelegationOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        setup_realtime_delegation(
            &channel,
            &handler,
            SetupRealtimeDelegationOptions::default()
        ),
        Err(RoomKitError::Runtime(_))
    ));
    let session = channel
        .start_session(
            RoomId::new("office").unwrap(),
            ParticipantId::new("caller").unwrap(),
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await
        .unwrap();
    let args =
        serde_json::from_value(json!({"agent":"unlisted","task":"Prepare a brief"})).unwrap();
    provider
        .simulate_tool_call(
            &session,
            "work",
            "assign_work",
            Some(RealtimeToolArguments::Object(args)),
        )
        .await
        .unwrap();
    channel.drain_media(&session).await;
    provider
        .simulate_tool_call(&session, "echo", "who", None)
        .await
        .unwrap();
    channel.drain_media(&session).await;
    let results = provider.tool_results();
    assert!(
        results.iter().any(|(_, id, result)| id == "work"
            && result.contains("This tool delegates only to: worker"))
    );
    assert!(
        results
            .iter()
            .any(|(_, id, result)| id == "echo" && result == &session.id)
    );
    assert!(roomkit::get_current_voice_session().is_none());
    channel.close().await;
    kit.close().await.unwrap();
}

// Python: the channel registry rejects collisions at setup as well as on reconfiguration.
#[tokio::test]
async fn host_reconfiguration_and_setup_refuse_a_name_already_owned_by_the_other() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let handler = DelegateHandler::new(&kit, DelegateHandlerOptions::default());
    let definition = json!({"name":"delegate_task","description":"Host delegate","parameters":{"type":"object","properties":{}}});
    let (host, _) = channel(RealtimeVoiceChannelOptions {
        tools: Some(vec![definition.clone()]),
        ..Default::default()
    });
    assert!(matches!(
        setup_realtime_delegation(&host, &handler, SetupRealtimeDelegationOptions::default()),
        Err(RoomKitError::ToolNameCollision(_))
    ));
    let (delegating, _) = channel(RealtimeVoiceChannelOptions::default());
    setup_realtime_delegation(
        &delegating,
        &handler,
        SetupRealtimeDelegationOptions::default(),
    )
    .unwrap();
    let error = delegating
        .configure(ConfigureOptions {
            tools: Some(vec![definition]),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        error
            .downcast_ref::<RoomKitError>()
            .is_some_and(|e| matches!(e, RoomKitError::ToolNameCollision(_)))
    );
    kit.close().await.unwrap();
}

// Python: tests/tasks/test_delegate.py::TestSetupRealtimeDelegation::test_outside_a_tool_call_returns_error
#[tokio::test]
async fn a_delegate_invoked_outside_a_call_returns_the_same_tool_error() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let handler = DelegateHandler::new(&kit, DelegateHandlerOptions::default());
    let delegate = handler
        .voice_delegate(ChannelId::new("phone").unwrap(), None)
        .unwrap();
    let roomkit::OwnerToolAnswer::Served(result) = (delegate.serve)(Metadata::new()).await else {
        panic!("the delegate must answer even when called outside a session")
    };
    assert_eq!(
        result,
        r#"{"error": "This tool acts on the room of a tool call, and was called outside one"}"#
    );
    kit.close().await.unwrap();
}
