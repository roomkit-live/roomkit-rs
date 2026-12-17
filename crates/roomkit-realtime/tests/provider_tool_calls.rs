//! Cross the provider callback with real argument repair, session context and delivery bounds.
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]
#[path = "provider_tool_calls/abandoned.rs"]
mod abandoned;
#[path = "provider_tool_calls/reissue.rs"]
mod reissue;
#[path = "provider_tool_calls/schedule.rs"]
mod schedule;
#[path = "provider_tool_calls/skills.rs"]
mod skills;
#[path = "provider_tool_calls/unmute.rs"]
mod unmute;
use roomkit::model::{ChannelId, Metadata, ParticipantId, RoomId};
use roomkit_ai::{ToolHandler, ToolResult};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeToolArguments, RealtimeVoiceChannel,
    RealtimeVoiceChannelOptions,
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

async fn call(options: RealtimeVoiceChannelOptions, wire: RealtimeToolArguments) -> String {
    call_named(options, "lookup", wire).await
}

async fn call_named(
    options: RealtimeVoiceChannelOptions,
    name: &str,
    wire: RealtimeToolArguments,
) -> String {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("agent").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        options,
    )
    .unwrap();
    let session = channel
        .start_session(
            RoomId::new("room").unwrap(),
            ParticipantId::new("caller").unwrap(),
            Arc::new(()),
            roomkit_realtime::StartSessionOptions::default(),
        )
        .await
        .unwrap();
    provider
        .simulate_tool_call(&session, "id", name, Some(wire))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), channel.drain_media(&session))
        .await
        .unwrap();
    let rows = provider.tool_results();
    assert_eq!(rows.len(), 1);
    let (room, id, result) = rows.into_iter().next().unwrap();
    assert_eq!(room, session.id);
    assert_eq!(id, "id");
    channel.end_session(&session).await;
    result
}

#[tokio::test]
async fn the_handler_receives_repaired_wire_arguments_and_the_sessions_catalogue() {
    let options = RealtimeVoiceChannelOptions {
        tools: Some(vec![
            json!({"name":"lookup","parameters":{"type":"object","properties":{"count":{"type":"integer"},"optional":{"type":"string"}}}}),
        ]),
        tool_handler: Some(ToolHandler::new(|_, args| async move {
            assert_eq!(args["count"], 2);
            assert!(
                roomkit_ai::current_tool_allowed_names()
                    .unwrap()
                    .contains("lookup")
            );
            assert!(roomkit_ai::current_response_metadata().is_none());
            Ok(ToolResult::Text("résultat".into()))
        })),
        tool_result_max_length: 3,
        ..Default::default()
    };
    assert_eq!(
        call(
            options,
            RealtimeToolArguments::Text(r#"{"count":"2"}"#.into())
        )
        .await,
        "rés"
    );
}

#[tokio::test]
async fn a_tool_with_an_override_times_out_even_when_the_channel_has_no_limit() {
    let options = RealtimeVoiceChannelOptions {
        tool_handler: Some(ToolHandler::new(|_, _| std::future::pending())),
        tool_timeout_seconds: None,
        tool_timeouts: Some(BTreeMap::from([(
            "lookup".to_owned(),
            Some(Duration::from_millis(2)),
        )])),
        ..Default::default()
    };
    let result = call(options, RealtimeToolArguments::Object(Metadata::new())).await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&result).unwrap(),
        json!({"error":"Tool 'lookup' failed (ToolTimeoutError)"})
    );
}

#[tokio::test]
async fn truncated_arguments_keep_their_own_error() {
    let options = RealtimeVoiceChannelOptions {
        tool_handler: Some(ToolHandler::new(|_, _| async {
            panic!("a cut call ran its tool")
        })),
        ..Default::default()
    };
    let result = call(options, RealtimeToolArguments::Cut(String::new())).await;
    let error: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(error["error"], "Tool call cut off");
}

#[tokio::test]
async fn a_dynamic_handler_can_decline_with_a_text_or_object_envelope() {
    for answer in [
        ToolResult::Text(r#"{"error":"Unknown tool: lookup"}"#.into()),
        ToolResult::Json(json!({"error":"Unknown tool: lookup"})),
    ] {
        let options = RealtimeVoiceChannelOptions {
            tool_handler: Some(ToolHandler::new(move |_, _| {
                let answer = answer.clone();
                async move { Ok(answer) }
            })),
            ..Default::default()
        };
        let result = call(options, RealtimeToolArguments::Object(Metadata::new())).await;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&result).unwrap(),
            json!({"error":"No handler for tool lookup"})
        );
    }
}
