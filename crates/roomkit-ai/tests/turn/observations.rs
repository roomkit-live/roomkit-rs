//! Per-generation host views.
use super::support::{Room, channel};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiImagePart, AiMessageContent, AiTool, ModelObservation,
    ObservationPolicy, ToolHandler, ToolResult,
};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn new_sample_after_write_and_none_on_timeout() {
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("c1", "click", "{}")]),
        ScriptedRound::calling("", [("c2", "inspect", "{}")]),
        ScriptedRound::answering("done"),
    ]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let mut policy = ObservationPolicy::new(move |request| {
        let mut calls = recorded.lock().unwrap();
        calls.push(request);
        let n = calls.len();
        async move {
            if n == 2 {
                std::future::pending::<()>().await;
            }
            Some(ModelObservation {
                sequence: 7,
                description: "screen".into(),
                image: Some(AiImagePart::new("data:image/jpeg;base64,AA==")),
                ..Default::default()
            })
        }
    });
    policy.timeout = std::time::Duration::from_millis(20);
    policy.invalidate_after.insert("click".into());
    let options = AiChannelOptions {
        tools: ["click", "inspect"]
            .map(|name| AiTool::new(name, name).unwrap().into())
            .into(),
        tool_handler: Some(ToolHandler::new(|name, _| async move {
            Ok(ToolResult::Text(name))
        })),
        observations: Some(policy),
        ..Default::default()
    };
    let agent = AiChannel::new(channel("assistant"), model.clone(), options).unwrap();
    Room::with_agent(agent).await.says("go").await;
    let requests = model.requests();
    assert_eq!(requests.len(), 3);
    assert!(
        matches!(&requests[0].messages.last().unwrap().content, AiMessageContent::Parts(p) if p.len()==2)
    );
    assert!(
        requests[1..]
            .iter()
            .flat_map(|r| &r.messages)
            .all(|m| m.content.text() != "screen")
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls[1].served_tools, ["click"]);
    assert_eq!(calls[2].previous_sequence, Some(7));
    assert!(calls[2].needs_fresh);
}
