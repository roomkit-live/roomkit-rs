//! Live tool admission, cancellation and stale reads (RFC §12.4).
use super::*;
use roomkit::voice::VoiceSession;
use roomkit_ai::{
    AiChannel, AiChannelOptions, ToolConcurrency,
    testing::{ScriptedProvider, ScriptedRound},
};
use roomkit_realtime::{
    AgentReasoningBackend, AgentReasoningBackendOptions, SimulateDelegationOptions,
    SimulateTranscriptionOptions, StartSessionOptions, TranscriptionRole,
};
use tokio::sync::{Notify, mpsc};

async fn session(channel: &RealtimeVoiceChannel, who: &str) -> Arc<VoiceSession> {
    channel
        .start_session(
            RoomId::new("room").unwrap(),
            ParticipantId::new(who).unwrap(),
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
        .unwrap()
}

fn setup(
    options: RealtimeVoiceChannelOptions,
) -> (RealtimeVoiceChannel, Arc<MockRealtimeProvider>) {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        options,
    )
    .unwrap();
    (channel, provider)
}

async fn within<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(4), work)
        .await
        .unwrap()
}

fn handler() -> (ToolHandler, mpsc::UnboundedReceiver<String>, Arc<Notify>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let resume = Arc::new(Notify::new());
    let release = Arc::clone(&resume);
    let tool = ToolHandler::new(move |name, _| {
        let (started, resume) = (tx.clone(), Arc::clone(&release));
        async move {
            started.send(name.clone()).unwrap();
            if name == "read" {
                resume.notified().await;
            }
            Ok(ToolResult::Text(name))
        }
    });
    (tool, rx, resume)
}

#[tokio::test]
async fn a_served_writer_invalidates_only_overlapping_reads_in_its_session() {
    let (tool, mut calls, release) = handler();
    let (channel, provider) = setup(RealtimeVoiceChannelOptions {
        tool_handler: Some(tool),
        tool_invalidation: [("click".into(), ["read".into()].into())].into(),
        ..Default::default()
    });
    let first = session(&channel, "alice").await;
    let second = session(&channel, "bob").await;
    for target in [&first, &second] {
        provider
            .simulate_tool_call(target, "1", "read", None)
            .await
            .unwrap();
        assert_eq!(within(calls.recv()).await.as_deref(), Some("read"));
    }
    provider
        .simulate_tool_call(&first, "2", "click", None)
        .await
        .unwrap();
    assert_eq!(within(calls.recv()).await.as_deref(), Some("click"));
    within(async {
        while provider.tool_results().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    release.notify_waiters();
    for target in [&first, &second] {
        within(channel.drain_media(target)).await;
        channel.end_session(target).await;
    }
    let rows = provider.tool_results();
    assert_eq!(rows.len(), 3);
    let read = |s: &VoiceSession| {
        rows.iter()
            .find(|(id, key, _)| *id == s.id && key == "1")
            .unwrap()
            .2
            .as_str()
    };
    assert!(read(&first).starts_with("[stale_tool_result]"));
    assert_eq!(read(&second), "read");
}

#[tokio::test]
async fn cancelling_a_queued_call_runs_no_handler_and_releases_the_id() {
    for mode in [ToolConcurrency::Sequential, ToolConcurrency::exclusive()] {
        let (tool, mut calls, release) = handler();
        let (channel, provider) = setup(RealtimeVoiceChannelOptions {
            tool_handler: Some(tool),
            tool_concurrency: [("read".into(), mode.clone()), ("click".into(), mode)].into(),
            ..Default::default()
        });
        let target = session(&channel, "alice").await;
        provider
            .simulate_tool_call(&target, "1", "read", None)
            .await
            .unwrap();
        assert_eq!(within(calls.recv()).await.as_deref(), Some("read"));
        provider
            .simulate_tool_call(&target, "2", "click", None)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        assert!(calls.try_recv().is_err());
        provider
            .simulate_tool_call_cancellation(&target, &["2".to_owned()])
            .await
            .unwrap();
        provider
            .simulate_tool_call(&target, "2", "click", None)
            .await
            .unwrap();
        release.notify_one();
        within(channel.drain_media(&target)).await;
        assert_eq!(calls.try_recv().unwrap(), "click");
        assert!(calls.try_recv().is_err());
        assert_eq!(provider.tool_results().len(), 2);
        channel.end_session(&target).await;
    }
}

#[tokio::test]
async fn the_session_owns_the_shared_group_and_the_agent_invalidates_its_replay() {
    let (tool, mut calls, _) = handler();
    let group = ToolConcurrency::exclusive();
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("call", "lookup", "{}"), ("write", "click", "{}")]),
        ScriptedRound::answering("Found it."),
    ]);
    let agent = AiChannel::new(
        "reasoner".parse().unwrap(),
        model.clone(),
        AiChannelOptions {
            tool_concurrency: [("lookup".into(), group.clone())].into(),
            ..Default::default()
        },
    )
    .unwrap();
    let backend =
        AgentReasoningBackend::new(agent, AgentReasoningBackendOptions::default()).unwrap();
    let (channel, provider) = setup(RealtimeVoiceChannelOptions {
        reasoning_backend: Some(Arc::new(backend)),
        tools: Some(vec![
            json!({"name":"lookup","description":"Lookup"}),
            json!({"name":"click","description":"Open","changes_state":true}),
        ]),
        tool_handler: Some(tool),
        tool_concurrency: [
            ("lookup".into(), group),
            ("click".into(), ToolConcurrency::Sequential),
        ]
        .into(),
        tool_invalidation: [("click".into(), ["lookup".into()].into())].into(),
        ..Default::default()
    });
    let target = session(&channel, "alice").await;
    delegate(&provider, &target).await;
    within(async {
        while provider.delegation_outputs().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(calls.try_recv().unwrap(), "lookup");
    assert_eq!(calls.try_recv().unwrap(), "click");
    assert!(calls.try_recv().is_err());
    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    let results: Vec<_> = requests[1]
        .messages
        .iter()
        .flat_map(roomkit_ai::AiMessage::tool_results)
        .collect();
    assert!(results[0].as_text().starts_with("[stale_tool_result]"));
    assert_eq!(results[1].as_text(), "click");
    channel.end_session(&target).await;
}

// Python: tests/test_realtime_tool_schedule.py::test_an_agents_group_never_blocks_the_calls_queued_ahead_of_it
#[tokio::test]
async fn a_later_read_never_takes_the_group_from_an_earlier_click() {
    let (tool, mut calls, release) = handler();
    let group = ToolConcurrency::exclusive();
    let agent = AiChannel::new(
        "reasoner".parse().unwrap(),
        ScriptedProvider::new([
            ScriptedRound::calling(
                "",
                [
                    ("c1", "read", "{}"),
                    ("c2", "click", "{}"),
                    ("c3", "read", "{}"),
                ],
            ),
            ScriptedRound::answering("Finished."),
        ]),
        AiChannelOptions {
            tool_concurrency: [("read".into(), group.clone())].into(),
            ..Default::default()
        },
    )
    .unwrap();
    let backend =
        AgentReasoningBackend::new(agent, AgentReasoningBackendOptions::default()).unwrap();
    let (channel, provider) = setup(RealtimeVoiceChannelOptions {
        reasoning_backend: Some(Arc::new(backend)),
        tools: Some(
            ["read", "click"]
                .map(|name| json!({"name":name,"description":name}))
                .into(),
        ),
        tool_handler: Some(tool),
        tool_concurrency: [
            ("read".into(), ToolConcurrency::Sequential),
            ("click".into(), group),
        ]
        .into(),
        ..Default::default()
    });
    let target = session(&channel, "alice").await;
    delegate(&provider, &target).await;
    assert_eq!(within(calls.recv()).await.as_deref(), Some("read"));
    release.notify_one();
    assert_eq!(within(calls.recv()).await.as_deref(), Some("click"));
    assert_eq!(within(calls.recv()).await.as_deref(), Some("read"));
    release.notify_one();
    within(channel.drain_media(&target)).await;
    channel.end_session(&target).await;
}

async fn delegate(provider: &MockRealtimeProvider, target: &Arc<VoiceSession>) {
    provider
        .simulate_transcription(
            target,
            "Look up X",
            SimulateTranscriptionOptions {
                is_final: false,
                role: TranscriptionRole::User,
            },
        )
        .await
        .unwrap();
    provider
        .simulate_delegation(target, "d", SimulateDelegationOptions::default())
        .await
        .unwrap();
}

// Python: tests/test_realtime_tool_schedule.py::test_a_cancel_stops_a_relayed_call_still_held_back
#[tokio::test]
async fn a_cancel_stops_a_relayed_call_still_held_back() {
    let (tool, mut calls, release) = handler();
    let keyboard = ToolConcurrency::exclusive();
    let agent = AiChannel::new(
        "reasoner".parse().unwrap(),
        ScriptedProvider::new([
            ScriptedRound::calling("", [("c1", "click", "{}"), ("c2", "probe", "{}")]),
            ScriptedRound::answering("Finished."),
        ]),
        AiChannelOptions::default(),
    )
    .unwrap();
    let backend =
        AgentReasoningBackend::new(agent.clone(), AgentReasoningBackendOptions::default()).unwrap();
    let (channel, provider) = setup(RealtimeVoiceChannelOptions {
        reasoning_backend: Some(Arc::new(backend)),
        tools: Some(
            ["read", "click", "probe"]
                .map(|name| json!({"name":name,"description":name}))
                .into(),
        ),
        tool_handler: Some(tool),
        tool_concurrency: [
            ("read".into(), keyboard.clone()),
            ("click".into(), keyboard),
        ]
        .into(),
        ..Default::default()
    });
    let target = session(&channel, "alice").await;
    provider
        .simulate_tool_call(&target, "holder", "read", None)
        .await
        .unwrap();
    assert_eq!(within(calls.recv()).await.as_deref(), Some("read"));
    delegate(&provider, &target).await;
    assert_eq!(within(calls.recv()).await.as_deref(), Some("probe"));
    let reached = agent
        .steer(
            roomkit::model::Cancel::default(),
            roomkit_ai::SteerOptions {
                room_id: Some(target.room_id.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(reached, 1);
    within(async {
        while roomkit::Channel::active_turns(&agent) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    release.notify_one();
    within(channel.drain_media(&target)).await;
    channel.end_session(&target).await;
    assert!(calls.try_recv().is_err());
}
