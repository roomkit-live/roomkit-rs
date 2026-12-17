//! Application reasoning over the voice session's tool gate.
use futures_util::TryStreamExt;
use roomkit::{
    model::{ChannelId, Metadata, ParticipantId, RoomId},
    voice::{VoiceSession, VoiceSessionOptions},
};
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_realtime::{
    AIProviderReasoningBackend, AIProviderReasoningBackendOptions, ReasoningBackend,
    ReasoningRequest, TranscriptLine, TranscriptionRole,
};
use serde_json::json;
use std::sync::Arc;

fn session() -> Result<Arc<VoiceSession>, roomkit::ChannelError> {
    Ok(Arc::new(VoiceSession::new(
        "voice".into(),
        RoomId::new("room")?,
        ParticipantId::new("caller")?,
        ChannelId::new("voice")?,
        VoiceSessionOptions::default(),
    )))
}

fn question(session: &Arc<VoiceSession>, first: bool) -> ReasoningRequest {
    let mut request = ReasoningRequest::new(
        Arc::clone(session),
        "delegate",
        vec![TranscriptLine {
            role: TranscriptionRole::User,
            text: "What is the gate?".into(),
        }],
        first,
    );
    request.tools.push(json!({"name":"lookup","description":"Find the gate","parameters":{"type":"object","properties":{}}}));
    request
}

/// RFC §6.4 and §12.4.1. Delegation must preserve early-read and repeat guards.
#[tokio::test]
async fn delegation_keeps_the_state_change_flag() {
    let model = ScriptedProvider::new([ScriptedRound::answering("Done.")]);
    let backend = AIProviderReasoningBackend::new(
        model.clone(),
        AIProviderReasoningBackendOptions::default(),
    )
    .unwrap();
    let mut request = question(&session().unwrap(), true);
    request.tools[0]["changes_state"] = json!(true);
    let _answers: Vec<_> = backend.run(request).try_collect().await.unwrap();
    let requests = model.requests();
    let tool = requests[0]
        .tools
        .iter()
        .find(|tool| tool.name == "lookup")
        .unwrap();
    assert!(tool.changes_state);
}

#[tokio::test]
async fn a_text_provider_keeps_its_tool_round_and_releases_ended_history() {
    let model = ScriptedProvider::new([
        ScriptedRound::calling("Checking.", [("call-1", "lookup", "{}")]).with_call_metadata(
            "call-1",
            Metadata::from_iter([("thought_signature".into(), json!("opaque"))]),
        ),
        ScriptedRound::answering("Gate C14."),
        ScriptedRound::answering("C14 again."),
        ScriptedRound::answering("New session."),
    ]);
    let backend = AIProviderReasoningBackend::new(
        model.clone(),
        AIProviderReasoningBackendOptions {
            spoken_progress: true,
            ..Default::default()
        },
    )
    .unwrap();
    let session = session().unwrap();
    let mut first = question(&session, true);
    first
        .tools
        .extend([json!(null), json!({}), json!({"name":""})]);
    first.tools[0]["tags"] = json!(7);
    first.execute_tool = Some(Arc::new(|_, _| Box::pin(async { Ok("C14".into()) })));
    let outputs: Vec<_> = backend.run(first).try_collect().await.unwrap();
    assert_eq!(
        outputs
            .iter()
            .map(|o| (o.text.as_str(), o.spoken, o.is_final))
            .collect::<Vec<_>>(),
        [("Checking.", true, false), ("Gate C14.", true, true)]
    );
    let follow_up: Vec<_> = backend
        .run(question(&session, false))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(follow_up[0].text, "C14 again.");
    backend.session_ended(&session.id).await.unwrap();
    let fresh: Vec<_> = backend
        .run(question(&session, true))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(fresh[0].text, "New session.");
    let requests = model.requests();
    assert!(requests[0].room.is_none());
    assert!(requests[0].system_prompt.is_none());
    assert_eq!(requests[1].messages.len(), 3);
    assert_eq!(
        requests[1].messages[1].tool_calls()[0].metadata["thought_signature"],
        "opaque"
    );
    assert_eq!(requests[2].messages.len(), 5);
    assert_eq!(
        requests[2].messages[1].tool_calls()[0].metadata["thought_signature"],
        "opaque"
    );
    assert_eq!(requests[3].messages.len(), 1);
}

#[tokio::test]
async fn a_tool_executor_failure_keeps_its_private_message_out_of_the_next_generation() {
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("call-1", "lookup", "{}")]),
        ScriptedRound::answering("Try later."),
    ]);
    let backend = AIProviderReasoningBackend::new(
        model.clone(),
        AIProviderReasoningBackendOptions::default(),
    )
    .unwrap();
    let mut request = question(&session().unwrap(), true);
    request.execute_tool = Some(Arc::new(|_, _| {
        Box::pin(async {
            let error: roomkit::ChannelError = Box::new(roomkit::ClassedError::new(
                "LookupError",
                std::io::Error::other("sensitive booking details"),
            ));
            Err(error)
        })
    }));
    let answer: Vec<_> = backend.run(request).try_collect().await.unwrap();
    assert_eq!(answer[0].text, "Try later.");
    let sent = model.requests()[1].messages[2].text();
    assert!(sent.contains("LookupError"));
    assert!(!sent.contains("sensitive booking details"));
}

#[tokio::test]
async fn a_known_provider_result_finishes_reporting_when_the_delegation_is_cut() {
    use roomkit_ai::{AiResponse, AiToolCall, ServedCall};
    use std::sync::Mutex;
    use tokio::sync::Notify;

    let mut call = AiToolCall::new("c1", "lookup");
    call.served = Some(ServedCall {
        result: "already served".into(),
        is_error: false,
    });
    let mut response = AiResponse::new("");
    response.tool_calls.push(call);
    let model = ScriptedProvider::new([ScriptedRound::whole_response(response)]);
    let backend =
        AIProviderReasoningBackend::new(model, AIProviderReasoningBackendOptions::default())
            .unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let observed = Arc::new(Mutex::new(Vec::new()));
    let mut request = question(&session().unwrap(), true);
    request.report_call = Some(Arc::new({
        let (entered, release, observed) = (
            Arc::clone(&entered),
            Arc::clone(&release),
            Arc::clone(&observed),
        );
        move |_, _, text, options| {
            let (release, observed) = (Arc::clone(&release), Arc::clone(&observed));
            entered.notify_one();
            Box::pin(async move {
                release.notified().await;
                observed
                    .lock()
                    .unwrap()
                    .push((text, options.tool_call_id, options.is_error));
                Ok(())
            })
        }
    }));
    {
        let answer = backend.run(request).try_collect::<Vec<_>>();
        tokio::select! {
            result = answer => panic!("unexpected end of delegation: {result:?}"),
            () = entered.notified() => {}
            () = tokio::time::sleep(std::time::Duration::from_secs(2)) => panic!("missing provider report"),
        }
    }
    release.notify_one();
    backend.close().await.unwrap();
    assert_eq!(
        *observed.lock().unwrap(),
        [("already served".into(), Some("c1".into()), false)]
    );
}

#[tokio::test]
async fn a_delegation_routes_its_transcript_without_requesting_room_overrides() {
    use roomkit_ai::{AiChannel, AiChannelOptions, AiRouter, AiRouterFuture, RouteRequest};
    use roomkit_realtime::{AgentReasoningBackend, AgentReasoningBackendOptions};
    use std::sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    };
    struct Router(ScriptedProvider, Arc<Mutex<Vec<RouteRequest>>>);
    impl AiRouter for Router {
        fn route(&self, request: RouteRequest) -> AiRouterFuture<'_> {
            self.1
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(request);
            let provider: Arc<dyn roomkit_ai::DynAiProvider> = Arc::new(self.0.clone());
            Box::pin(std::future::ready(Some(provider)))
        }
    }
    let requests = Arc::new(Mutex::new(Vec::new()));
    let consulted = Arc::new(AtomicBool::new(false));
    let room_override = Arc::clone(&consulted);
    let router = Router(
        ScriptedProvider::new([ScriptedRound::answering("Gate C14.")]),
        Arc::clone(&requests),
    );
    let agent = AiChannel::routed(
        ChannelId::new("router").unwrap(),
        router,
        AiChannelOptions {
            config_provider: Some(Arc::new(move |_, _| {
                room_override.store(true, Ordering::SeqCst);
                Box::pin(async { Ok(None) })
            })),
            ..AiChannelOptions::default()
        },
    )
    .unwrap();
    let backend =
        AgentReasoningBackend::new(agent.clone(), AgentReasoningBackendOptions::default()).unwrap();
    assert!(AgentReasoningBackend::new(agent, AgentReasoningBackendOptions::default()).is_err());
    let session = session().unwrap();
    let answer: Vec<_> =
        roomkit_ai::tool_turn_context(roomkit_ai::ToolTurnContextOptions::default(), async {
            let before = roomkit_ai::current_tool_allowed_names();
            let answer: Vec<_> = backend
                .run(question(&session, true))
                .try_collect()
                .await
                .unwrap();
            assert_eq!(roomkit_ai::current_tool_allowed_names(), before);
            answer
        })
        .await
        .unwrap();
    assert_eq!(answer[0].text, "Gate C14.");
    assert!(!consulted.load(Ordering::SeqCst));
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].event.is_none());
    assert_eq!(requests[0].room_id.as_ref().unwrap().as_str(), "room");
    assert!(requests[0].text.contains("What is the gate?"));
}

#[tokio::test]
async fn a_request_that_cannot_start_leaves_conversation_history_intact() {
    let model = ScriptedProvider::new([
        ScriptedRound::answering("First."),
        ScriptedRound::answering("Second."),
    ]);
    let backend = AIProviderReasoningBackend::new(
        model.clone(),
        AIProviderReasoningBackendOptions::default(),
    )
    .unwrap();
    let session = session().unwrap();
    backend
        .run(question(&session, true))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut invalid = question(&session, false);
    invalid.transcript[0].text = "Never delivered".into();
    invalid.tools = vec![json!({"name": "bad name", "parameters": {"type": "object"}})];
    assert!(
        backend
            .run(invalid.clone())
            .try_collect::<Vec<_>>()
            .await
            .is_err()
    );
    invalid.tools = vec![json!({"name": 7})];
    assert!(backend.run(invalid).try_collect::<Vec<_>>().await.is_err());
    backend
        .run(question(&session, false))
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let calls = model.requests();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].messages.len(), 3);
    assert_eq!(calls[1].messages[1].text(), "First.");
}
