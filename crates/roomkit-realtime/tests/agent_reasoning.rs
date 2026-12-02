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
