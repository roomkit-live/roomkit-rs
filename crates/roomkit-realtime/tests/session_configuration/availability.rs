//! RFC §12.4 and §12.4.1: direct tool declarations and delegated access are independent.
use super::{Toolless, start, warnings::Warnings};
use roomkit::model::Metadata;
use roomkit_ai::{
    AiTool, HumanInputToolHandler, HumanInputToolHandlerOptions, Skill, SkillMetadata,
    SkillRegistry, ToolHandler,
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    RealtimeVoiceProvider, ReasoningBackend, ReasoningOutput, ReasoningRequest, ReasoningStream,
    SimulateDelegationOptions, SimulateTranscriptionOptions, TranscriptionRole,
};
use serde_json::json;
use std::sync::Arc;

struct Backend;
impl ReasoningBackend for Backend {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        Box::pin(futures_util::stream::once(async move {
            let names: Vec<_> = request.tools.iter().map(|t| &t["name"]).collect();
            assert_eq!(names, ["lookup", "ask"]);
            let result = request.execute_tool.unwrap()("lookup".into(), Metadata::new()).await?;
            Ok(ReasoningOutput {
                is_final: true,
                ..ReasoningOutput::new(result)
            })
        }))
    }
}

fn options() -> RealtimeVoiceChannelOptions {
    let human = HumanInputToolHandler::new(
        ["ask"],
        HumanInputToolHandlerOptions {
            tool_definitions: vec![AiTool::new("ask", "Ask the caller").unwrap()],
            ..Default::default()
        },
    )
    .unwrap();
    RealtimeVoiceChannelOptions {
        tools: Some(vec![
            json!({"name":"lookup", "description":"Look up a flight"}),
        ]),
        tool_handler: Some(ToolHandler::new(|_, _| async { Ok("On time".into()) })),
        human_input_handler: Some(human),
        ..Default::default()
    }
}

fn channel(
    provider: Arc<dyn RealtimeVoiceProvider>,
    options: RealtimeVoiceChannelOptions,
) -> RealtimeVoiceChannel {
    RealtimeVoiceChannel::new(
        "voice".parse().unwrap(),
        provider,
        Arc::new(MockRealtimeTransport::new()),
        options,
    )
    .unwrap()
}

fn delegating() -> Arc<Toolless> {
    Arc::new(Toolless {
        integrator: true,
        ..Default::default()
    })
}

#[tokio::test]
async fn a_backend_receives_the_catalogue_but_the_voice_model_receives_none() {
    let (logs, _capture) = Warnings::capture();
    let provider = delegating();
    let channel = channel(
        Arc::<Toolless>::clone(&provider),
        RealtimeVoiceChannelOptions {
            reasoning_backend: Some(Arc::new(Backend)),
            ..options()
        },
    );
    let session = start(&channel, Metadata::new()).await.unwrap();
    provider
        .mock
        .simulate_transcription(
            &session,
            "Is my flight late?",
            SimulateTranscriptionOptions {
                is_final: false,
                role: TranscriptionRole::User,
            },
        )
        .await
        .unwrap();
    provider
        .mock
        .simulate_delegation(&session, "d", SimulateDelegationOptions::default())
        .await
        .unwrap();
    channel.drain_media(&session).await;
    assert_eq!(*provider.declarations.lock().unwrap(), [None]);
    assert_eq!(
        provider.mock.delegation_outputs(),
        [(session.id.clone(), "d".into(), "On time".into(), true)]
    );
    assert_eq!(logs.containing("cannot call tools"), Vec::<String>::new());
    channel.close().await;
}

#[tokio::test]
async fn without_a_backend_each_unavailable_kind_warns_once_across_sessions() {
    let (logs, _capture) = Warnings::capture();
    let channel = channel(delegating(), options());
    for _ in 0..2 {
        let session = start(&channel, Metadata::new()).await.unwrap();
        channel.end_session(&session).await;
    }
    assert_eq!(logs.containing("cannot call tools").len(), 2);
    assert_eq!(logs.containing("application").len(), 1);
    assert_eq!(logs.containing("human-input").len(), 1);
    channel.close().await;
}

#[test]
fn a_configured_but_inactive_backend_does_not_hide_missing_tools() {
    let (logs, _capture) = Warnings::capture();
    let _channel = channel(
        Arc::new(Toolless::default()),
        RealtimeVoiceChannelOptions {
            reasoning_backend: Some(Arc::new(Backend)),
            ..options()
        },
    );
    assert_eq!(logs.containing("cannot delegate").len(), 1);
    assert_eq!(logs.containing("cannot call tools").len(), 2);
}

#[test]
fn skills_still_require_direct_tools() {
    let skills = Arc::new(SkillRegistry::default());
    skills
        .add(Skill {
            metadata: SkillMetadata::new("guide", "Test skill"),
            instructions: "Read the guide.".into(),
            path: std::path::PathBuf::new(),
        })
        .unwrap();
    let (logs, _capture) = Warnings::capture();
    let _channel = channel(
        delegating(),
        RealtimeVoiceChannelOptions {
            skills: Some(skills),
            reasoning_backend: Some(Arc::new(Backend)),
            ..options()
        },
    );
    assert_eq!(logs.containing("cannot call tools").len(), 1);
    assert_eq!(logs.containing("skill").len(), 1);
}

#[test]
fn direct_tools_or_an_empty_catalogue_need_no_warning() {
    let (logs, _capture) = Warnings::capture();
    let _direct = channel(Arc::new(MockRealtimeProvider::default()), options());
    let _empty = channel(
        Arc::new(Toolless::default()),
        RealtimeVoiceChannelOptions::default(),
    );
    assert_eq!(logs.containing("cannot call tools"), Vec::<String>::new());
}
