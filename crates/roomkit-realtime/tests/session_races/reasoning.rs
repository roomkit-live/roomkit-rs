//! Exercise an application backend on a standalone voice channel.
use super::{
    ChannelId, MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel,
    RealtimeVoiceChannelOptions, start, within,
};
use roomkit::voice::VoiceFuture;
use roomkit_realtime::{
    ReasoningBackend, ReasoningOutput, ReasoningRequest, ReasoningStream,
    SimulateDelegationOptions, SimulateTranscriptionOptions,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::mpsc;

struct Backend {
    requests: mpsc::UnboundedSender<ReasoningRequest>,
    running: Arc<AtomicBool>,
    ended: AtomicBool,
    closed: AtomicBool,
}

struct Running(Arc<AtomicBool>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl ReasoningBackend for Backend {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        self.requests.send(request).unwrap();
        self.running.store(true, Ordering::Release);
        let running = Running(Arc::clone(&self.running));
        Box::pin(futures_util::stream::unfold(
            (running, false),
            |(running, sent)| async move {
                if sent {
                    std::future::pending::<()>().await;
                }
                Some((
                    Ok(ReasoningOutput {
                        spoken: false,
                        ..ReasoningOutput::new("Silent context")
                    }),
                    (running, true),
                ))
            },
        ))
    }

    fn session_ended<'a>(&'a self, _session_id: &'a str) -> VoiceFuture<'a> {
        Box::pin(async {
            assert!(!self.running.load(Ordering::Acquire));
            assert!(!self.ended.swap(true, Ordering::AcqRel));
            Ok(())
        })
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async {
            assert!(self.ended.load(Ordering::Acquire));
            assert!(!self.closed.swap(true, Ordering::AcqRel));
            Ok(())
        })
    }
}

fn probe() -> (Arc<Backend>, mpsc::UnboundedReceiver<ReasoningRequest>) {
    let (requests, observed) = mpsc::unbounded_channel();
    (
        Arc::new(Backend {
            requests,
            running: Arc::default(),
            ended: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }),
        observed,
    )
}

#[tokio::test]
async fn standalone_integrator_receives_partial_words_and_releases_the_stream_before_cleanup() {
    let (backend, mut observed) = probe();
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::default()),
        RealtimeVoiceChannelOptions {
            reasoning_backend: Some(Arc::<Backend>::clone(&backend)),
            ..RealtimeVoiceChannelOptions::default()
        },
    )
    .unwrap();
    let session = start(&channel).await.unwrap();
    provider
        .simulate_transcription(
            &session,
            "My question",
            SimulateTranscriptionOptions {
                is_final: false,
                role: roomkit_realtime::TranscriptionRole::User,
            },
        )
        .await
        .unwrap();
    provider
        .simulate_delegation(&session, "d", SimulateDelegationOptions::default())
        .await
        .unwrap();
    let request = within(observed.recv()).await.unwrap();
    assert!(request.first);
    assert_eq!(request.transcript[0].text, "My question");
    within(channel.end_session(&session)).await;
    assert!(backend.ended.load(Ordering::Acquire));
    assert!(
        request.execute_tool.unwrap()("late".into(), roomkit::model::Metadata::new())
            .await
            .is_err()
    );
    within(channel.close()).await;
    assert!(backend.closed.load(Ordering::Acquire));
}

struct EndingBackend {
    probe: Arc<Backend>,
    outcome: tokio::sync::watch::Sender<bool>,
}

impl ReasoningBackend for EndingBackend {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        if request.first {
            return self.probe.run(request);
        }
        Box::pin(futures_util::stream::once(async move {
            let result = request.execute_tool_call.unwrap()(
                "hangup".into(),
                roomkit::model::Metadata::new(),
            )
            .await?;
            self.outcome
                .send_replace(!result.is_error && result.text == "bye");
            Ok(ReasoningOutput::new("ended"))
        }))
    }
    fn session_ended<'a>(&'a self, session_id: &'a str) -> VoiceFuture<'a> {
        self.probe.session_ended(session_id)
    }
}

#[tokio::test]
async fn a_tool_that_ends_its_session_spares_its_own_delegation_alone() {
    type Active = std::sync::OnceLock<(RealtimeVoiceChannel, Arc<roomkit::voice::VoiceSession>)>;
    let connection = Arc::new(Active::new());
    let relay = Arc::downgrade(&connection);
    let hangup = roomkit_ai::ToolHandler::new(move |_, _| {
        let connection = relay.upgrade().unwrap();
        async move {
            let (channel, session) = connection.get().unwrap();
            channel.end_session(session).await;
            Ok(roomkit_ai::ToolResult::Text("bye".into()))
        }
    });
    let (probe, mut first) = probe();
    let (outcome, mut received) = tokio::sync::watch::channel(false);
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::default()),
        RealtimeVoiceChannelOptions {
            reasoning_backend: Some(Arc::new(EndingBackend {
                probe: Arc::clone(&probe),
                outcome,
            })),
            tool_handler: Some(hangup),
            tools: Some(vec![
                serde_json::json!({"name":"hangup","parameters":{"type":"object"}}),
            ]),
            ..RealtimeVoiceChannelOptions::default()
        },
    )
    .unwrap();
    let session = start(&channel).await.unwrap();
    connection
        .set((channel.clone(), Arc::clone(&session)))
        .unwrap();
    provider
        .simulate_transcription(
            &session,
            "Check.",
            SimulateTranscriptionOptions {
                is_final: false,
                role: roomkit_realtime::TranscriptionRole::User,
            },
        )
        .await
        .unwrap();
    provider
        .simulate_delegation(&session, "first", SimulateDelegationOptions::default())
        .await
        .unwrap();
    within(first.recv()).await.unwrap();
    provider
        .simulate_delegation(&session, "second", SimulateDelegationOptions::default())
        .await
        .unwrap();
    assert!(within(received.wait_for(|ok| *ok)).await.is_ok());
    assert!(probe.ended.load(Ordering::Acquire));
    within(channel.close()).await;
}
