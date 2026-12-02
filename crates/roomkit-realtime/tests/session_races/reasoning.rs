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

#[tokio::test]
async fn standalone_integrator_receives_partial_words_and_releases_the_stream_before_cleanup() {
    let (requests, mut observed) = mpsc::unbounded_channel();
    let backend = Arc::new(Backend {
        requests,
        running: Arc::default(),
        ended: AtomicBool::new(false),
        closed: AtomicBool::new(false),
    });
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
