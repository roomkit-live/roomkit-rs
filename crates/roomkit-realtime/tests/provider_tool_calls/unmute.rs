//! A call that muted the input ends even when the transport panics while it
//! unmutes: a drain of the session's calls returns (RFC §12.4).
use roomkit::model::{ChannelId, ParticipantId, RoomId};
use roomkit::voice::{VoiceAudio, VoiceBackend, VoiceFuture, VoiceSession};
use roomkit_ai::{ToolHandler, ToolResult};
use roomkit_realtime::{MockRealtimeProvider, RealtimeVoiceChannel, RealtimeVoiceChannelOptions};
use serde_json::json;
use std::{sync::Arc, time::Duration};

/// A transport that mutes the input and panics when asked to unmute it.
struct UnmutePanics;

impl VoiceBackend for UnmutePanics {
    fn name(&self) -> &'static str {
        "unmute-panics"
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn set_input_muted(&self, _: &VoiceSession, muted: bool) {
        assert!(muted, "the transport fails to unmute the input");
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_transport_that_panics_while_it_unmutes_does_not_hold_the_drain() {
    let provider = Arc::new(MockRealtimeProvider::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("agent").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(UnmutePanics),
        RealtimeVoiceChannelOptions {
            mute_on_tool_call: true,
            tools: Some(vec![
                json!({"name": "lookup", "parameters": {"type": "object"}}),
            ]),
            tool_handler: Some(ToolHandler::new(|_, _| async {
                Ok(ToolResult::Text("found".into()))
            })),
            ..Default::default()
        },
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
        .simulate_tool_call(&session, "id", "lookup", None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), channel.drain_media(&session))
        .await
        .expect("the drain waits for a call whose unmute panicked");
    assert_eq!(provider.tool_results().len(), 1);
    channel.end_session(&session).await;
}
