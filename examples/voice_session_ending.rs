//! A call that ends by itself: after a silence, or when the model hangs up (RFC §12.2).
//!
//! `SessionEnding` has a realtime voice channel end a session nobody uses any
//! more. Silence is not counted while the assistant speaks, nor while a tool or
//! a delegated task runs. `hang_up` is what a hang-up tool calls: it returns at
//! once, the model says goodbye, then the session ends. `voice_session_ended`
//! tells why.
//!
//! It runs on the mocks, with delays of a second. A real call would rather take
//! `silence_seconds` of 20 and `max_duration_seconds` of 900.
//!
//! ```sh
//! cargo run --locked --example voice_session_ending
//! ```
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions,
    model::{ChannelId, ParticipantId, RoomId},
    voice::{SessionEndReason, SessionEnding, VoiceSession},
};
use roomkit_ai::{ToolHandler, ToolResult};
use roomkit_realtime::{
    HangUpOptions, MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel,
    RealtimeVoiceChannelOptions, SimulateTranscriptionOptions, StartSessionOptions,
};
use serde_json::json;
use shared::Checks;
use std::{process::ExitCode, sync::Arc, time::Duration};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let provider = Arc::new(MockRealtimeProvider::default());
    let id = ChannelId::new("voice")?;
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::new(MockRealtimeTransport::new()),
        RealtimeVoiceChannelOptions {
            tools: Some(vec![json!({
                "name": "hang_up",
                "description": "End the call once the user says goodbye or needs nothing more.",
                "parameters": {"type": "object", "properties": {}},
            })]),
            session_ending: Some(SessionEnding {
                silence_seconds: Some(Duration::from_secs(1)),
                max_duration_seconds: Some(Duration::from_secs(60)),
                ..SessionEnding::default()
            }),
            ..RealtimeVoiceChannelOptions::default()
        },
    )?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    let (hanging, call) = (channel.clone(), room.clone());
    channel.set_tool_handler(Some(ToolHandler::new(move |_, _| {
        let (channel, room) = (hanging.clone(), call.clone());
        async move {
            for session in channel.get_room_sessions(&room) {
                channel.hang_up(&session, HangUpOptions::default()).await;
            }
            Ok(ToolResult::Text(
                "Say goodbye in a few words. The call ends after that.".into(),
            ))
        }
    })));
    kit.register_channel(channel.clone())?;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let (announce, mut ended) = mpsc::unbounded_channel();
    kit.on("voice_session_ended", move |event| {
        // The example no longer listens once it has both reasons.
        drop(announce.send(event.data.get("reason").cloned()));
        std::future::ready(())
    })?;
    let mut checks = Checks::default();

    let session = start(&channel, &room).await?;
    says(&provider, &session, "Quelle heure est-il ?").await?;
    answers(&provider, &session).await?;
    checks.expect(
        "the user walked away: the silence ended the call",
        ended.recv().await == Some(Some(json!("silence")))
            && session.end_reason() == Some(SessionEndReason::Silence),
    );

    let session = start(&channel, &room).await?;
    says(&provider, &session, "Merci, au revoir.").await?;
    provider
        .simulate_tool_call(&session, "call-1", "hang_up", None)
        .await?;
    answers(&provider, &session).await?;
    checks.expect(
        "the user said goodbye: the model hung up",
        ended.recv().await == Some(Some(json!("hang_up")))
            && session.end_reason() == Some(SessionEndReason::HangUp),
    );

    kit.close().await?;
    Ok(checks.finish())
}

async fn start(
    channel: &RealtimeVoiceChannel,
    room: &RoomId,
) -> Result<Arc<VoiceSession>, ChannelError> {
    channel
        .start_session(
            room.clone(),
            ParticipantId::new("user")?,
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await
}

async fn says(
    provider: &MockRealtimeProvider,
    session: &Arc<VoiceSession>,
    words: &str,
) -> Result<(), ChannelError> {
    provider
        .simulate_transcription(session, words, SimulateTranscriptionOptions::default())
        .await
}

/// Half a second of voice.
async fn answers(
    provider: &MockRealtimeProvider,
    session: &Arc<VoiceSession>,
) -> Result<(), ChannelError> {
    let voice = 4096_i16.to_le_bytes().repeat(12_000);
    provider.simulate_response_start(session).await?;
    provider.simulate_audio(session, voice.into()).await?;
    provider.simulate_response_end(session).await
}
