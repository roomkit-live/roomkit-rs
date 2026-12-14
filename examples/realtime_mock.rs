//! Exchange microphone and speaker PCM on one realtime session using the public mocks.
//!
//! ```sh
//! cargo run --locked --example realtime_mock
//! ```
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions,
    model::{ChannelId, ParticipantId},
    voice::{JoinOptions, VoiceSessionState},
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
};
use shared::Checks;
use std::{process::ExitCode, sync::Arc};

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(MockRealtimeTransport::new());
    let id = ChannelId::new("voice")?;
    let channel = RealtimeVoiceChannel::new(
        id.clone(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions::default(),
    )?;
    kit.register_channel(channel.clone())?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;
    let session = kit
        .join(
            &room.id,
            &id,
            JoinOptions {
                participant_id: Some(ParticipantId::new("listener")?),
                connection: Some(Arc::new(())),
                ..Default::default()
            },
        )
        .await?;

    let mut checks = Checks::default();
    checks.expect(
        "the voice session is active",
        session.state() == VoiceSessionState::Active,
    );
    let microphone = 1200_i16.to_le_bytes().repeat(320);
    transport
        .simulate_client_audio(&session, microphone.clone().into())
        .await?;
    checks.expect(
        "the provider heard the microphone block",
        provider.sent_audio() == [(session.id.clone(), microphone.into())],
    );

    let speaker = (-700_i16).to_le_bytes().repeat(480);
    provider.simulate_response_start(&session).await?;
    provider
        .simulate_audio(&session, speaker.clone().into())
        .await?;
    provider.simulate_response_end(&session).await?;
    channel.drain_media(&session).await;
    checks.expect(
        "the transport played the provider reply",
        transport.sent_audio() == [(session.id.clone(), speaker.into())],
    );

    kit.leave(&session).await?;
    checks.expect(
        "the voice session ended",
        session.state() == VoiceSessionState::Ended,
    );
    kit.close().await?;
    Ok(checks.finish())
}
