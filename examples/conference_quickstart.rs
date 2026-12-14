//! Admit Alice and Bob, then add a shared speech model to the live meeting.
//! Run with `cargo run --locked --example conference_quickstart`.
#[path = "conference_quickstart/service.rs"]
mod service;

use roomkit::{
    AttachChannelOptions, ChannelError, ConferenceChannel, ConferenceChannelOptions,
    ConversationStore, CreateRoomOptions, EnsureParticipantOptions,
    conference::MintAccessOptions,
    framework_aware,
    model::{ChannelId, ParticipantId, ParticipantStatus},
};
use roomkit::{conference::PlugRealtimeOptions, model::RoomId};
use roomkit_realtime::{
    ConferenceRealtimeConfig, MockRealtimeProvider, MockRealtimeProviderOptions,
};
use shared::Checks;
use std::{process::ExitCode, sync::Arc};

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let backend = Arc::new(service::Offline::default());
    let id = ChannelId::new("call")?;
    let channel = ConferenceChannel::new(
        id.clone(),
        Arc::<service::Offline>::clone(&backend),
        ConferenceChannelOptions::default(),
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;

    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;

    // Admit an existing room member. Return the credential privately to that client.
    let alice = ParticipantId::new("alice")?;
    kit.ensure_participant(&room.id, &id, &alice, EnsureParticipantOptions::default())
        .await?;
    let access = channel
        .mint_access(&room.id, &alice, MintAccessOptions::default())
        .await?;
    let mut checks = Checks::default();
    checks.expect("Alice received a credential", !access.token.is_empty());

    // Remote clients connect to the service, which reports presence to RoomKit.
    let bob = ParticipantId::new("bob")?;
    backend.arrive(&room.id, &bob).await?;
    let member = kit.store().get_participant(&room.id, &bob).await?;
    checks.expect(
        "Bob joined the conference",
        member.is_some_and(|p| p.status == ParticipantStatus::Active),
    );
    shared_model(&channel, &backend, &room.id, [&alice, &bob], &mut checks).await?;
    backend.depart(&room.id, &bob).await?;
    let member = kit.store().get_participant(&room.id, &bob).await?;
    checks.expect(
        "Bob left the conference",
        member.is_some_and(|p| p.status == ParticipantStatus::Left),
    );

    kit.close().await?;
    Ok(checks.finish())
}
async fn shared_model(
    channel: &ConferenceChannel,
    service: &service::Offline,
    room: &RoomId,
    people: [&ParticipantId; 2],
    checks: &mut Checks,
) -> Result<(), ChannelError> {
    let provider = Arc::new(MockRealtimeProvider::new(
        MockRealtimeProviderOptions::default(),
    ));
    let model = ConferenceRealtimeConfig::new(Arc::<MockRealtimeProvider>::clone(&provider));
    channel
        .plug_realtime(Arc::new(model), PlugRealtimeOptions::default())
        .await?;

    for person in people {
        service.microphone(room, person).await?;
    }
    // The offline fixture waits for the input lanes before simulating a reply.
    for lane in channel.active_lanes().into_values() {
        lane.drain().await;
    }
    roomkit::testing::drain_conference_mix(channel).await;
    let sessions = channel.get_room_sessions(room);
    checks.expect(
        "Both microphones feed one model",
        channel.active_lanes().len() == 2
            && sessions.len() == 1
            && !provider.sent_audio().is_empty(),
    );

    let session = sessions.first().ok_or("no model session")?;
    provider.simulate_response_start(session).await?;
    provider
        .simulate_audio(session, vec![2; 960].into())
        .await?;
    provider.simulate_response_end(session).await?;
    channel
        .wait_idle(room, &roomkit::voice::WaitIdleOptions::default())
        .await?;
    checks.expect(
        "The service received the bot reply",
        service.output.load(std::sync::atomic::Ordering::Acquire) == 960,
    );
    channel.unplug_realtime().await;
    Ok(())
}
