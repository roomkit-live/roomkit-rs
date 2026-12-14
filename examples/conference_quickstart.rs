//! Admit Alice and observe Bob's arrival and departure without a media bot.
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
    backend.depart(&room.id, &bob).await?;
    let member = kit.store().get_participant(&room.id, &bob).await?;
    checks.expect(
        "Bob left the conference",
        member.is_some_and(|p| p.status == ParticipantStatus::Left),
    );

    kit.close().await?;
    Ok(checks.finish())
}
