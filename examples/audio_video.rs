//! One attached channel, one call per participant and an optional video track.
//! Run with `cargo run --locked --example audio_video`. No devices required.
#![expect(clippy::print_stdout, reason = "show which participant sent video")]
#[path = "audio_video/calls.rs"]
mod calls;
use calls::Calls;
use roomkit::{
    AttachChannelOptions, AudioVideoChannel, AudioVideoChannelOptions, ChannelError,
    CreateRoomOptions, framework_aware,
    model::{ChannelId, ParticipantId},
    video::AudioVideoBackend,
    voice::JoinOptions,
};
use std::{
    process::ExitCode,
    sync::{Arc, OnceLock},
};

fn participant(name: &str) -> Result<JoinOptions, ChannelError> {
    Ok(JoinOptions {
        participant_id: Some(ParticipantId::new(name)?),
        ..Default::default()
    })
}

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let calls = Calls::new();
    let id = ChannelId::new("phone")?;
    let channel = AudioVideoChannel::new(
        id.clone(),
        Arc::<Calls>::clone(&calls),
        AudioVideoChannelOptions::default(),
    )?;
    let sender = Arc::new(OnceLock::new());
    let observed = Arc::clone(&sender);
    channel.add_video_media_tap(Arc::new(move |session, frame| {
        println!(
            "{} sent {}x{} video",
            session.participant_id, frame.width, frame.height
        );
        drop(observed.set(session.participant_id.clone()));
    }));
    kit.register_channel(framework_aware(channel))?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;

    // In this transport Alice negotiated video and Bob joined with audio only.
    let alice = kit.join(&room.id, &id, participant("alice")?).await?;
    let bob = kit.join(&room.id, &id, participant("bob")?).await?;
    calls.send_pixel(&alice)?;
    let mut checks = shared::Checks::default();
    checks.expect(
        "the tap saw Alice",
        sender.get() == Some(&alice.participant_id),
    );
    checks.expect(
        "Bob has no video track",
        calls.video().get_session(&bob.id).is_none(),
    );
    kit.leave(&alice).await?;
    checks.expect(
        "leaving ends both tracks",
        calls.video().list_sessions(&room.id).is_empty(),
    );
    kit.leave(&bob).await?;
    kit.close().await?;
    Ok(checks.finish())
}
