//! Inspect a screen in an offline meeting. The description is scripted.
//! Run with `cargo run --locked --example conference_vision`.
use roomkit::{
    AttachChannelOptions, ChannelError, ConferenceChannel, ConferenceChannelOptions,
    CreateRoomOptions, TrackKind,
    conference::{
        MockConferenceBackend, SimulateParticipantJoinedOptions, SimulateTrackPublishedOptions,
    },
    framework_aware,
    model::{ChannelId, ParticipantId},
    video::{VideoFrame, VideoFrameOptions},
};
use roomkit_ai::vision::{MockVisionProvider, MockVisionProviderOptions};
use shared::Checks;
use std::{process::ExitCode, sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let backend = Arc::new(MockConferenceBackend::default());
    let id = ChannelId::new("meeting")?;
    let channel = ConferenceChannel::new(
        id.clone(),
        Arc::<MockConferenceBackend>::clone(&backend),
        ConferenceChannelOptions {
            vision_kinds: Some(vec![TrackKind::ScreenShare]),
            ..Default::default()
        },
    )?;
    kit.register_channel(framework_aware(channel.clone()))?;
    let room = kit.create_room(CreateRoomOptions::default()).await?.id;
    kit.attach_channel(&room, &id, AttachChannelOptions::default())
        .await?;
    let alice = ParticipantId::new("alice")?;
    backend
        .simulate_participant_joined(&room, &alice, SimulateParticipantJoinedOptions::default())
        .await;
    let screen = backend
        .simulate_track_published(
            &room,
            &alice,
            SimulateTrackPublishedOptions {
                kind: TrackKind::ScreenShare,
                ..Default::default()
            },
        )
        .await?;
    let mut checks = Checks::default();
    checks.expect(
        "No screen subscription before vision starts",
        !backend.subscriptions().contains(&screen.id),
    );
    let (tx, mut results) = tokio::sync::mpsc::unbounded_channel();
    kit.on("video_vision_result", move |event| {
        drop(tx.send(event.data));
        async {}
    })?;
    let vision = MockVisionProvider::new(MockVisionProviderOptions {
        descriptions: Some(vec!["A diagram of the water cycle.".into()]),
        labels: Some(vec![vec!["diagram".into()]]),
        ..Default::default()
    });
    channel.plug_vision(Arc::new(vision)).await?;
    let frame = VideoFrame::new(
        vec![0; 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            ..Default::default()
        },
    )?;
    checks.expect(
        "The existing screen now delivers frames",
        backend.simulate_video(&screen, &frame).await,
    );
    let result = tokio::time::timeout(Duration::from_secs(3), results.recv())
        .await?
        .ok_or("missing vision event")?;
    let field = |key: &str| result.get(key).and_then(|value| value.as_str());
    checks.expect(
        "The water cycle diagram belongs to Alice's shared screen",
        field("participant_id") == Some("alice")
            && field("track_id") == Some(screen.id.as_str())
            && field("description") == Some("A diagram of the water cycle."),
    );
    channel.unplug_vision().await;
    checks.expect(
        "Removing vision releases the screen",
        !backend.subscriptions().contains(&screen.id),
    );
    kit.close().await?;
    Ok(checks.finish())
}
