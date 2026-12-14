//! Feed a red pixel through a channel and inspect it after processing.
//! Run with `cargo run --locked --example video_pipeline`.
#![expect(
    clippy::print_stdout,
    reason = "an example prints the transformed pixel"
)]
#[path = "video_pipeline/camera.rs"]
mod camera;
use camera::Camera;
use roomkit::{
    AttachChannelOptions, ChannelError, CreateRoomOptions, VideoChannel, VideoChannelOptions,
    model::{ChannelId, ParticipantId},
    video::{VideoFrame, VideoJoinOptions, VideoPipelineConfig, VideoTransformProvider},
};
use std::{
    process::ExitCode,
    sync::{Arc, OnceLock},
};

struct SwapRedBlue;
impl VideoTransformProvider for SwapRedBlue {
    fn name(&self) -> &'static str {
        "swap-red-blue"
    }
    fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        let mut output = frame.clone();
        if frame.codec == "raw_rgb24" {
            let mut pixels = frame.data.to_vec();
            for rgb in pixels.as_chunks_mut::<3>().0 {
                rgb.swap(0, 2);
            }
            output.data = pixels.into();
        }
        Ok(output)
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let kit = shared::kit();
    let camera = Arc::new(Camera::default());
    let id = ChannelId::new("camera")?;
    let pipeline = VideoPipelineConfig {
        transforms: vec![Arc::new(SwapRedBlue)],
        ..Default::default()
    };
    let channel = VideoChannel::new(
        id.clone(),
        Arc::<Camera>::clone(&camera),
        VideoChannelOptions {
            pipeline: Some(pipeline),
            ..Default::default()
        },
    );

    let pixel = Arc::new(OnceLock::new());
    let observed = Arc::clone(&pixel);
    channel.add_media_tap(Arc::new(move |source, frame| {
        println!(
            "{} sent RGB {:?}",
            source.participant_id,
            frame.data.as_ref()
        );
        drop(observed.set(frame.data));
    }));
    kit.register_channel(channel)?;
    let room = kit.create_room(CreateRoomOptions::default()).await?;
    kit.attach_channel(&room.id, &id, AttachChannelOptions::default())
        .await?;
    let session = kit
        .join(
            &room.id,
            &id,
            VideoJoinOptions {
                participant_id: Some(ParticipantId::new("alice")?),
                ..Default::default()
            },
        )
        .await?;
    camera.send_pixel(&session, [255, 0, 0])?;
    kit.leave(&session).await?;
    kit.close().await?;
    let mut checks = shared::Checks::default();
    checks.expect(
        "the media tap received the transformed pixel",
        pixel.get().is_some_and(|data| data.as_ref() == [0, 0, 255]),
    );
    Ok(checks.finish())
}
