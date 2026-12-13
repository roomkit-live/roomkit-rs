//! Replay a marked utterance into a realtime audio pipeline without a device or key.
//!
//! Run with `cargo run --locked --example realtime_capture`.
use roomkit::{
    ChannelError,
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioCaptureSource, CaptureOptions, CaptureSubscribeOptions, FeedBlocksOptions,
        MockCaptureSource,
        pipeline::{AudioPipelineConfig, EnergyVadProvider},
    },
};
use roomkit_realtime::{
    MockRealtimeProvider, MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
    StartSessionOptions,
};
use shared::Checks;
use std::{process::ExitCode, sync::Arc};

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let mic = MockCaptureSource::new(CaptureOptions {
        backlog_seconds: 4.0,
        ..Default::default()
    })?;
    mic.start()?;
    mic.feed_blocks(1, FeedBlocksOptions::default())?;
    let mark = mic.mark();
    let mut expected = mic.feed_blocks(160, FeedBlocksOptions { fill: 1 })?;

    let provider = Arc::new(MockRealtimeProvider::default());
    let transport = Arc::new(MockRealtimeTransport::new());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("voice")?,
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<MockRealtimeTransport>::clone(&transport),
        RealtimeVoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                vad: Some(Arc::new(EnergyVadProvider::default())),
                inbound_dsp_threads: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    let session = channel
        .start_session(
            RoomId::new("room")?,
            ParticipantId::new("caller")?,
            Arc::new(()),
            StartSessionOptions::default(),
        )
        .await?;

    // The synchronous capture callback only queues PCM. This finite mock feed
    // fits the queue, including the live frame following the replay.
    let (send, mut frames) = tokio::sync::mpsc::channel(161);
    let subscription = mic.subscribe(
        Arc::new(move |frame| {
            drop(send.try_send(frame.data.clone()));
        }),
        CaptureSubscribeOptions {
            since: Some(mark),
            ..Default::default()
        },
    )?;
    expected.extend(mic.feed_blocks(1, FeedBlocksOptions { fill: 200 })?);
    subscription.unsubscribe();
    mic.close();
    while let Ok(frame) = frames.try_recv() {
        transport.simulate_client_audio(&session, frame).await?;
    }

    let mut checks = Checks::default();
    checks.expect(
        "the entire marked utterance was available",
        !subscription.truncated && subscription.replayed_bytes == 160 * mic.block_bytes(),
    );
    checks.expect(
        "the pipeline forwarded 160 replayed frames and one live frame in order",
        provider
            .sent_audio()
            .into_iter()
            .map(|(_, audio)| audio)
            .eq(expected),
    );
    checks.expect(
        "the local VAD signaled speech to the model",
        provider
            .calls()
            .iter()
            .any(|call| call.method == "send_activity_start"),
    );
    channel.close().await;
    Ok(checks.finish())
}
