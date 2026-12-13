//! The device, not the model, supplies the playback reference and cursor.
use super::*;
use roomkit::voice::{
    AecProvider, AudioFrame, AudioFrameOptions, AudioPlayedCallback, VoiceAudio, VoiceBackend,
    pipeline::AudioPipelineConfig,
};
use std::sync::{Mutex, OnceLock, atomic::AtomicBool};

#[derive(Default)]
struct Device(OnceLock<AudioPlayedCallback>);

impl VoiceBackend for Device {
    fn name(&self) -> &'static str {
        "device"
    }
    fn supports_playback_callback(&self) -> bool {
        true
    }
    fn on_audio_played(&self, callback: AudioPlayedCallback) -> Option<Box<dyn FnOnce() + Send>> {
        assert!(self.0.set(callback).is_ok());
        None
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Default, Debug)]
struct Filter {
    rates: Mutex<Vec<u32>>,
    active: AtomicBool,
}

impl AecProvider for Filter {
    fn name(&self) -> &'static str {
        "filter"
    }
    fn process(&self, frame: AudioFrame, _: &str) -> AudioFrame {
        frame
    }
    fn feed_reference(&self, frame: &AudioFrame, _: &str) {
        self.rates.lock().unwrap().push(frame.sample_rate);
    }
    fn set_active(&self, active: bool) {
        self.active.store(active, Ordering::SeqCst);
    }
}

fn output() -> AudioFrame {
    AudioFrame::new(
        pcm([200; 480]),
        AudioFrameOptions {
            sample_rate: 24_000,
            ..Default::default()
        },
    )
    .unwrap()
}

fn connected(
    pipeline: Option<AudioPipelineConfig>,
) -> (RealtimeVoiceChannel, Arc<MockRealtimeProvider>, Arc<Device>) {
    let provider = Arc::new(MockRealtimeProvider::default());
    let device = Arc::new(Device::default());
    let channel = RealtimeVoiceChannel::new(
        ChannelId::new("rt").unwrap(),
        Arc::<MockRealtimeProvider>::clone(&provider),
        Arc::<Device>::clone(&device),
        RealtimeVoiceChannelOptions {
            pipeline,
            ..Default::default()
        },
    )
    .unwrap();
    (channel, provider, device)
}

// Python: tests/test_voice_channel_aec.py::TestSetupPipelineFeedsAEC::test_a_reference_that_goes_on_keeps_the_pipeline_aec_active
// Python: tests/test_voice_channel_aec.py::TestPlaybackReferencePausesWithCapture::test_playback_ended_still_deactivates_during_pause
#[tokio::test]
async fn the_last_reference_uses_the_microphone_rate_even_before_first_capture() {
    let filter = Arc::new(Filter::default());
    let (channel, provider, device) = connected(Some(AudioPipelineConfig {
        aec: Some(Arc::<Filter>::clone(&filter)),
        ..Default::default()
    }));
    let session = start(&channel, Metadata::new()).await;
    provider.simulate_response_start(&session).await.unwrap();
    let played = device.0.get().unwrap();
    let mut frame = output();
    frame.metadata.insert("playback_ended".into(), true.into());
    frame
        .metadata
        .insert("reference_continues".into(), true.into());
    played(Arc::clone(&session), &frame);
    assert_eq!(*filter.rates.lock().unwrap(), [16_000]);
    assert!(filter.active.load(Ordering::SeqCst));
    frame.metadata.insert("capture_paused".into(), true.into());
    frame.metadata.shift_remove("reference_continues");
    played(Arc::clone(&session), &frame);
    assert_eq!(*filter.rates.lock().unwrap(), [16_000]);
    assert!(!filter.active.load(Ordering::SeqCst));
    channel.close().await;
}

#[tokio::test(start_paused = true)]
async fn server_vad_uses_the_device_cursor_without_a_pipeline() {
    let (channel, provider, device) = connected(None);
    let session = start(&channel, Metadata::new()).await;
    provider.simulate_response_start(&session).await.unwrap();
    provider
        .simulate_audio(&session, pcm([200; 480]))
        .await
        .unwrap();
    let mut frame = output();
    frame.metadata.insert("played_bytes".into(), 480.into());
    frame.metadata.insert("playback_buffer_ms".into(), 3.into());
    device.0.get().unwrap()(Arc::clone(&session), &frame);
    provider.simulate_speech_start(&session).await.unwrap();
    let call = provider
        .calls()
        .into_iter()
        .find(|c| c.method == "truncate_audio")
        .unwrap();
    assert_eq!(call.args["audio_end_ms"], 7);
    channel.close().await;
}
