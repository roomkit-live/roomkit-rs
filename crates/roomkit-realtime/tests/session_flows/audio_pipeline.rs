//! Realtime capture and playout with the public audio pipeline.
use super::*;
use roomkit::voice::{
    AudioFormat,
    pipeline::{
        AudioPipelineConfig, AudioPipelineContract, EnergyVadProvider, EnergyVadProviderOptions,
    },
};

fn format(sample_rate: u32) -> AudioFormat {
    AudioFormat {
        sample_rate,
        ..Default::default()
    }
}

fn with_rate(output: u32) -> RealtimeVoiceChannelOptions {
    RealtimeVoiceChannelOptions {
        input_sample_rate: 24_000,
        output_sample_rate: 24_000,
        pipeline: Some(AudioPipelineConfig {
            contract: Some(AudioPipelineContract {
                transport_inbound_format: format(24_000),
                internal_format: format(16_000),
                transport_outbound_format: format(output),
            }),
            inbound_dsp_threads: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    }
}

// Python: tests/test_realtime_pipeline_rate.py::test_a_16khz_pipeline_reaches_a_24khz_provider_at_24khz
#[tokio::test]
async fn a_16khz_pipeline_reaches_a_24khz_provider_at_24khz() {
    let (channel, provider, transport) = peers(with_rate(24_000));
    let session = start(&channel, Metadata::new()).await;
    for _ in 0..10 {
        transport
            .simulate_client_audio(&session, pcm([1500; 480]))
            .await
            .unwrap();
    }
    let bytes: usize = provider
        .sent_audio()
        .iter()
        .map(|(_, data)| data.len())
        .sum();
    assert!(bytes.abs_diff(9600) < 960, "received {bytes} bytes");
    channel.close().await;
}

async fn delivered(transport: &MockRealtimeTransport, count: usize) -> Bytes {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some((_, data)) = transport.sent_audio().get(count - 1) {
                return data.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

// Python: tests/test_realtime_pipeline_rate.py::test_a_response_does_not_open_with_the_end_of_the_one_before
#[tokio::test]
async fn a_response_does_not_open_with_the_end_of_the_one_before() {
    for cut in [false, true] {
        let (channel, provider, transport) = peers(with_rate(8000));
        let session = start(&channel, Metadata::new()).await;
        provider.simulate_response_start(&session).await.unwrap();
        provider
            .simulate_audio(&session, pcm([12000; 480]))
            .await
            .unwrap();
        assert!(delivered(&transport, 1).await.iter().any(|b| *b != 0));
        if cut {
            provider.simulate_speech_start(&session).await.unwrap();
            provider.simulate_speech_end(&session).await.unwrap();
        } else {
            provider.simulate_response_end(&session).await.unwrap();
        }
        provider.simulate_response_start(&session).await.unwrap();
        provider
            .simulate_audio(&session, pcm([0; 480]))
            .await
            .unwrap();
        assert_eq!(delivered(&transport, 2).await, pcm([0; 160]));
        channel.close().await;
    }
}

#[tokio::test]
async fn a_local_interruption_cancels_before_trimming_and_leaves_the_next_session_clean() {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            vad: Some(Arc::new(EnergyVadProvider::new(EnergyVadProviderOptions {
                min_speech_duration_ms: 0.0,
                ..Default::default()
            }))),
            ..Default::default()
        }),
        ..Default::default()
    });
    for _ in 0..2 {
        let session = start(&channel, Metadata::new()).await;
        provider.simulate_response_start(&session).await.unwrap();
        let expected = transport.sent_audio().len() + 1;
        provider
            .simulate_audio(&session, pcm([5000; 480]))
            .await
            .unwrap();
        delivered(&transport, expected).await;
        transport
            .simulate_client_audio(&session, pcm([8000; 320]))
            .await
            .unwrap();
        let calls: Vec<_> = provider
            .calls()
            .into_iter()
            .filter(|c| c.args["session_id"] == session.id)
            .map(|c| c.method)
            .collect();
        assert!(
            calls.ends_with(&[
                "interrupt".into(),
                "truncate_audio".into(),
                "send_activity_start".into(),
                "send_audio".into()
            ]),
            "{calls:?}"
        );
        channel.end_session(&session).await;
    }
    assert_eq!(provider.sent_audio().len(), 2);
    channel.close().await;
}

#[tokio::test]
async fn server_vad_trims_without_repeating_the_interrupt() {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions::default());
    let session = start(&channel, Metadata::new()).await;
    provider.simulate_response_start(&session).await.unwrap();
    provider
        .simulate_audio(&session, pcm([5000; 480]))
        .await
        .unwrap();
    delivered(&transport, 1).await;
    provider.simulate_speech_start(&session).await.unwrap();
    let calls: Vec<_> = provider.calls().into_iter().map(|c| c.method).collect();
    assert!(calls.contains(&"truncate_audio".into()), "{calls:?}");
    assert!(
        !calls
            .iter()
            .any(|c| matches!(c.as_str(), "interrupt" | "send_activity_start"))
    );
    channel.close().await;
}

#[derive(Debug)]
struct WrongFormat;

impl roomkit::voice::AudioPostProcessor for WrongFormat {
    fn name(&self) -> &'static str {
        "stereo"
    }
    fn process(
        &self,
        input: &roomkit::voice::AudioFrame,
        _: &str,
    ) -> Result<roomkit::voice::AudioFrame, roomkit::ChannelError> {
        let mut changed = input.clone();
        changed.channels = 2;
        changed.sample_rate = 48_000;
        changed.data = pcm([9; 1920]);
        Ok(changed)
    }
}

#[tokio::test]
async fn a_byte_transport_keeps_the_last_frame_in_its_negotiated_format() {
    let (channel, provider, transport) = peers(RealtimeVoiceChannelOptions {
        pipeline: Some(AudioPipelineConfig {
            postprocessors: vec![Arc::new(WrongFormat)],
            ..Default::default()
        }),
        ..Default::default()
    });
    let session = start(&channel, Metadata::new()).await;
    provider.simulate_response_start(&session).await.unwrap();
    provider
        .simulate_audio(&session, pcm([5000; 480]))
        .await
        .unwrap();
    assert_eq!(delivered(&transport, 1).await, pcm([5000; 480]));
    channel.close().await;
}
