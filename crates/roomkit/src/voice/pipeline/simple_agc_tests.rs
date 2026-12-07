use super::*;
use crate::voice::{AudioFrame, AudioFrameOptions};

fn frame(amp: i16, count: usize, channels: u16) -> Result<AudioFrame, ChannelError> {
    Ok(AudioFrame::new(
        amp.to_le_bytes().repeat(count).into(),
        AudioFrameOptions {
            channels,
            timestamp_ms: Some(37.0),
            ..Default::default()
        },
    )?)
}

#[test]
fn gain_matches_pcm_from_the_python_controller() -> Result<(), ChannelError> {
    let provider = SimpleAgcProvider::new(SimpleAgcProviderOptions {
        config: Some(AgcConfig {
            target_level_dbfs: -12.0,
            max_gain_db: 12.0,
            attack_ms: 40.0,
            release_ms: 80.0,
            ..Default::default()
        }),
    })?;
    let cases = [
        ("alice", 500, 320, 1, 861, 4.721_632_083_448_399),
        ("bob", 500, 640, 2, 861, 4.721_632_083_448_399),
        ("alice", 30000, 320, 1, 32767, 0.766_308_528_440_730_6),
        ("alice", 1, 320, 1, 1, 0.0),
        ("alice", 30000, 320, 1, 24139, -1.888_023_440_019_068_3),
    ];
    for (stream, amplitude, count, channels, expected, db) in cases {
        let input = frame(amplitude, count, channels)?;
        let output = provider.process(&input, stream)?;
        assert_eq!(&output.data[..], i16::to_le_bytes(expected).repeat(count));
        assert_eq!(output.timestamp_ms, input.timestamp_ms);
        let applied = output.metadata["gain_applied_db"]
            .as_f64()
            .ok_or("missing gain")?;
        assert!((applied - db).abs() < 1e-9);
    }
    provider.reset("alice");
    let quiet = frame(500, 320, 1)?;
    assert_eq!(
        provider.process(&quiet, "alice")?.data,
        861i16.to_le_bytes().repeat(320)
    );
    assert_ne!(
        provider.process(&quiet, "bob")?.data,
        861i16.to_le_bytes().repeat(320)
    );
    provider.close();
    assert_eq!(provider.process(&quiet, "alice")?, quiet);
    Ok(())
}

#[test]
fn empty_frames_and_unsupported_samples_remain_intact() -> Result<(), ChannelError> {
    let provider = SimpleAgcProvider::default();
    let empty = provider.process(&frame(0, 0, 1)?, "s")?;
    assert!(empty.data.is_empty());
    assert_eq!(empty.metadata["gain_applied_db"], 0.0);
    let mut other = frame(101, 20, 1)?;
    other.sample_width = 1;
    assert_eq!(provider.process(&other, "s")?, other);
    Ok(())
}

#[test]
fn invalid_gain_settings_are_rejected() {
    for config in [
        AgcConfig {
            target_level_dbfs: f64::NAN,
            ..Default::default()
        },
        AgcConfig {
            max_gain_db: -1.0,
            ..Default::default()
        },
        AgcConfig {
            attack_ms: f64::INFINITY,
            ..Default::default()
        },
        AgcConfig {
            release_ms: -0.1,
            ..Default::default()
        },
        AgcConfig {
            metadata: [("min_gain_db".into(), 2.into())].into_iter().collect(),
            ..Default::default()
        },
        AgcConfig {
            metadata: [("silence_threshold_dbfs".into(), "loud".into())]
                .into_iter()
                .collect(),
            ..Default::default()
        },
    ] {
        assert!(
            SimpleAgcProvider::new(SimpleAgcProviderOptions {
                config: Some(config)
            })
            .is_err()
        );
    }
}
