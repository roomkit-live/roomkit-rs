use super::*;
use crate::voice::AudioFrameOptions;
use bytes::Bytes;

fn frame(samples: &[i16], rate: u32, channels: u16) -> AudioFrame {
    AudioFrame::new(
        samples.iter().flat_map(|x| x.to_le_bytes()).collect(),
        AudioFrameOptions {
            sample_rate: rate,
            channels,
            timestamp_ms: Some(40.0),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn stereo_downmix_preserves_time_and_scales_signed_widths() {
    let mut original = frame(
        &[i16::MAX, i16::MAX, i16::MIN, i16::MIN, -64, 64],
        16_000,
        2,
    );
    original.metadata.insert("take".into(), 3.into());
    let output = SincResamplerProvider::default()
        .resample(&original, 16_000, 1, 1, "mic")
        .unwrap();
    assert_eq!(output.data, Bytes::from_static(&[127, 129, 0]));
    assert_eq!(output.timestamp_ms, Some(40.0));
    assert_eq!(output.metadata, original.metadata);
    assert_eq!(output.sample_width, 1);
}

#[test]
fn a_silent_stream_keeps_its_own_history_and_tail() {
    let converter = SincResamplerProvider::default();
    let impulse = frame(&[12_000; 32], 8_000, 1);
    let silent = frame(&[0; 32], 8_000, 1);
    let voice = converter.resample(&impulse, 16_000, 1, 2, "voice").unwrap();
    assert!(voice.data.iter().any(|&byte| byte != 0));
    let other = converter
        .resample(&silent, 16_000, 1, 2, "silence")
        .unwrap();
    assert!(other.data.iter().all(|&byte| byte == 0));
    converter.reset(Some("silence"));
    assert!(converter.flush(16_000, 1, 2, "silence").unwrap().is_none());
    let tail = converter.flush(16_000, 1, 2, "voice").unwrap().unwrap();
    assert!(tail.data.iter().any(|&byte| byte != 0));
    assert!(converter.flush(16_000, 1, 2, "voice").unwrap().is_none());
}

#[test]
fn standalone_converter_keeps_all_four_samples_in_every_pcm_width() {
    let converter = SincResamplerProvider::default();
    let input = frame(&[i16::MAX, 0, i16::MAX, 0], 16_000, 1);
    for (width, maximum) in [
        (1, i8::MAX.to_le_bytes().to_vec()),
        (2, i16::MAX.to_le_bytes().to_vec()),
        (4, i32::MAX.to_le_bytes().to_vec()),
    ] {
        let out = converter.resample(&input, 16_000, 1, width, "s").unwrap();
        assert_eq!(out.sample_width, width);
        let expected = [maximum, vec![0; usize::from(width)]].concat().repeat(2);
        assert_eq!(out.data.as_ref(), expected);
    }
}

#[test]
fn changing_output_width_drains_the_same_stream() {
    for (first, last) in [(2, 4), (4, 2)] {
        let convert = |width| {
            let converter = SincResamplerProvider::default();
            converter
                .resample(&frame(&[8_000; 320], 16_000, 1), 8_000, 1, width, "capture")
                .unwrap();
            assert!(converter.flush(8_000, 1, 3, "capture").is_err());
            let tail = converter.flush(8_000, 1, last, "capture").unwrap().unwrap();
            assert_eq!(tail.data.len(), 17 * usize::from(last));
            assert!(tail.data.iter().any(|&byte| byte != 0));
            assert!(
                converter
                    .flush(8_000, 1, last, "capture")
                    .unwrap()
                    .is_none()
            );
            tail.data
        };
        assert_eq!(convert(first), convert(last));
    }
}
