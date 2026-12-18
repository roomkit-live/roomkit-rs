//! RFC §12.3.2. The same independent double-talk probe as the Python implementation.
use super::{PlaybackDenoiserProvider, PlaybackDenoiserProviderOptions};
use crate::voice::{AudioFrame, AudioFrameOptions, pipeline::DenoiserProvider};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

#[test]
fn stereo_projection_preserves_a_second_signal() {
    let reference = Arc::new(Mutex::new(None));
    let source = Arc::clone(&reference);
    let provider = PlaybackDenoiserProvider::new(
        move |_, _| source.lock().unwrap().clone(),
        PlaybackDenoiserProviderOptions::default(),
    )
    .unwrap();
    let mut echo = VecDeque::from(vec![0_i16; 960]);
    let mut x = 1_u32;
    for i in 0..55 {
        let mut stereo = Vec::new();
        let mut mic = Vec::new();
        for k in 0..320 {
            for ch in 0..2 {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let v = i16::try_from(x >> 18).unwrap() - 8192;
                stereo.extend_from_slice(&v.to_le_bytes());
                if ch == 0 {
                    echo.push_back(v);
                }
            }
            let speech = if i >= 40 {
                i16::try_from((k * 1237) % 4001).unwrap() - 2000
            } else {
                0
            };
            mic.extend_from_slice(&(echo.pop_front().unwrap() + speech).to_le_bytes());
        }
        *reference.lock().unwrap() = Some(
            AudioFrame::new(
                stereo.into(),
                AudioFrameOptions {
                    channels: 2,
                    ..AudioFrameOptions::default()
                },
            )
            .unwrap(),
        );
        let src = AudioFrame::new(mic.into(), AudioFrameOptions::default()).unwrap();
        let out = provider.process(&src, "desk").unwrap();
        if i == 54 {
            let probes = out
                .data
                .as_chunks::<2>()
                .0
                .iter()
                .step_by(32)
                .map(|s| i16::from_le_bytes(*s));
            for (got, expected) in probes.zip([
                1124, 2907, 2798, 1841, 591, -681, -1524, -2715, -3228, -1998,
            ]) {
                assert!(got.abs_diff(expected) <= 1, "{got} vs {expected}");
            }
        }
    }
}

#[test]
fn invalid_gain_and_unavailable_reference() {
    for gain_db in [-1., 25., f64::NAN] {
        assert!(
            PlaybackDenoiserProvider::new(|_, _| None, PlaybackDenoiserProviderOptions { gain_db })
                .is_err()
        );
    }
    let p = PlaybackDenoiserProvider::new(|_, _| None, PlaybackDenoiserProviderOptions::default())
        .unwrap();
    let input = AudioFrame::new(vec![42; 640].into(), AudioFrameOptions::default()).unwrap();
    for _ in 0..3 {
        assert_eq!(p.process(&input, "a").unwrap().data, vec![0; 640]);
    }
    assert_eq!(p.process(&input, "a").unwrap(), input);
    p.reset("a");
    assert_eq!(p.process(&input, "a").unwrap().data, vec![0; 640]);
    p.close();
    assert_eq!(p.process(&input, "a").unwrap(), input);
}
