//! One bounded FIFO per source and listener, in the listener's format.
use super::{AudioFrame, ChannelError, MixerProvider};
use std::collections::{HashMap, VecDeque};

pub(super) const WINDOW_MS: u64 = 20;
pub(super) const IDLE_WINDOWS: u32 = 250;

#[derive(Default)]
pub(super) struct Windows(HashMap<(String, String), Leg>);
struct Leg {
    format: AudioFrame,
    pending: VecDeque<u8>,
    size: usize,
    backlogged: u32,
}
impl Windows {
    pub(super) fn remove(&mut self, id: &str) {
        self.0
            .retain(|(source, target), _| source != id && target != id);
    }
    pub(super) fn hold(&mut self, source: &str, target: &str, mut frame: AudioFrame) {
        let key = (source.to_owned(), target.to_owned());
        let size = usize::try_from(frame.sample_rate / 50)
            .unwrap_or_default()
            .saturating_mul(usize::from(frame.channels))
            .saturating_mul(usize::from(frame.sample_width));
        if size == 0 {
            return;
        }
        let data = std::mem::take(&mut frame.data);
        if self.0.get(&key).is_some_and(|leg| {
            leg.format.sample_rate != frame.sample_rate
                || leg.format.sample_width != frame.sample_width
                || leg.format.channels != frame.channels
        }) {
            self.0.remove(&key);
        }
        let leg = self.0.entry(key).or_insert_with(|| Leg {
            format: frame,
            pending: VecDeque::new(),
            size,
            backlogged: 0,
        });
        leg.pending.extend(data.iter().copied());
        let excess = leg
            .pending
            .len()
            .saturating_sub(size.saturating_mul(5).max(data.len()));
        leg.pending.drain(..excess);
    }
    pub(super) fn take(&mut self) -> HashMap<String, Vec<AudioFrame>> {
        let mut jobs: HashMap<String, Vec<AudioFrame>> = HashMap::new();
        for ((_, target), leg) in &mut self.0 {
            if let Some(frame) = leg.take() {
                jobs.entry(target.clone()).or_default().push(frame);
            }
        }
        jobs
    }
}
impl Leg {
    fn take(&mut self) -> Option<AudioFrame> {
        let n = self.pending.len().min(self.size);
        if n == 0 {
            return None;
        }
        let data = self.pending.drain(..n).collect::<Vec<_>>().into();
        if self.pending.len() <= self.size {
            self.backlogged = 0;
        } else {
            self.backlogged += 1;
            if self.backlogged >= 25 {
                self.pending.drain(..self.pending.len() - self.size);
                self.backlogged = 0;
            }
        }
        Some(AudioFrame {
            data,
            ..self.format.clone()
        })
    }
}

pub(super) fn window(
    mixer: Option<&dyn MixerProvider>,
    mut frames: Vec<AudioFrame>,
) -> Result<Option<AudioFrame>, ChannelError> {
    let output = if frames.len() == 1 {
        frames.remove(0)
    } else {
        let size = frames
            .iter()
            .map(|f| f.data.len())
            .max()
            .unwrap_or_default();
        for frame in &mut frames {
            if frame.data.len() != size {
                let mut data = frame.data.to_vec();
                data.resize(size, 0);
                frame.data = data.into();
            }
        }
        match mixer {
            Some(provider) => provider.mix(&frames)?,
            None => pcm_mix(&frames)?,
        }
    };
    Ok(output.data.iter().any(|b| *b != 0).then_some(output))
}

fn pcm_mix(frames: &[AudioFrame]) -> Result<AudioFrame, ChannelError> {
    let first = frames.first().ok_or("empty audio mix")?;
    if frames.iter().any(|f| {
        f.sample_width != 2
            || f.channels != first.channels
            || f.sample_rate != first.sample_rate
            || !f.data.len().is_multiple_of(2)
    }) {
        return Err("bridge mixer requires PCM16 in one format".into());
    }
    let mut samples = vec![0_i64; first.data.len() / 2];
    for frame in frames {
        for (sum, pair) in samples.iter_mut().zip(frame.data.as_chunks::<2>().0) {
            *sum += i64::from(i16::from_le_bytes(*pair));
        }
    }
    let divisor = if frames.len() > 2 {
        i64::try_from(frames.len())?
    } else {
        1
    };
    let mut data = Vec::with_capacity(first.data.len());
    for sum in samples {
        let sample = sum.div_euclid(divisor).clamp(-32768, 32767);
        data.extend_from_slice(&i16::try_from(sample)?.to_le_bytes());
    }
    Ok(AudioFrame {
        data: data.into(),
        ..first.clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(samples: &[i16]) -> AudioFrame {
        let bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        AudioFrame::new(bytes.into(), crate::voice::AudioFrameOptions::default()).unwrap()
    }

    #[test]
    fn two_inputs_clip_and_a_short_window_is_padded() {
        let result = window(
            None,
            vec![frame(&[30_000, -30_000, 9]), frame(&[5_000, -5_000])],
        )
        .unwrap()
        .unwrap();
        assert_eq!(result.data, frame(&[i16::MAX, i16::MIN, 9]).data);
    }

    #[test]
    fn three_inputs_average_towards_negative_infinity_and_silence_is_not_written() {
        let mixed = window(None, vec![frame(&[-5, 6]), frame(&[2, 5]), frame(&[-1, 6])])
            .unwrap()
            .unwrap();
        assert_eq!(mixed.data, frame(&[-2, 5]).data);
        assert!(
            window(None, vec![frame(&[1]), frame(&[-1])])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_departure_discards_both_legs_without_touching_other_listeners() {
        let mut windows = Windows::default();
        for (src, dst) in [("a", "b"), ("b", "a"), ("a", "c")] {
            windows.hold(src, dst, frame(&[1; 321]));
        }
        let first = windows.take();
        assert_eq!(first["c"][0].data.len(), 640);
        windows.remove("b");
        let second = windows.take();
        assert_eq!(second.len(), 1);
        assert_eq!(second["c"][0].data, frame(&[1]).data);
        assert!(windows.take().is_empty());
    }
}
