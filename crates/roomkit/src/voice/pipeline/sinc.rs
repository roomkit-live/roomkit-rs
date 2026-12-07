//! Streaming mono PCM16 conversion used on each side of a realtime session.
//! The phase table and delay follow Python's Kaiser-windowed sinc resampler.
use bytes::Bytes;
use std::f64::consts::PI;

#[derive(Debug)]
struct Kernel {
    up: i64,
    down: i64,
    half: i64,
    delay: i64,
    rows: Vec<Vec<f64>>,
}

fn gcd(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn bessel(x: f64) -> f64 {
    let (mut term, mut total, mut k) = (1.0, 1.0, 1.0);
    while term > total * 1e-17 {
        term *= (x / (2.0 * k)).powi(2);
        total += term;
        k += 1.0;
    }
    total
}

impl Kernel {
    #[expect(
        clippy::cast_precision_loss,
        reason = "phase indices and tap offsets fit within the 65536-entry table"
    )]
    fn build(src: u32, dst: u32, taps: u32) -> Option<Self> {
        let g = gcd(src, dst);
        let (up, down) = (i64::from(dst / g), i64::from(src / g));
        let ratio = f64::from(src.min(dst)) / f64::from(src);
        let reach = f64::from(taps) / ratio;
        let half = (i64::from(taps) * i64::from(src)) / i64::from(src.min(dst)) + 1;
        if half * 2 > 1024 || up * half * 2 > 65_536 {
            return None;
        }
        let denominator = bessel(6.0);
        let rows = (0..up)
            .map(|phase| {
                let mut weights: Vec<_> = (0..2 * half)
                    .map(|k| {
                        let t = phase as f64 / up as f64 + (half - 1 - k) as f64;
                        if t.abs() >= reach {
                            return 0.0;
                        }
                        let x = PI * 0.88 * ratio * t;
                        let sinc = if x == 0.0 { 1.0 } else { x.sin() / x };
                        sinc * bessel(6.0 * (1.0 - (t / reach).powi(2)).sqrt()) / denominator
                    })
                    .collect();
                let total: f64 = weights.iter().sum();
                for w in &mut weights {
                    *w /= total;
                }
                weights
            })
            .collect();
        Some(Self {
            up,
            down,
            half,
            delay: (half * up + down - 1) / down,
            rows,
        })
    }
}

#[derive(Debug)]
struct Stream {
    kernel: Kernel,
    history: Vec<f64>,
    start: i64,
    taken: i64,
    given: i64,
}

// A block holds at most 4096 inputs. Kernel design bounds the rate ratio and
// table size; rebasing after every block bounds the signed filter indices.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::indexing_slicing,
    reason = "bounded nonnegative offsets into the history and phase table; float to PCM saturates"
)]
impl Stream {
    fn new(kernel: Kernel) -> Self {
        let start = (-kernel.delay).div_euclid(kernel.up) * kernel.down - kernel.half + 1;
        Self {
            kernel,
            history: vec![0.0; (-start) as usize],
            start,
            taken: 0,
            given: 0,
        }
    }
    fn push(&mut self, input: impl Iterator<Item = f64>) -> Vec<f64> {
        let k = &self.kernel;
        let before = self.history.len();
        self.history.extend(input);
        self.taken += (self.history.len() - before) as i64;
        let end = self.taken * k.up / k.down;
        let mut output = Vec::with_capacity((end - self.given) as usize);
        for m in self.given - k.delay..end - k.delay {
            let pos = m * k.down;
            let base = (pos.div_euclid(k.up) - k.half + 1 - self.start) as usize;
            let row = &k.rows[pos.rem_euclid(k.up) as usize];
            let sample: f64 = row
                .iter()
                .zip(&self.history[base..])
                .map(|(w, value)| w * value)
                .sum();
            output.push(sample);
        }
        // Rebase at a cycle boundary so counters stay small on long-running calls.
        let cycles = (end - k.delay).div_euclid(k.up);
        let start = cycles * k.down - k.half + 1;
        self.history.drain(..(start - self.start) as usize);
        self.start = start - cycles * k.down;
        self.taken -= cycles * k.down;
        self.given = end - cycles * k.up;
        output
    }
    fn flush(mut self) -> Vec<f64> {
        let k = &self.kernel;
        let owed = (self.taken * k.up + k.down - 1) / k.down - self.given + k.delay;
        let zeros = ((self.given + owed) * k.down + k.up - 1) / k.up - self.taken;
        let mut data = self.push(std::iter::repeat_n(0.0, zeros as usize));
        data.truncate(owed as usize);
        data
    }
}

/// A single direction of one mono PCM16 stream.
#[derive(Debug)]
pub struct PcmRateConverter {
    src: u32,
    dst: u32,
    stream: Option<Stream>,
    linear: bool,
    taps: u32,
}

impl PcmRateConverter {
    /// Create a converter for negotiated, validated audio rates.
    ///
    /// # Errors
    /// Rejects rates outside the range a voice frame supports.
    pub fn new(src: u32, dst: u32) -> Result<Self, crate::ChannelError> {
        Self::with_taps(src, dst, 16)
    }

    pub(super) fn with_taps(src: u32, dst: u32, taps: u32) -> Result<Self, crate::ChannelError> {
        if !(1..=192_000).contains(&src) || !(1..=192_000).contains(&dst) {
            return Err("voice sample rate must be between 1 and 192_000 Hz".into());
        }
        Ok(Self {
            src,
            dst,
            stream: None,
            linear: false,
            taps,
        })
    }
    /// Convert the next complete block of little-endian samples.
    ///
    /// # Errors
    /// A resampled PCM16 block must contain whole samples.
    pub fn push(&mut self, input: Bytes) -> Result<Bytes, crate::ChannelError> {
        if self.src == self.dst || input.is_empty() {
            return Ok(input);
        }
        if !input.len().is_multiple_of(2) {
            return Err("partial PCM16 sample".into());
        }
        let (pairs, _) = input.as_chunks::<2>();
        if let Some(stream) = self.filter() {
            let mut data = Vec::new();
            for block in pairs.chunks(4096) {
                let output = stream.push(block.iter().map(|p| f64::from(i16::from_le_bytes(*p))));
                data.extend_from_slice(&pcm16(output));
            }
            return Ok(data.into());
        }
        let samples: Vec<_> = pairs
            .iter()
            .map(|p| f64::from(i16::from_le_bytes(*p)))
            .collect();
        Ok(pcm16(linear(&samples, self.src, self.dst)?))
    }

    pub(super) fn convert_samples(
        &mut self,
        samples: &[f64],
    ) -> Result<Vec<f64>, crate::ChannelError> {
        if self.src == self.dst || samples.is_empty() {
            return Ok(samples.to_vec());
        }
        if let Some(stream) = self.filter() {
            let mut output = Vec::new();
            for block in samples.chunks(4096) {
                output.extend(stream.push(block.iter().copied()));
            }
            return Ok(output);
        }
        linear(samples, self.src, self.dst)
    }

    fn filter(&mut self) -> Option<&mut Stream> {
        if self.stream.is_none() && !self.linear {
            self.stream = Kernel::build(self.src, self.dst, self.taps).map(Stream::new);
            self.linear = self.stream.is_none();
        }
        self.stream.as_mut()
    }

    pub(super) fn flush_samples(&mut self) -> Vec<f64> {
        self.stream.take().map_or_else(Vec::new, Stream::flush)
    }

    /// Emit the delayed tail and reset the stream for the next response.
    pub fn flush(&mut self) -> Bytes {
        pcm16(self.flush_samples())
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "conversion to PCM rounds and saturates"
)]
fn pcm16(samples: Vec<f64>) -> Bytes {
    samples
        .into_iter()
        .flat_map(|sample| (sample.round_ties_even() as i16).to_le_bytes())
        .collect()
}

// The Python fallback for a table that exceeds the tap or phase budget.
fn linear(samples: &[f64], src: u32, dst: u32) -> Result<Vec<f64>, crate::ChannelError> {
    // Integer sample positions avoid rounding the right-hand index beyond the last input.
    let length = u32::try_from(samples.len())?;
    let count = usize::try_from(u64::from(length) * u64::from(dst) / u64::from(src))?;
    let mut data = Vec::new();
    data.try_reserve_exact(count)?;
    let denominator = u64::try_from(count.saturating_sub(1).max(1))?;
    for i in 0..count {
        let position = u128::try_from(i)? * u128::from(length.saturating_sub(1));
        let index = usize::try_from(position / u128::from(denominator))?;
        let remainder = u64::try_from(position % u128::from(denominator))?;
        #[expect(
            clippy::cast_precision_loss,
            reason = "the fraction is used only to interpolate two 16-bit samples"
        )]
        let fraction = remainder as f64 / denominator as f64;
        let a = *samples
            .get(index)
            .ok_or("linear resampler position outside its frame")?;
        let b = samples.get(index + 1).copied().unwrap_or(a);
        data.push((a * (1.0 - fraction) + b * fraction).trunc());
    }
    Ok(data)
}
