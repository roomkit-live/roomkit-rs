//! Streaming 16 kHz stereo projection with a 60 ms overlap-add delay.
#![expect(
    clippy::indexing_slicing,
    reason = "fixed-size windows with validated 320-sample input blocks"
)]
use super::band::{Band, Leakage};
use rustfft::{Fft, FftPlanner, num_complex::Complex64 as C};
use std::{f64::consts::TAU, sync::Arc};
const HOP: usize = 320;
const SIZE: usize = 4 * HOP;
const HISTORY: usize = 20 * HOP;
const BINS: usize = SIZE / 2 + 1;
const ALIGN: usize = 8192;
const ZERO: C = C::new(0., 0.);

pub(super) struct Plans {
    forward: Arc<dyn Fft<f64>>,
    inverse: Arc<dyn Fft<f64>>,
    align: Arc<dyn Fft<f64>>,
    correlate: Arc<dyn Fft<f64>>,
    window: Vec<f64>,
    taper: Vec<f64>,
}
impl Plans {
    pub(super) fn new() -> Self {
        let mut planner = FftPlanner::new();
        let hann = |i: u32, n: f64| 0.5 - 0.5 * (TAU * f64::from(i) / n).cos();
        Self {
            forward: planner.plan_fft_forward(SIZE),
            inverse: planner.plan_fft_inverse(SIZE),
            align: planner.plan_fft_forward(ALIGN),
            correlate: planner.plan_fft_inverse(ALIGN),
            window: (0..1280).map(|i| hann(i, 1280.).sqrt()).collect(),
            taper: (0..6400).map(|i| hann(i, 6399.)).collect(),
        }
    }

    fn spectrum(&self, x: impl Iterator<Item = f64>) -> Vec<C> {
        let mut bins: Vec<_> = x
            .zip(&self.window)
            .map(|(s, w)| C::new(s * w, 0.))
            .collect();
        self.forward.process(&mut bins);
        bins
    }

    fn alignment_spectrum(&self, x: impl Iterator<Item = f64>) -> Vec<C> {
        let mut bins: Vec<_> = x.zip(&self.taper).map(|(s, w)| C::new(s * w, 0.)).collect();
        bins.resize(ALIGN, ZERO);
        self.align.process(&mut bins);
        bins
    }

    fn lag(&self, mic: &[f64], playback: &[[f64; 2]]) -> Option<usize> {
        let signal = self.alignment_spectrum(mic.iter().copied());
        let (mut lag, mut peak) = (None, 0.11);
        for channel in 0..2 {
            let mut bins = self.alignment_spectrum(playback.iter().map(|x| x[channel]));
            for (r, m) in bins.iter_mut().zip(&signal) {
                let v = m * r.conj();
                *r = v / (v.norm() + 1e-4);
            }
            self.correlate.process(&mut bins);
            for (i, v) in bins.iter().take(2600).enumerate() {
                let magnitude = v.re.abs() / 8192.;
                if magnitude > peak {
                    peak = magnitude;
                    lag = Some(i);
                }
            }
        }
        lag
    }
}

pub(super) struct Filter {
    plans: Arc<Plans>,
    mic: Vec<f64>,
    playback: Vec<[f64; 2]>,
    blocks: usize,
    misses: u8,
    lag: Option<usize>,
    aligned: Vec<[f64; 2]>,
    bands: Vec<Band>,
    leakage: Vec<Leakage>,
    tail: Vec<f64>,
}

fn power(samples: &[C], i: usize) -> f64 {
    0.5 * samples[i].norm_sqr()
        + 0.25
            * (samples[i.saturating_sub(1)].norm_sqr() + samples[(i + 1).min(BINS - 1)].norm_sqr())
}
fn decode(bytes: &[u8]) -> f64 {
    f64::from(i16::from_le_bytes([bytes[0], bytes[1]])) / 32768.
}
#[expect(
    clippy::cast_possible_truncation,
    reason = "rounded PCM is explicitly saturated to i16"
)]
fn encode(sample: f64) -> [u8; 2] {
    (sample
        .mul_add(32768., 0.)
        .round_ties_even()
        .clamp(-32768., 32767.) as i16)
        .to_le_bytes()
}

impl Filter {
    pub(super) fn new(plans: Arc<Plans>) -> Self {
        Self {
            plans,
            mic: vec![0.; HISTORY],
            playback: vec![[0.; 2]; HISTORY],
            blocks: 0,
            misses: 0,
            lag: None,
            aligned: vec![[0.; 2]; SIZE],
            bands: Vec::new(),
            leakage: Vec::new(),
            tail: vec![0.; SIZE],
        }
    }

    fn align(&mut self) {
        if let Some(lag) = self.plans.lag(&self.mic, &self.playback) {
            self.misses = 0;
            if self.lag.is_none_or(|old| old.abs_diff(lag) > 12) {
                self.lag = Some(lag);
                self.aligned.fill([0.; 2]);
                self.bands = vec![Band::default(); BINS];
                self.leakage = vec![Leakage::default(); BINS];
            }
        } else {
            self.misses = self.misses.saturating_add(1);
            if self.misses >= 10 {
                self.lag = None;
            }
        }
    }

    fn update(&mut self, reference: Option<&[u8]>) {
        let Some(data) = reference.filter(|r| r.iter().any(|s| *s != 0)) else {
            if self.blocks > 0 {
                self.playback.fill([0.; 2]);
                self.blocks = 0;
                self.lag = None;
            }
            return;
        };
        if self.blocks >= 20 && self.blocks.is_multiple_of(5) {
            self.align();
        }
        self.blocks += 1;
        self.playback.copy_within(HOP.., 0);
        for (x, v) in self.playback[HISTORY - HOP..]
            .iter_mut()
            .zip(data.as_chunks::<4>().0)
        {
            *x = [decode(v), decode(&v[2..])];
        }
    }

    fn cancel(&mut self, lag: usize) {
        let end = HISTORY - lag.saturating_sub(HOP);
        self.aligned.copy_within(HOP.., 0);
        self.aligned[SIZE - HOP..].copy_from_slice(&self.playback[end - HOP..end]);
        let mid = self
            .plans
            .spectrum(self.aligned.iter().map(|[l, r]| (l + r) * 0.5));
        let side = self
            .plans
            .spectrum(self.aligned.iter().map(|[l, r]| (l - r) * 0.5));
        let mut mic = self
            .plans
            .spectrum(self.mic[HISTORY - SIZE..].iter().copied());
        let mut error = Vec::with_capacity(BINS);
        let mut removed = Vec::with_capacity(BINS);
        for (i, band) in self.bands.iter_mut().enumerate() {
            let e = band.cancel(mic[i], mid[i], side[i]);
            error.push(e);
            removed.push(mic[i] - e);
        }
        for (i, floor) in self.leakage.iter_mut().enumerate() {
            mic[i] = error[i] * floor.mask(power(&error, i), power(&removed, i));
            if i > 0 && i < BINS - 1 {
                mic[SIZE - i] = mic[i].conj();
            }
        }
        self.plans.inverse.process(&mut mic);
        for ((out, x), w) in self.tail.iter_mut().zip(mic).zip(&self.plans.window) {
            *out += x.re * w * (0.5 / 1280.);
        }
    }

    pub(super) fn process(&mut self, reference: Option<&[u8]>, input: &[u8], gain: f64) -> Vec<u8> {
        self.update(reference);
        self.mic.copy_within(HOP.., 0);
        for (x, v) in self.mic[HISTORY - HOP..]
            .iter_mut()
            .zip(input.as_chunks::<2>().0)
        {
            *x = decode(v);
        }
        let result = if let Some(lag) = self.lag {
            self.cancel(lag);
            self.tail[..HOP]
                .iter()
                .flat_map(|s| {
                    let v = s * gain;
                    encode(if v.abs() > 0.5 {
                        v.signum() * (0.5 + 0.4 * ((v.abs() - 0.5) / 0.4).tanh())
                    } else {
                        v
                    })
                })
                .collect()
        } else {
            let samples = &self.mic[HISTORY - SIZE..];
            for ((out, x), w) in self.tail.iter_mut().zip(samples).zip(&self.plans.window) {
                *out += x * w * w * 0.5;
            }
            samples[..HOP].iter().copied().flat_map(encode).collect()
        };
        self.tail.copy_within(HOP.., 0);
        self.tail[SIZE - HOP..].fill(0.);
        result
    }
}
