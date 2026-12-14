//! A slow model may drop old windows, but cannot stall individual speech lanes.
use super::{ConferenceChannel, ConferenceTrack};
use crate::{
    ConversationStore,
    voice::{
        AudioFrame, AudioFrameOptions,
        pipeline::{ResamplerProvider, SincResamplerProvider},
    },
};
use bytes::Bytes;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Default)]
struct Ring {
    samples: VecDeque<i16>,
    dropped: u64,
}
#[derive(Default)]
struct Buffers {
    rate: u32,
    tracks: BTreeMap<String, Ring>,
}
#[derive(Default)]
pub(super) struct Mixer {
    buffers: Mutex<Buffers>,
    running: watch::Sender<bool>,
    converter: SincResamplerProvider,
}
impl Mixer {
    pub(super) fn dropped(&self) -> u64 {
        let b = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        b.tracks.values().map(|t| t.dropped).sum::<u64>() / u64::from((b.rate / 50).max(1))
    }
    pub(super) fn remove(&self, id: &str) {
        self.buffers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tracks
            .remove(id);
    }
    pub(super) async fn drain(&self) {
        let mut running = self.running.subscribe();
        drop(running.wait_for(|active| !*active).await);
    }
    fn push(&self, id: &str, frame: &AudioFrame) -> bool {
        let mut b = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        if frame.sample_rate < 50
            || frame.channels != 1
            || frame.sample_width != 2
            || (b.rate != 0 && b.rate != frame.sample_rate)
        {
            tracing::warn!("conference mixer expected mono PCM16 at a stable rate");
            return false;
        }
        b.rate = frame.sample_rate;
        let count = (b.rate / 50) as usize;
        let ring = b.tracks.entry(id.to_owned()).or_default();
        for pair in frame.data.as_chunks::<2>().0 {
            if ring.samples.len() == 5 * count {
                ring.samples.pop_front();
                ring.dropped += 1;
            }
            ring.samples.push_back(i16::from_le_bytes(*pair));
        }
        ring.samples.len() >= count && !self.running.send_replace(true)
    }
    fn next(&self, rate: u32) -> Option<Bytes> {
        let (data, sample_rate) = {
            let mut b = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
            let count = (b.rate / 50) as usize;
            let windows: Vec<_> = b
                .tracks
                .values_mut()
                .filter(|r| r.samples.len() >= count)
                .map(|r| r.samples.drain(..count))
                .collect();
            if windows.is_empty() {
                self.running.send_replace(false);
                return None;
            }
            (mix(windows, count), b.rate)
        };
        if sample_rate == rate {
            return Some(data);
        }
        let frame = AudioFrame::new(
            data,
            AudioFrameOptions {
                sample_rate,
                ..Default::default()
            },
        )
        .ok()?;
        if let Ok(out) = self.converter.resample(&frame, rate, 1, 2, "conference") {
            Some(out.data)
        } else {
            tracing::warn!("could not resample mixed conference audio");
            Some(Bytes::new())
        }
    }
}
#[expect(
    clippy::cast_possible_truncation,
    reason = "The float-to-integer cast saturates and truncates signed PCM samples"
)]
fn mix(windows: Vec<impl Iterator<Item = i16>>, count: usize) -> Bytes {
    let scale = f64::from(u32::try_from(windows.len()).unwrap_or(u32::MAX))
        .sqrt()
        .recip();
    let mut samples = vec![0.0; count];
    for window in windows {
        for (sum, value) in samples.iter_mut().zip(window) {
            *sum += f64::from(value);
        }
    }
    samples
        .into_iter()
        .flat_map(|v| ((v * scale) as i16).to_le_bytes())
        .collect()
}
impl<S: ConversationStore> ConferenceChannel<S> {
    pub(crate) async fn drain_mix(&self) {
        let models: Vec<_> = self
            .state()
            .rooms
            .values()
            .map(|a| Arc::clone(&a.meeting.model))
            .collect();
        for room in models {
            room.mixer.drain().await;
        }
    }
    pub(super) fn feed(&self, track: &ConferenceTrack, frame: &AudioFrame) {
        let Some(room) = self.model_room(&track.room_id) else {
            return;
        };
        let Some(host) = self.model() else { return };
        if !room.mixer.push(&track.id, frame) {
            return;
        }
        let weak = Arc::downgrade(&self.0);
        let id = track.room_id.clone();
        tokio::spawn(async move {
            let mut stop = room.stopped.subscribe();
            let mut timer = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_millis(20),
                Duration::from_millis(20),
            );
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            while !*stop.borrow() {
                timer.tick().await;
                let Some(data) = room.mixer.next(host.input_rate()) else {
                    return;
                };
                if data.is_empty() {
                    continue;
                }
                let Some(ch) = weak.upgrade().map(ConferenceChannel) else {
                    break;
                };
                tokio::select! {biased;_=stop.changed()=>break,()=ch.mix_send(&id,&room,data)=>{}}
            }
            room.mixer.running.send_replace(false);
        });
    }
}
