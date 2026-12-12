//! A kept recognizer needs a running audio clock even when the microphone is muted.
//! The next cycle receives at most five seconds of queued capture (RFC §12.2).
use super::{AudioChunk, Input};
use crate::clock::Clock;
use std::{collections::VecDeque, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};

const PACE: Duration = Duration::from_millis(250);
const CARRY: Duration = Duration::from_secs(5);
pub(super) enum Block<T = Input> {
    Captured(T),
    Silence(AudioChunk),
}

pub(super) struct Source<'a> {
    audio: &'a mut mpsc::Receiver<Input>,
    queued: VecDeque<Input>,
    reconnect: bool,
}
impl<'a> Source<'a> {
    pub(super) fn new(audio: &'a mut mpsc::Receiver<Input>) -> Self {
        Self {
            audio,
            queued: VecDeque::new(),
            reconnect: false,
        }
    }
    pub(super) async fn first(&mut self) -> Option<Input> {
        if self.reconnect {
            for _ in 0..self.audio.len() {
                if let Ok(input) = self.audio.try_recv() {
                    self.queued.push_back(input);
                }
            }
            let mut buffered: Duration = self.queued.iter().map(|i| duration(&i.chunk)).sum();
            let before = self.queued.len();
            while buffered > CARRY + Duration::from_micros(1) {
                let Some(old) = self.queued.pop_front() else {
                    break;
                };
                buffered = buffered.saturating_sub(duration(&old.chunk));
            }
            if before != self.queued.len() {
                tracing::warn!(
                    dropped = before - self.queued.len(),
                    "trimmed queued voice input on STT reconnect"
                );
            }
        }
        self.reconnect = true;
        self.recv().await
    }
    async fn recv(&mut self) -> Option<Input> {
        if let Some(input) = self.queued.pop_front() {
            return Some(input);
        }
        self.audio.recv().await
    }
}

fn bytes_per_second(chunk: &AudioChunk) -> u64 {
    let width = match chunk.format.as_str() {
        "pcm_s8" => 1,
        "pcm_s32le" => 4,
        _ => 2,
    };
    (u64::from(chunk.sample_rate) * u64::from(chunk.channels) * width).max(1)
}
fn duration(chunk: &AudioChunk) -> Duration {
    let nanos = (chunk.data.len() as u128) * 1_000_000_000 / u128::from(bytes_per_second(chunk));
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

pub(super) struct Cycle<'a, 'b> {
    source: &'a mut Source<'b>,
    end: &'a mut watch::Receiver<bool>,
    clock: Option<&'a dyn Clock>,
    opened: Instant,
    sent: Duration,
    format: AudioChunk,
}
impl<'a, 'b> Cycle<'a, 'b> {
    pub(super) fn new(
        source: &'a mut Source<'b>,
        first: &AudioChunk,
        clock: Option<&'a dyn Clock>,
        end: &'a mut watch::Receiver<bool>,
    ) -> Self {
        let mut format = first.clone();
        format.data = bytes::Bytes::new();
        format.timestamp_ms = None;
        format.is_final = false;
        Self {
            source,
            end,
            clock,
            opened: clock.map_or_else(Instant::now, Clock::now),
            sent: duration(first),
            format,
        }
    }
    pub(super) async fn next(&mut self) -> Option<Block> {
        loop {
            // Already captured frames precede the end marker on an ordinary stream.
            if let Some(item) = self.source.queued.pop_front() {
                return Some(self.capture(item));
            }
            if *self.end.borrow() {
                return None;
            }
            let Some(clock) = self.clock else {
                tokio::select! {biased;
                    _=self.end.changed()=>return None,
                    input=self.source.recv()=>return input.map(Block::Captured),
                }
            };
            tokio::select! {biased;
                input=self.source.recv()=>return Some(self.capture(input?)),
                ()=clock.sleep(PACE)=>{}
            }
            let behind = clock
                .now()
                .saturating_duration_since(self.opened)
                .saturating_sub(self.sent);
            if behind >= PACE {
                let mut silence = self.format.clone();
                let samples = behind.as_nanos() * u128::from(silence.sample_rate) / 1_000_000_000;
                let bytes = samples * u128::from(bytes_per_second(&silence))
                    / u128::from(silence.sample_rate.max(1));
                let size = usize::try_from(bytes.min(1_920_000)).ok()?;
                silence.data = bytes::Bytes::from(vec![0; size]);
                self.sent += duration(&silence);
                return Some(Block::Silence(silence));
            }
        }
    }
    fn capture(&mut self, item: Input) -> Block {
        self.sent += duration(&item.chunk);
        Block::Captured(item)
    }
}
