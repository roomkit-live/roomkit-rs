//! One ordered playback queue per session. Response markers follow their PCM.
use super::{Entry, Inner, lock};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    voice::{VoiceAudio, VoiceSessionState},
};
use std::{collections::VecDeque, sync::Arc};

#[derive(Debug)]
enum Item {
    Audio(Bytes, u64),
    End(u64),
}
#[derive(Debug, PartialEq, Eq, Default)]
enum CallerSpeech {
    #[default]
    Silent,
    Speaking,
    Interrupting,
}
#[derive(Default)]
pub(super) struct Playback {
    queue: VecDeque<(u64, Item)>,
    worker: bool,
    generation: u64,
    output_index: u64,
    caller: CallerSpeech,
    responding: bool,
    forwarded: bool,
    pub(super) last_text: String,
}
impl Playback {
    pub(super) fn stop(&mut self, flows: &super::SessionFlows) {
        self.queue.clear();
        flows.idle.send_replace(true);
        flows.drained.send_replace(!self.worker);
    }
    pub(super) fn speech(&mut self, starts: bool, transport_playing: bool) -> bool {
        self.caller = match (starts, self.forwarded || transport_playing) {
            (false, _) => CallerSpeech::Silent,
            (true, true) => CallerSpeech::Interrupting,
            (true, false) => CallerSpeech::Speaking,
        };
        if starts {
            self.forwarded = false;
            self.generation = self.generation.wrapping_add(1);
            self.queue.retain(|(_, item)| matches!(item, Item::End(_)));
        }
        self.caller == CallerSpeech::Interrupting
    }
    pub(super) fn take_barge_in(&mut self) -> bool {
        if self.caller != CallerSpeech::Interrupting {
            return false;
        }
        self.caller = CallerSpeech::Speaking;
        true
    }
    pub(super) fn publish_idle(&self, entry: &Entry) {
        let drained = !self.worker && self.queue.is_empty();
        entry.flows.drained.send_replace(drained);
        entry.flows.idle.send_replace(
            drained
                && self.caller == CallerSpeech::Silent
                && !self.responding
                && *entry.delegations.running.borrow() == 0
                && lock(&entry.calls).settled(),
        );
        entry.usage.works(self.assistant_busy(entry));
    }
    /// Whether the model prepares or gives an answer, or one of its tools or
    /// delegations runs. A result it does not comment on holds nothing.
    fn assistant_busy(&self, entry: &Entry) -> bool {
        self.responding || *entry.delegations.running.borrow() != 0 || lock(&entry.calls).busy()
    }
}
impl super::SessionFlows {
    pub(crate) fn caller_speaking(&self) -> bool {
        lock(&self.playback).caller != CallerSpeech::Silent
    }
    pub(super) fn note_model_output(&self, entry: &Entry) {
        let mut playback = lock(&self.playback);
        if lock(&entry.calls).answer_started() {
            playback.responding = true;
            playback.publish_idle(entry);
        }
    }
}

impl Inner {
    pub(super) fn response(self: &Arc<Self>, entry: &Arc<Entry>, start: bool) {
        {
            let mut p = lock(&entry.flows.playback);
            if *entry.ending.borrow() {
                return;
            }
            p.responding = start;
            lock(&entry.tools).response(start);
            if start {
                lock(&entry.calls).answer_started();
                p.caller = CallerSpeech::Silent;
                p.forwarded = false;
            } else {
                entry
                    .session
                    .set_last_usage(roomkit::model::Metadata::new());
                let generation = p.generation;
                let end = p.output_index;
                p.queue.push_back((generation, Item::End(end)));
                p.publish_idle(entry);
            }
            if start {
                p.publish_idle(entry);
                return;
            }
        }
        self.start_playback(entry);
    }
    pub(super) fn output(self: &Arc<Self>, entry: &Arc<Entry>, data: Bytes, epoch: u64) {
        if data.is_empty()
            || entry.session.state() == VoiceSessionState::Ended
            || entry.flows.output_muted()
        {
            return;
        }
        {
            let mut p = lock(&entry.flows.playback);
            if *entry.ending.borrow() || p.caller != CallerSpeech::Silent || p.queue.len() >= 500 {
                return;
            }
            // A full-duplex model sends silence between its words.
            if !self.provider.full_duplex() || super::signals::audible(&data) {
                entry.usage.said(self.voice_length(&data));
            }
            let generation = p.generation;
            p.forwarded = true;
            p.output_index = p.output_index.wrapping_add(1);
            p.queue.push_back((generation, Item::Audio(data, epoch)));
            p.publish_idle(entry);
        }
        self.start_playback(entry);
    }
    /// The length of a block of the provider's PCM.
    fn voice_length(&self, data: &Bytes) -> std::time::Duration {
        let samples = u64::try_from(data.len() / 2).unwrap_or(u64::MAX);
        let rate = u64::from(lock(&self.options).output_sample_rate).max(1);
        std::time::Duration::from_nanos(samples.saturating_mul(1_000_000_000) / rate)
    }
    fn start_playback(self: &Arc<Self>, entry: &Arc<Entry>) {
        let mut p = lock(&entry.flows.playback);
        if *entry.ending.borrow() || p.worker {
            return;
        }
        p.worker = true;
        p.publish_idle(entry);
        let (inner, entry) = (Arc::clone(self), Arc::clone(entry));
        let runtime = entry.runtime.clone();
        runtime.spawn(async move {
            let mut ending = entry.ending.subscribe();
            tokio::select! {
                biased;
                _ = ending.wait_for(|end| *end) => {
                    let mut p=lock(&entry.flows.playback);
                    p.worker=false;
                    p.stop(&entry.flows);
                },
                () = inner.play(&entry) => {},
            }
        });
    }
    async fn play(&self, entry: &Entry) {
        loop {
            let queued = {
                let mut p = lock(&entry.flows.playback);
                let Some((generation, item)) = p.queue.pop_front() else {
                    p.worker = false;
                    p.publish_idle(entry);
                    return;
                };
                (generation == p.generation)
                    .then(|| (generation, item, lock(&entry.flows.rates).output.clone()))
            };
            if let Some((generation, item, rate)) = queued
                && let Err(error) = self.play_item(entry, generation, item, rate).await
            {
                tracing::warn!(%error, "realtime playback failed");
            }
        }
    }
    async fn play_item(
        &self,
        entry: &Entry,
        generation: u64,
        item: Item,
        rate: Option<super::rates::Rate>,
    ) -> Result<(), ChannelError> {
        let (chunk, end, epoch) = match item {
            Item::Audio(data, epoch) => (Some(data), None, epoch),
            Item::End(index) => (None, Some(index), 0),
        };
        let recorded = entry.room_audio.get().and_then(|_| chunk.clone());
        let data = super::rates::Rate::convert(rate, chunk).await?;
        if !data.is_empty()
            && !entry.flows.output_muted()
            && lock(&entry.flows.playback).generation == generation
        {
            self.transport
                .send_audio(&entry.session, VoiceAudio::Bytes(data.clone()))
                .await?;
            if let (Some(track), Some(raw)) = (entry.room_audio.get(), recorded) {
                let rate = lock(&self.options).output_sample_rate;
                track.realtime(&raw, rate, true, epoch);
            }
            self.audio_level(entry, &data, true).await;
        }
        if let Some(index) = end
            && lock(&entry.flows.playback).generation == generation
        {
            self.transport.end_of_response(&entry.session);
            let mut p = lock(&entry.flows.playback);
            if p.output_index == index && p.generation == generation {
                p.forwarded = false;
            }
        }
        Ok(())
    }
}
