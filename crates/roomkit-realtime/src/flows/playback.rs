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
    Audio(Bytes),
    End,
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
            self.queue.retain(|(_, item)| matches!(item, Item::End));
        }
        self.barge_in()
    }
    pub(super) fn barge_in(&self) -> bool {
        self.caller == CallerSpeech::Interrupting
    }
    pub(super) fn publish_idle(&self, entry: &Entry) {
        let drained = !self.worker && self.queue.is_empty();
        entry.flows.drained.send_replace(drained);
        entry
            .flows
            .idle
            .send_replace(drained && self.caller == CallerSpeech::Silent && !self.responding);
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
            if start {
                p.caller = CallerSpeech::Silent;
                p.forwarded = false;
            } else {
                entry
                    .session
                    .set_last_usage(roomkit::model::Metadata::new());
                let generation = p.generation;
                p.queue.push_back((generation, Item::End));
                p.publish_idle(entry);
            }
            if start {
                p.publish_idle(entry);
                return;
            }
        }
        self.start_playback(entry);
    }
    pub(super) fn output(self: &Arc<Self>, entry: &Arc<Entry>, data: Bytes) {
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
            let generation = p.generation;
            p.forwarded = true;
            p.queue.push_back((generation, Item::Audio(data)));
            p.publish_idle(entry);
        }
        self.start_playback(entry);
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
        let end = matches!(item, Item::End);
        let chunk = match item {
            Item::Audio(data) => Some(data),
            Item::End => None,
        };
        let data = super::rates::Rate::convert(rate, chunk).await?;
        if !data.is_empty() && lock(&entry.flows.playback).generation == generation {
            self.transport
                .send_audio(&entry.session, VoiceAudio::Bytes(data.clone()))
                .await?;
            self.audio_level(entry, &data, true).await;
        }
        if end && lock(&entry.flows.playback).generation == generation {
            self.transport.end_of_response(&entry.session);
        }
        Ok(())
    }
}
