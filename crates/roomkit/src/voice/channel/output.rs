//! The same ordered postprocessors serve direct speech and streamed room replies.
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioPostProcessor, VoiceSession, VoiceSessionState},
};
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

type ActiveStreams = HashMap<String, Arc<Mutex<bool>>>;

type Chunks<'a> = BoxStream<'a, Result<AudioChunk, ChannelError>>;

/// Bound sessions and sessions speaking directly own their stage state until release.
#[derive(Debug)]
pub(super) struct Output {
    stages: Vec<Arc<dyn AudioPostProcessor>>,
    streams: Mutex<Option<ActiveStreams>>,
}

impl Output {
    pub(super) fn new(stages: &[Arc<dyn AudioPostProcessor>]) -> Option<Arc<Self>> {
        (!stages.is_empty()).then(|| {
            Arc::new(Self {
                stages: stages.to_vec(),
                streams: Mutex::new(Some(HashMap::new())),
            })
        })
    }

    pub(super) fn for_session(
        self: &Arc<Self>,
        session: &VoiceSession,
    ) -> Result<Arc<OutputStream>, ChannelError> {
        let mut slot = super::lock(&session.output);
        if let Some(current) = slot.as_ref()
            && Arc::ptr_eq(&current.chain, self)
            && !current.ended.load(Ordering::Acquire)
        {
            return Ok(Arc::clone(current));
        }
        let output = self.open(&session.id)?;
        if session.state() != VoiceSessionState::Ended {
            *slot = Some(Arc::clone(&output));
        }
        Ok(output)
    }

    fn open(self: &Arc<Self>, key: &str) -> Result<Arc<OutputStream>, ChannelError> {
        let mut streams = super::lock(&self.streams);
        let streams = streams.as_mut().ok_or("voice output is closed")?;
        if streams.contains_key(key) {
            return Err("voice output id belongs to another session".into());
        }
        self.reset(key);
        let live = Arc::new(Mutex::new(true));
        streams.insert(key.into(), Arc::clone(&live));
        Ok(Arc::new(OutputStream {
            live,
            chain: Arc::clone(self),
            key: key.into(),
            ended: AtomicBool::default(),
        }))
    }

    fn reset(&self, key: &str) {
        for stage in &self.stages {
            stage.reset(key);
        }
    }

    pub(super) fn close(&self) {
        let streams = super::lock(&self.streams).take();
        if let Some(streams) = streams {
            for (key, active) in streams {
                let mut live = super::lock(&active);
                *live = false;
                self.reset(&key);
            }
            for stage in &self.stages {
                stage.close();
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::voice) struct OutputStream {
    chain: Arc<Output>,
    live: Arc<Mutex<bool>>,
    key: String,
    ended: AtomicBool,
}

impl OutputStream {
    pub(in crate::voice) fn finish(&self) {
        if self.ended.swap(true, Ordering::Relaxed) {
            return;
        }
        let mut live = super::lock(&self.live);
        let mut all = super::lock(&self.chain.streams);
        if let Some(streams) = all.as_mut() {
            *live = false;
            streams.remove(&self.key);
            self.chain.reset(&self.key);
        }
    }

    fn process(
        &self,
        mut chunk: AudioChunk,
        cancelled: &AtomicBool,
    ) -> Result<AudioChunk, ChannelError> {
        // End/reset waits for in-flight DSP, and a cancelled block cannot recreate state.
        let live = super::lock(&self.live);
        if !*live || self.ended.load(Ordering::Relaxed) {
            return Err("voice output stream ended".into());
        }
        let mut frame = super::capture::to_frame(&chunk)?;
        for stage in &self.chain.stages {
            if cancelled.load(Ordering::Acquire) {
                return Err("voice playback was interrupted".into());
            }
            match stage.process(&frame, &self.key) {
                Ok(output) if output.sample_width == 2 && output.validate().is_ok() => {
                    frame = output;
                }
                Ok(_) => tracing::warn!(
                    stage = stage.name(),
                    "postprocessor returned an invalid PCM16 frame"
                ),
                Err(error) => {
                    tracing::warn!(stage = stage.name(), %error, "outbound audio stage failed");
                }
            }
        }
        chunk.data = frame.data;
        chunk.channels = frame.channels;
        chunk.sample_rate = frame.sample_rate;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "AudioChunk timestamps are integer milliseconds"
        )]
        {
            chunk.timestamp_ms = frame.timestamp_ms.map(|ms| ms as i64);
        }
        Ok(chunk)
    }
}

impl Drop for OutputStream {
    fn drop(&mut self) {
        self.finish();
    }
}

// The decoder has at most one blocking job per playback. A queued or waiting job
// must not touch a stateful processor after the caller interrupts that playback.
struct PlaybackGuard(Arc<AtomicBool>);

impl PlaybackGuard {
    fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }
}
impl Drop for PlaybackGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) fn processed<'a>(output: Option<&Arc<OutputStream>>, chunks: Chunks<'a>) -> Chunks<'a> {
    let Some(output) = output.cloned() else {
        return chunks;
    };
    let playback = PlaybackGuard(Arc::default());
    let chunks = super::pcm_chunks::aligned(chunks);
    stream::try_unfold((chunks, None), move |(mut chunks, mut format)| {
        let output = Arc::downgrade(&output);
        let cancelled = playback.flag();
        async move {
            let Some(mut chunk) = chunks.try_next().await? else {
                return Ok(None);
            };
            if chunk.data.is_empty() {
                // A transport validates the final marker against the audio it played.
                if let Some((rate, channels)) = format {
                    chunk.sample_rate = rate;
                    chunk.channels = channels;
                }
            } else {
                chunk = tokio::task::spawn_blocking(move || {
                    output
                        .upgrade()
                        .ok_or("voice output stream ended")?
                        .process(chunk, &cancelled)
                })
                .await??;
                format = Some((chunk.sample_rate, chunk.channels));
            }
            Ok(Some((chunk, (chunks, format))))
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests;
