//! The same ordered postprocessors serve direct speech and streamed room replies.
use super::recording::Recording;
use crate::voice::pipeline::pcm_stream::PcmStream;
use crate::voice::{AudioFormat, ResamplerProvider, pipeline::AudioPipelineConfig};
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioFrame, AudioPostProcessor, VoiceSession, VoiceSessionState},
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
    conversion: Option<(Arc<dyn ResamplerProvider>, AudioFormat)>,
}

impl Output {
    pub(super) fn configured(config: &AudioPipelineConfig) -> Option<Arc<Self>> {
        let conversion = config
            .contract
            .as_ref()
            .zip(config.resampler.as_ref())
            .map(|(c, provider)| (Arc::clone(provider), c.transport_outbound_format.clone()));
        (!config.postprocessors.is_empty() || conversion.is_some()).then(|| {
            Arc::new(Self {
                stages: config.postprocessors.clone(),
                streams: Mutex::new(Some(HashMap::new())),
                conversion,
            })
        })
    }

    #[cfg(test)]
    fn new(stages: &[Arc<dyn AudioPostProcessor>]) -> Option<Arc<Self>> {
        Self::configured(&AudioPipelineConfig {
            postprocessors: stages.to_vec(),
            ..Default::default()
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

    fn release(&self, key: &str, live: &mut bool) {
        if !*live {
            return;
        }
        if let Some(streams) = super::lock(&self.streams).as_mut() {
            *live = false;
            streams.remove(key);
            self.reset(key);
        }
    }

    fn reset(&self, key: &str) {
        for stage in &self.stages {
            stage.reset(key);
        }
    }

    pub(super) async fn close(self: &Arc<Self>) {
        let chain = Arc::clone(self);
        if let Err(error) = tokio::task::spawn_blocking(move || chain.close_streams()).await {
            tracing::warn!(%error, "closing voice output processors");
        }
    }

    fn close_streams(&self) {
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
        if self.ended.swap(true, Ordering::AcqRel) {
            return;
        }
        // An in-flight worker releases the stages after unlocking. A synchronous
        // session transition must never wait on DSP running in the blocking pool.
        if let Ok(mut live) = self.live.try_lock() {
            self.chain.release(&self.key, &mut live);
        }
    }

    fn process(
        &self,
        chunk: AudioChunk,
        cancelled: &AtomicBool,
        converter: Option<&PcmStream>,
    ) -> Result<(AudioChunk, AudioFrame), ChannelError> {
        let live = super::lock(&self.live);
        let result = if *live && !self.ended.load(Ordering::Acquire) {
            self.process_frame(chunk, cancelled, converter)
        } else {
            Err("voice output stream ended".into())
        };
        drop(live);
        // Check after unlocking so finish() either takes the lock itself or
        // leaves cleanup to a worker that will observe the end flag here.
        if self.ended.load(Ordering::Acquire) {
            self.chain.release(&self.key, &mut super::lock(&self.live));
            return Err("voice output stream ended".into());
        }
        result
    }

    fn process_frame(
        &self,
        mut chunk: AudioChunk,
        cancelled: &AtomicBool,
        converter: Option<&PcmStream>,
    ) -> Result<(AudioChunk, AudioFrame), ChannelError> {
        let frame = crate::voice::pipeline::outbound::postprocess(
            &self.chain.stages,
            super::capture::to_frame(&chunk)?,
            &self.key,
            converter.is_none(),
            || cancelled.load(Ordering::Acquire),
        )?;
        if cancelled.load(Ordering::Acquire) || self.ended.load(Ordering::Acquire) {
            return Err("voice playback was interrupted".into());
        }
        if let Some(converter) = converter {
            let transport_frame = converter.convert(&frame)?;
            super::formats::write_frame(&mut chunk, &transport_frame)?;
            return Ok((chunk, frame));
        }
        chunk.data = frame.data.clone();
        chunk.channels = frame.channels;
        chunk.sample_rate = frame.sample_rate;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "AudioChunk timestamps are integer milliseconds"
        )]
        {
            chunk.timestamp_ms = frame.timestamp_ms.map(|ms| ms as i64);
        }
        Ok((chunk, frame))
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

pub(super) fn processed<'a>(
    output: Option<&Arc<OutputStream>>,
    recording: Option<&Arc<Recording>>,
    chunks: Chunks<'a>,
) -> Chunks<'a> {
    let recording = recording.filter(|r| r.captures_output());
    if output.is_none() && recording.is_none() {
        return chunks;
    }
    let converter = output.and_then(|out| {
        let (provider, target) = out.chain.conversion.as_ref()?;
        let key = format!("{}:reply:{}", out.key, uuid::Uuid::new_v4());
        Some(Arc::new(PcmStream::new(
            Arc::clone(provider),
            key,
            target.clone(),
        )))
    });
    let output = output.map(Arc::downgrade);
    let recording = recording.cloned();
    let playback = PlaybackGuard(Arc::default());
    let chunks = super::pcm_chunks::aligned(chunks);
    stream::try_unfold((chunks, None), move |(mut chunks, mut format)| {
        let output = output.clone();
        let converter = converter.clone();
        let recording = recording.clone();
        let cancelled = playback.flag();
        async move {
            // Reserve space before polling the next frame. Reading the final
            // marker also waits for the preceding accepted tap to finish.
            let permit = match &recording {
                Some(recorder) => recorder.reserve_output().await,
                None => None,
            };
            let Some(mut chunk) = chunks.try_next().await? else {
                return Ok(None);
            };
            if chunk.data.is_empty() {
                if let Some((rate, channels)) = format {
                    chunk.sample_rate = rate;
                    chunk.channels = channels;
                }
            } else {
                let (processed, frame) = if let Some(output) = output {
                    tokio::task::spawn_blocking(move || {
                        output
                            .upgrade()
                            .ok_or("voice output stream ended")?
                            .process(chunk, &cancelled, converter.as_deref())
                    })
                    .await??
                } else {
                    let frame = super::capture::to_frame(&chunk)?;
                    (chunk, frame)
                };
                chunk = processed;
                // No await between admitting this frame and yielding it to the
                // transport. Dropping a suspended processor cannot record it.
                if let (Some(recording), Some(permit)) = (recording, permit) {
                    recording.handoff(frame, permit);
                }
                format = Some((chunk.sample_rate, chunk.channels));
            }
            Ok(Some((chunk, (chunks, format))))
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests;
