//! The same ordered postprocessors serve direct speech and streamed room replies.
mod handoff;
use super::recording::Recording;
use crate::voice::pipeline::DebugTapSession;
use crate::voice::pipeline::{
    echo::{EchoCapture, EchoRouting, EchoStream},
    pcm_stream::PcmStream,
};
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
        Arc, Mutex, PoisonError, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug)]
struct Active {
    live: RwLock<bool>,
    processors: Mutex<()>,
    reference_slot: Option<Arc<tokio::sync::Semaphore>>,
    echo: Option<Arc<EchoStream>>,
}

type ActiveStreams = HashMap<String, Arc<Active>>;

type Chunks<'a> = BoxStream<'a, Result<AudioChunk, ChannelError>>;

/// Bound sessions and sessions speaking directly own their stage state until release.
#[derive(Debug)]
pub(super) struct Output {
    stages: Vec<Arc<dyn AudioPostProcessor>>,
    echo: Option<Arc<EchoRouting>>,
    streams: Mutex<Option<ActiveStreams>>,
    conversion: Option<(Arc<dyn ResamplerProvider>, AudioFormat)>,
}

impl Output {
    pub(super) fn with_echo(
        config: &AudioPipelineConfig,
        echo: Option<Arc<EchoRouting>>,
    ) -> Option<Arc<Self>> {
        let conversion = config
            .contract
            .as_ref()
            .zip(config.resampler.as_ref())
            .map(|(c, provider)| (Arc::clone(provider), c.transport_outbound_format.clone()));
        (!config.postprocessors.is_empty() || conversion.is_some() || echo.is_some()).then(|| {
            Arc::new(Self {
                stages: config.postprocessors.clone(),
                echo,
                streams: Mutex::new(Some(HashMap::new())),
                conversion,
            })
        })
    }

    pub(super) fn runs_aec(&self) -> bool {
        self.echo.is_some()
    }

    pub(super) fn subscribe_playback(
        self: &Arc<Self>,
        backend: &dyn crate::voice::VoiceBackend,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        self.echo.as_ref()?;
        if !backend.supports_playback_callback() || backend.feeds_aec_reference() {
            return None;
        }

        let chain = Arc::downgrade(self);
        backend.on_audio_played(Arc::new(move |session, frame| {
            let current = super::lock(&session.output).clone();
            if let (Some(stream), Some(chain)) = (current, chain.upgrade())
                && Arc::ptr_eq(&stream.chain, &chain)
            {
                stream.on_played(frame);
            }
        }))
    }

    #[cfg(test)]
    fn configured(config: &AudioPipelineConfig) -> Option<Arc<Self>> {
        Self::with_echo(config, None)
    }

    #[cfg(test)]
    fn new(stages: &[Arc<dyn AudioPostProcessor>]) -> Option<Arc<Self>> {
        Self::configured(&AudioPipelineConfig {
            postprocessors: stages.to_vec(),
            ..Default::default()
        })
    }

    #[cfg(test)]
    fn for_session(
        self: &Arc<Self>,
        session: &VoiceSession,
    ) -> Result<Arc<OutputStream>, ChannelError> {
        self.for_transport(session, None)
    }

    pub(super) fn for_transport(
        self: &Arc<Self>,
        session: &VoiceSession,
        backend: Option<&dyn crate::voice::VoiceBackend>,
    ) -> Result<Arc<OutputStream>, ChannelError> {
        let mut slot = super::lock(&session.output);
        if let Some(current) = slot.as_ref()
            && Arc::ptr_eq(&current.chain, self)
            && !current.ended.load(Ordering::Acquire)
        {
            return Ok(Arc::clone(current));
        }
        let route = self
            .echo
            .as_ref()
            .and_then(|r| r.for_transport(backend))
            .filter(|_| session.state() != VoiceSessionState::Ended);
        let output = self.open_for(&session.id, route.as_ref())?;
        if session.state() != VoiceSessionState::Ended {
            *slot = Some(Arc::clone(&output));
        }
        Ok(output)
    }

    #[cfg(test)]
    fn open(self: &Arc<Self>, key: &str) -> Result<Arc<OutputStream>, ChannelError> {
        self.open_for(key, self.echo.as_ref())
    }

    fn open_for(
        self: &Arc<Self>,
        key: &str,
        route: Option<&Arc<EchoRouting>>,
    ) -> Result<Arc<OutputStream>, ChannelError> {
        let mut streams = super::lock(&self.streams);
        let streams = streams.as_mut().ok_or("voice output is closed")?;
        if streams.contains_key(key) {
            return Err("voice output id belongs to another session".into());
        }
        self.reset(key);
        let active = Arc::new(Active {
            live: RwLock::new(true),
            processors: Mutex::new(()),
            reference_slot: route
                .filter(|r| r.uses_generated_reference())
                .map(|_| Arc::new(tokio::sync::Semaphore::new(1))),
            echo: route.map(|r| r.stream(key)),
        });
        streams.insert(key.into(), Arc::clone(&active));
        Ok(Arc::new(OutputStream {
            active,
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
            if let Some(active) = streams.remove(key)
                && let Some(echo) = &active.echo
            {
                echo.finish();
            }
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
                let mut live = active.live.write().unwrap_or_else(PoisonError::into_inner);
                if let Some(echo) = &active.echo {
                    echo.finish();
                }
                *live = false;
                self.reset(&key);
            }
            if let Some(route) = &self.echo {
                route.close();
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
    active: Arc<Active>,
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
        self.try_release();
    }

    fn try_release(&self) {
        if let Ok(mut live) = self.active.live.try_write() {
            self.chain.release(&self.key, &mut live);
        }
    }

    fn on_played(&self, frame: &AudioFrame) {
        let marked = |name: &str| {
            frame
                .metadata
                .get(name)
                .and_then(serde_json::Value::as_bool)
                == Some(true)
        };
        if !marked("capture_paused") {
            self.feed_reference(frame, true);
        }
        if marked("playback_ended")
            && let Some(echo) = &self.active.echo
        {
            echo.playback_marker(marked("reference_continues"));
        }
    }

    pub(super) fn begin_playback(&self) -> Option<crate::voice::pipeline::echo::Playback> {
        self.active.echo.as_ref()?.begin_playback()
    }

    pub(super) fn observes_capture(&self) -> bool {
        self.active.echo.is_some()
    }

    fn process(
        &self,
        chunk: AudioChunk,
        cancelled: &AtomicBool,
        converter: Option<&PcmStream>,
        taps: Option<&DebugTapSession>,
    ) -> Result<(AudioChunk, AudioFrame), ChannelError> {
        self.while_live(|| {
            let _exclusive = super::lock(&self.active.processors);
            self.process_frame(chunk, cancelled, converter, taps)
        })
    }

    pub(super) fn feed_reference(&self, frame: &AudioFrame, played: bool) {
        drop(self.while_live(|| {
            if let Some(echo) = &self.active.echo {
                echo.feed(frame, played);
            }
            Ok(())
        }));
    }

    fn while_live<T>(
        &self,
        work: impl FnOnce() -> Result<T, ChannelError>,
    ) -> Result<T, ChannelError> {
        let live = self
            .active
            .live
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let result = if *live && !self.ended.load(Ordering::Acquire) {
            work()
        } else {
            Err("voice output stream ended".into())
        };
        drop(live);
        // Check after unlocking so finish() either takes the lock itself or
        // leaves cleanup to a worker that will observe the end flag here.
        if self.ended.load(Ordering::Acquire) {
            self.try_release();
            return Err("voice output stream ended".into());
        }
        result
    }

    fn process_frame(
        &self,
        mut chunk: AudioChunk,
        cancelled: &AtomicBool,
        converter: Option<&PcmStream>,
        taps: Option<&DebugTapSession>,
    ) -> Result<(AudioChunk, AudioFrame), ChannelError> {
        let frame = crate::voice::pipeline::outbound::postprocess(
            &self.chain.stages,
            super::capture::to_frame(&chunk)?,
            &self.key,
            if converter.is_none() {
                crate::voice::pipeline::outbound::OutputFormat::Pcm16
            } else {
                crate::voice::pipeline::outbound::OutputFormat::Flexible
            },
            taps,
            || cancelled.load(Ordering::Acquire) || self.ended.load(Ordering::Acquire),
        )?;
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

impl EchoCapture for OutputStream {
    fn capture(&self, frame: &AudioFrame) -> Option<AudioFrame> {
        self.while_live(|| {
            Ok(self
                .active
                .echo
                .as_ref()
                .and_then(|echo| echo.capture(frame)))
        })
        .ok()
        .flatten()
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

pub(super) fn bridged(
    bound: &super::Bound,
    frame: &AudioFrame,
) -> Result<AudioChunk, ChannelError> {
    let mut chunk = AudioChunk::new(bytes::Bytes::new());
    super::formats::write_frame(&mut chunk, frame)?;
    let (chunk, processed) = if let Some(out) = &bound.output {
        let mut slot = super::lock(&bound.bridge_converter);
        if *bound.stopped.borrow() {
            return Err("voice session closed".into());
        }
        let converter = out.chain.conversion.as_ref().map(|(provider, target)| {
            &*slot.get_or_insert_with(|| {
                PcmStream::new(
                    Arc::clone(provider),
                    format!("{}:bridge", out.key),
                    target.clone(),
                )
            })
        });
        out.process(chunk, &out.ended, converter, bound.speech_taps.as_ref())?
    } else {
        (chunk, frame.clone())
    };
    if let Some(recording) = &bound.recording {
        recording.tap_bridge(&processed);
    }
    if let Some(out) = &bound.output
        && out.active.reference_slot.is_some()
    {
        out.feed_reference(&processed, false);
    }
    let epoch = bound
        .room_audio
        .get()
        .map_or(0, crate::recorder::SessionAudio::epoch);
    bound.media.sent(bound, &chunk, epoch);
    Ok(chunk)
}

pub(super) fn processed<'a>(
    output: Option<&Arc<OutputStream>>,
    recording: Option<&Arc<Recording>>,
    taps: Option<&DebugTapSession>,
    chunks: Chunks<'a>,
) -> Chunks<'a> {
    processed_for_reply(None, output, recording, taps, chunks)
}

pub(super) fn processed_for_reply<'a>(
    first: Option<super::unheard::FirstAudio<'a>>,
    output: Option<&Arc<OutputStream>>,
    recording: Option<&Arc<Recording>>,
    taps: Option<&DebugTapSession>,
    chunks: Chunks<'a>,
) -> Chunks<'a> {
    let chunks = chunks
        .and_then(|chunk| async move {
            if !matches!(chunk.format.as_str(), "pcm" | "pcm_s16le") {
                return Err(format!("expected PCM16 synthesis, got '{}'", chunk.format).into());
            }
            Ok(chunk)
        })
        // Stream exhaustion already marks the end of playback.
        .try_filter(|chunk| std::future::ready(!chunk.data.is_empty() || !chunk.is_final))
        .boxed();
    let recording = recording.filter(|r| r.captures_output());
    if output.is_none() && recording.is_none() {
        let chunks = if let Some(gate) = first {
            stream::try_unfold((chunks, Some(gate)), |(mut chunks, mut gate)| async move {
                let Some(chunk) = chunks.try_next().await? else {
                    return Ok(None);
                };
                if !chunk.data.is_empty()
                    && let Some(first) = gate.take()
                {
                    first.admit().await;
                }
                Ok(Some((chunk, (chunks, gate))))
            })
            .boxed()
        } else {
            chunks
        };
        return match taps {
            Some(taps) => super::pcm_chunks::observe(chunks, taps.clone()),
            None => chunks,
        };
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
    let handoff = handoff::Handoff::new(recording, output);
    let output = output.map(Arc::downgrade);
    let taps = taps.cloned();
    let playback = PlaybackGuard(Arc::default());
    let chunks = super::pcm_chunks::aligned(chunks);
    stream::try_unfold(
        (chunks, None, first),
        move |(mut chunks, mut format, mut first)| {
            let output = output.clone();
            let converter = converter.clone();
            let taps = taps.clone();
            let handoff = handoff.clone();
            let cancelled = playback.flag();
            async move {
                // Reserve space before polling the next frame. Reading the final
                // marker also waits for the preceding accepted tap to finish.
                let permit = handoff.reserve().await;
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
                                .process(chunk, &cancelled, converter.as_deref(), taps.as_ref())
                        })
                        .await??
                    } else {
                        let frame = super::capture::to_frame(&chunk)?;
                        if let Some(taps) = taps {
                            taps.before_postprocessors(&frame);
                            taps.after_postprocessors(&frame);
                        }
                        (chunk, frame)
                    };
                    chunk = processed;
                    if !chunk.data.is_empty()
                        && let Some(gate) = first.take()
                    {
                        gate.admit().await;
                    }
                    // No await between admitting this frame and yielding it to the
                    // transport. Dropping a suspended processor cannot record it.
                    handoff.submit(frame, permit);
                    format = Some((chunk.sample_rate, chunk.channels));
                }
                Ok(Some((chunk, (chunks, format, first))))
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests;
