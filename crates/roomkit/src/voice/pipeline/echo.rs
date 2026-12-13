//! The capture filter and its reference use one stream key and one PCM format.
use super::{AudioPipelineConfig, ResamplerProvider, SincResamplerProvider};
use crate::voice::{AecProvider, AudioFrame, VoiceCapability};
use std::collections::HashSet;
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};

type Format = (u32, u16, u16);

#[derive(Debug)]
pub(in crate::voice) struct EchoRouting {
    provider: Arc<dyn AecProvider>,
    contract: Option<Format>,
    backend_feeds: bool,
    playback_feed: AtomicBool,
    sources: Arc<super::echo_activity::EchoActivity>,
}

impl EchoRouting {
    pub(in crate::voice) fn configured(
        config: &AudioPipelineConfig,
        capabilities: VoiceCapability,
        backend_feeds: bool,
    ) -> Option<Arc<Self>> {
        if capabilities & VoiceCapability::NATIVE_AEC == VoiceCapability::NATIVE_AEC {
            return None;
        }
        Some(Arc::new(Self {
            provider: config.aec.clone()?,
            contract: config.contract.as_ref().map(|c| {
                let f = &c.internal_format;
                (f.sample_rate, f.channels, f.sample_width)
            }),
            backend_feeds,
            playback_feed: AtomicBool::default(),
            sources: Arc::default(),
        }))
    }

    /// Keep the provider and its activity map shared while choosing who
    /// supplies the reference independently for each transport.
    pub(in crate::voice) fn for_transport(
        self: &Arc<Self>,
        backend: Option<&dyn crate::voice::VoiceBackend>,
    ) -> Option<Arc<Self>> {
        let Some(backend) = backend else {
            return Some(Arc::clone(self));
        };
        if backend.capabilities() & VoiceCapability::NATIVE_AEC != VoiceCapability::NONE {
            return None;
        }
        Some(Arc::new(Self {
            provider: Arc::clone(&self.provider),
            contract: self.contract,
            backend_feeds: backend.feeds_aec_reference(),
            playback_feed: AtomicBool::new(backend.supports_playback_callback()),
            sources: Arc::clone(&self.sources),
        }))
    }

    pub(in crate::voice) fn uses_generated_reference(&self) -> bool {
        !self.backend_feeds && !self.playback_feed.load(Ordering::Acquire)
    }

    pub(in crate::voice) fn close(&self) {
        self.provider.close();
    }

    pub(in crate::voice) fn enable_playback(&self) {
        self.playback_feed.store(true, Ordering::Release);
    }

    fn activity(&self, key: &str, change: impl FnOnce(&mut HashSet<String>)) {
        self.sources.update(self.provider.as_ref(), key, change);
    }

    pub(in crate::voice) fn stream(self: &Arc<Self>, id: &str) -> Arc<EchoStream> {
        self.provider.reset(id);
        Arc::new(EchoStream {
            route: Arc::clone(self),
            key: id.to_owned(),
            state: Mutex::new(Some(Working {
                target: self.contract,
                generated: None,
                played: None,
                playback: 0,
                outstanding_markers: 0,
            })),
        })
    }
}

#[derive(Debug)]
struct Working {
    target: Option<Format>,
    playback: u64,
    outstanding_markers: u64,
    generated: Option<SincResamplerProvider>,
    played: Option<SincResamplerProvider>,
}

#[derive(Debug)]
pub(in crate::voice) struct EchoStream {
    route: Arc<EchoRouting>,
    key: String,
    state: Mutex<Option<Working>>,
}

pub(in crate::voice) trait EchoCapture: Send + Sync {
    fn capture(&self, frame: &AudioFrame) -> Option<AudioFrame>;
}

impl EchoCapture for EchoStream {
    fn capture(&self, frame: &AudioFrame) -> Option<AudioFrame> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let active = state.as_mut()?;
        active.target = Some((frame.sample_rate, frame.channels, frame.sample_width));
        let mut out = self.route.provider.process(frame.clone(), &self.key);
        out.metadata
            .insert("aec".into(), self.route.provider.name().into());
        Some(out)
    }
}

impl EchoStream {
    // A greeting can precede the first microphone frame. With a contract,
    // the reference always targets its internal format from construction.
    pub(in crate::voice) fn negotiated_capture(&self, rate: u32) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(work) = state.as_mut()
            && self.route.contract.is_none()
        {
            work.target = Some((rate, 1, 2));
        }
    }

    pub(in crate::voice) fn begin_playback(self: &Arc<Self>) -> Option<Playback> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let work = state.as_mut()?;
        work.playback = work.playback.wrapping_add(1);
        work.outstanding_markers = work.outstanding_markers.saturating_add(1);
        self.route.activity(&self.key, |sources| {
            sources.insert("playback".into());
        });
        Some(Playback {
            echo: Arc::downgrade(self),
            generation: work.playback,
        })
    }

    pub(in crate::voice) fn playback_marker(&self, reference_continues: bool) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(work) = state.as_mut() else { return };
        // An untagged hardware marker can arrive after the next reply starts.
        // Consume markers in playback order. Missing markers leave the timer in charge.
        work.outstanding_markers = work.outstanding_markers.saturating_sub(1);
        if work.outstanding_markers == 0 && !reference_continues {
            self.route.activity(&self.key, |sources| {
                sources.remove("playback");
            });
        }
    }

    fn end_playback(&self, generation: u64) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state
            .as_ref()
            .is_some_and(|work| generation == work.playback)
        {
            self.route.activity(&self.key, |sources| {
                sources.remove("playback");
            });
        }
    }

    pub(in crate::voice) fn set_active(&self, active: bool, source: &str) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.is_some() {
            self.route.activity(&self.key, |sources| {
                if active {
                    sources.insert(source.to_owned());
                } else {
                    sources.remove(source);
                }
            });
        }
    }

    pub(in crate::voice) fn feed(&self, frame: &AudioFrame, played: bool) {
        if self.route.backend_feeds || (!played && self.route.playback_feed.load(Ordering::Acquire))
        {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(active) = state.as_mut() else { return };
        let format = (frame.sample_rate, frame.channels, frame.sample_width);
        let Some((rate, channels, width)) = active.target.filter(|target| *target != format) else {
            self.route.provider.feed_reference(frame, &self.key);
            return;
        };
        let converter = if played {
            &mut active.played
        } else {
            &mut active.generated
        };
        match converter
            .get_or_insert_with(SincResamplerProvider::default)
            .resample(frame, rate, channels, width, &self.key)
        {
            Ok(reference) => self.route.provider.feed_reference(&reference, &self.key),
            Err(error) => tracing::warn!(%error, "could not convert the echo reference"),
        }
    }

    pub(in crate::voice) fn finish(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.take().is_some() {
            self.route.activity(&self.key, HashSet::clear);
            self.route.provider.reset(&self.key);
        }
    }
}

/// A cascaded reply keeps the filter running briefly after the transport returns.
pub(in crate::voice) struct Playback {
    echo: std::sync::Weak<EchoStream>,
    generation: u64,
}

impl Drop for Playback {
    fn drop(&mut self) {
        let echo = std::sync::Weak::clone(&self.echo);
        let generation = self.generation;
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                if let Some(echo) = echo.upgrade() {
                    echo.end_playback(generation);
                }
            });
        } else if let Some(echo) = echo.upgrade() {
            echo.end_playback(generation);
        }
    }
}
