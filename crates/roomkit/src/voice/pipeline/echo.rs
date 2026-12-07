//! The capture filter and its reference use one stream key and one PCM format.
use super::{AudioPipelineConfig, ResamplerProvider, SincResamplerProvider};
use crate::voice::{AecProvider, AudioFrame, VoiceCapability};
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

    pub(in crate::voice) fn stream(self: &Arc<Self>, id: &str) -> Arc<EchoStream> {
        self.provider.reset(id);
        Arc::new(EchoStream {
            route: Arc::clone(self),
            key: id.to_owned(),
            state: Mutex::new(Some(Working {
                target: self.contract,
                generated: None,
                played: None,
            })),
        })
    }
}

#[derive(Debug)]
struct Working {
    target: Option<Format>,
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
            self.route.provider.reset(&self.key);
        }
    }
}
