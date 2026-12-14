//! Resource ownership and grants for the currently plugged media providers.
use super::{ConferenceChannelOptions, ConferenceGrants, ForBotOptions};
use crate::{
    RoomKitError,
    voice::{
        AudioPipeline, SttProvider, TtsProvider,
        pipeline::{AudioPipelineConfig, EnergyVadProvider},
    },
};
use std::sync::Arc;

pub(super) struct Media {
    pub recording: Option<Arc<super::recording::Recordings>>,
    pub stt: Option<Arc<dyn SttProvider>>,
    pub tts: Option<Arc<dyn TtsProvider>>,
    pub pipeline: Option<Arc<AudioPipeline>>,
    pub rights: Option<ConferenceGrants>,
}

impl Media {
    pub(super) fn new(options: &mut ConferenceChannelOptions) -> Result<Self, RoomKitError> {
        if options.max_queued_frames == 0 {
            return Err(RoomKitError::Value(
                "max_queued_frames must be positive".into(),
            ));
        }
        let stt = options.stt.take();
        let pipeline = stt
            .as_ref()
            .map(|s| {
                Self::capture(
                    s.as_ref(),
                    options.e2ee,
                    options.pipeline.take(),
                    options.close_providers,
                )
            })
            .transpose()?;
        Ok(Self {
            recording: super::recording::Recordings::new(
                options.recording.take(),
                options.recorder.take(),
                options.e2ee,
            )?,
            stt,
            tts: options.tts.take(),
            pipeline,
            rights: options.bot_grants,
        })
    }

    pub(super) fn capture(
        stt: &dyn SttProvider,
        e2ee: bool,
        config: Option<AudioPipelineConfig>,
        owns_providers: bool,
    ) -> Result<Arc<AudioPipeline>, RoomKitError> {
        if e2ee {
            return Err(RoomKitError::Value("STT requires unencrypted audio".into()));
        }
        if stt.supports_diarization() {
            return Err(RoomKitError::Value(
                "conference STT must not label speakers".into(),
            ));
        }
        let mut config = config.unwrap_or_else(|| AudioPipelineConfig {
            vad: Some(Arc::new(EnergyVadProvider::new(
                crate::voice::pipeline::EnergyVadProviderOptions::default(),
            ))),
            ..Default::default()
        });
        if config.vad.is_none() {
            return Err(RoomKitError::Value("conference STT requires a VAD".into()));
        }
        config.contract.get_or_insert_default();
        AudioPipeline::with_ownership(
            config,
            owns_providers,
            crate::voice::AudioPipelineOptions::default(),
        )
        .map(Arc::new)
        .map_err(|e| RoomKitError::Value(e.to_string()))
    }

    pub(super) fn listens(&self) -> bool {
        self.stt.is_some() || self.recording.is_some()
    }
    pub(super) fn needed(&self) -> bool {
        self.listens() || self.tts.is_some()
    }
    pub(super) fn grants(&self) -> ConferenceGrants {
        self.rights.unwrap_or_else(|| {
            ConferenceGrants::for_bot(ForBotOptions {
                listens: self.listens(),
                speaks: self.tts.is_some(),
            })
        })
    }
}
