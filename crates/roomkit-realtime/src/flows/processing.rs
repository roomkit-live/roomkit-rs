//! A single pipeline owns the channel's streams. The transport awaits each
//! worker result, so replay and live input share one ordered path.
use super::{Entry, Inner, RealtimeVoiceChannelOptions, lock};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    model::ChannelType,
    voice::{
        AudioFrame, AudioFrameOptions, SpeakerChangeEvent, VoiceBackend, VoiceSession,
        pipeline::{AudioPipeline, AudioPipelineOptions, DiarizationResult, VadEventType},
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;

pub(crate) struct Processing {
    pub(crate) engine: Arc<AudioPipeline>,
    workers: Option<Arc<Semaphore>>,
    vad: bool,
}

pub(super) fn frame(data: Bytes, sample_rate: u32) -> Result<AudioFrame, ChannelError> {
    Ok(AudioFrame::new(
        data,
        AudioFrameOptions {
            sample_rate,
            ..Default::default()
        },
    )?)
}

impl Processing {
    pub(crate) fn configured(
        options: &RealtimeVoiceChannelOptions,
        transport: &dyn VoiceBackend,
    ) -> Result<Option<Self>, ChannelError> {
        let Some(config) = &options.pipeline else {
            return Ok(None);
        };
        if let Some(contract) = &config.contract {
            for format in [
                &contract.internal_format,
                &contract.transport_outbound_format,
            ] {
                if format.channels != 1 || format.sample_width != 2 {
                    return Err(
                        "realtime voice requires mono PCM16 at the provider and transport".into(),
                    );
                }
            }
        }
        let limit = config.inbound_dsp_threads.unwrap_or_default();
        if limit > Semaphore::MAX_PERMITS {
            return Err("inbound_dsp_threads exceeds the runtime worker limit".into());
        }
        if config.turn_detector.is_some() {
            tracing::warn!("the realtime model handles endpointing, ignoring turn_detector");
        }
        let engine = AudioPipeline::new(
            config.clone(),
            AudioPipelineOptions {
                backend_capabilities: transport.capabilities(),
                backend_feeds_aec_reference: transport.feeds_aec_reference(),
            },
        )?;
        Ok(Some(Self {
            engine: Arc::new(engine),
            workers: (limit > 0).then(|| Arc::new(Semaphore::new(limit))),
            vad: config.vad.is_some(),
        }))
    }

    pub(super) async fn capture(
        &self,
        owner: &Inner,
        entry: &Arc<Entry>,
        audio: Bytes,
        source: u32,
    ) -> Result<Option<AudioFrame>, ChannelError> {
        let permit = match &self.workers {
            Some(pool) => Some(Arc::clone(pool).acquire_owned().await?),
            None => None,
        };
        let pipeline = Arc::clone(&self.engine);
        let session = Arc::clone(&entry.session);
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            pipeline.process_realtime_input(&session, &frame(audio, source)?)
        })
        .await??;
        let Some((input, speaker)) = result else {
            return Ok(None);
        };
        if !entry.live() {
            return Ok(None);
        }
        match input.vad_event.map(|event| event.r#type) {
            Some(VadEventType::SpeechStart) => owner.speech(entry, true).await?,
            Some(VadEventType::SpeechEnd) => owner.speech(entry, false).await?,
            Some(VadEventType::Silence | VadEventType::AudioLevel) | None => {}
        }
        if let Some(change) = speaker {
            owner.speaker(&entry.session, change).await;
        }
        Ok(Some(input.frame))
    }
}

impl Inner {
    pub(crate) fn local_vad(&self) -> bool {
        self.audio.as_ref().is_some_and(|audio| audio.vad)
    }

    async fn speaker(&self, session: &Arc<VoiceSession>, change: DiarizationResult) {
        let Some(wiring) = lock(&self.wiring).clone() else {
            return;
        };
        let Some(id) = change.speaker_id else { return };
        let hooks = wiring.channel_hooks(&session.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        if hooks.has_turn_hooks::<SpeakerChangeEvent>() {
            hooks
                .observe_after_context(&SpeakerChangeEvent::new(
                    Arc::clone(session),
                    id,
                    Some(change.confidence),
                    change.is_new_speaker,
                ))
                .await;
        }
    }
}
