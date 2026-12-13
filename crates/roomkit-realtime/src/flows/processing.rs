//! A single pipeline owns the channel's streams. The transport awaits each
//! worker result, so replay and live input share one ordered path.
use super::{Entry, Inner, RealtimeVoiceChannelOptions, lock};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    model::ChannelType,
    voice::{
        AudioFrame, AudioFrameOptions, SpeakerChangeEvent, VadAudioLevelEvent, VadSilenceEvent,
        VoiceBackend, VoiceSession,
        pipeline::{
            AudioPipeline, AudioPipelineOptions, DiarizationResult, VadEvent, VadEventType,
        },
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;

pub(crate) struct Processing {
    pub(crate) engine: Arc<AudioPipeline>,
    workers: Option<Arc<Semaphore>>,
    vad: bool,
    pub(crate) records: bool,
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
            records: config.recorder.is_some() && config.recording_config.is_some(),
        }))
    }

    pub(super) async fn capture(
        &self,
        owner: &Inner,
        entry: &Arc<Entry>,
        audio: Bytes,
        source: u32,
        epoch: u64,
    ) -> Result<Option<AudioFrame>, ChannelError> {
        let frame = frame(audio, source)?;
        let result = if let Some(pool) = &self.workers {
            let permit = Arc::clone(pool).acquire_owned().await?;
            let pipeline = Arc::clone(&self.engine);
            let session = Arc::clone(&entry.session);
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                pipeline.process_realtime_input(&session, &frame, epoch)
            })
            .await??
        } else {
            self.engine
                .process_realtime_input(&entry.session, &frame, epoch)?
        };
        let Some((input, speaker)) = result else {
            return Ok(None);
        };
        if !entry.live() {
            return Ok(None);
        }
        if let Some(event) = input.vad_event {
            owner.vad_event(entry, &event).await?;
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

    async fn vad_event(&self, entry: &Entry, event: &VadEvent) -> Result<(), ChannelError> {
        match event.r#type {
            VadEventType::SpeechStart => self.speech(entry, true).await,
            VadEventType::SpeechEnd => self.speech(entry, false).await,
            VadEventType::Silence => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "the hook takes whole milliseconds"
                )]
                let duration = event.duration_ms.unwrap_or_default() as i64;
                self.observe_media(
                    &entry.session,
                    VadSilenceEvent::new(Arc::clone(&entry.session), duration),
                )
                .await;
                Ok(())
            }
            VadEventType::AudioLevel => {
                let level = VadAudioLevelEvent::new(
                    Arc::clone(&entry.session),
                    event.level_db.unwrap_or_default(),
                    event.confidence.is_some_and(|value| value > 0.5),
                );
                self.observe_media(&entry.session, level).await;
                Ok(())
            }
        }
    }

    async fn speaker(&self, session: &Arc<VoiceSession>, change: DiarizationResult) {
        let Some(id) = change.speaker_id else { return };
        self.observe_media(
            session,
            SpeakerChangeEvent::new(
                Arc::clone(session),
                id,
                Some(change.confidence),
                change.is_new_speaker,
            ),
        )
        .await;
    }

    async fn observe_media<T: roomkit::TurnPayload>(&self, session: &VoiceSession, event: T) {
        let Some(wiring) = lock(&self.wiring).clone() else {
            return;
        };
        let hooks = wiring.channel_hooks(&session.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        if hooks.has_turn_hooks::<T>() {
            hooks.observe_and_wait(&event).await;
        }
    }
}
