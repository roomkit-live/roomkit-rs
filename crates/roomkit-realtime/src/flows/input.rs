//! Caller audio captured during and after the handshake.
use super::{Entry, Inner, lock};
use bytes::Bytes;
use roomkit::{ChannelError, voice::VoiceSessionState};
use std::sync::Arc;

impl Inner {
    pub(super) async fn client_audio(
        &self,
        entry: &Arc<Entry>,
        audio: Bytes,
    ) -> Result<(), ChannelError> {
        let epoch = entry.recording_epoch();
        if audio.is_empty() || *entry.ending.borrow() {
            return Ok(());
        }
        {
            let mut handshake = lock(&entry.flows.handshake);
            if let Some(pending) = &mut handshake.input {
                if pending.bytes.saturating_add(audio.len()) <= 1024 * 1024 {
                    pending.bytes += audio.len();
                    pending.frames.push_back((audio, epoch));
                } else {
                    tracing::warn!("realtime handshake buffer full, dropping incoming audio");
                }
                return Ok(());
            }
        }
        self.forward_input(entry, audio, epoch).await
    }

    pub(super) async fn drain_input(&self, entry: &Arc<Entry>) -> Result<(), ChannelError> {
        loop {
            let batch = {
                let mut handshake = lock(&entry.flows.handshake);
                let Some(pending) = &mut handshake.input else {
                    return Ok(());
                };
                if pending.frames.is_empty() {
                    handshake.input = None;
                    return Ok(());
                }
                std::mem::take(pending)
            };
            for (frame, epoch) in batch.frames {
                self.forward_input(entry, frame, epoch).await?;
            }
        }
    }

    async fn forward_input(
        &self,
        entry: &Arc<Entry>,
        audio: Bytes,
        epoch: u64,
    ) -> Result<(), ChannelError> {
        let _send = entry.flows.input.lock().await;
        if !entry.live()
            || entry.flows.input_muted()
            || !matches!(
                entry.session.state(),
                VoiceSessionState::Connecting | VoiceSessionState::Active
            )
        {
            return Ok(());
        }
        let provider_rate = lock(&self.options).input_sample_rate;
        let source = entry.flows.capture_rate(provider_rate);
        let (audio, source) = if let Some(processing) = &self.audio {
            let Some(frame) = processing
                .capture(self, entry, audio, source, epoch)
                .await?
            else {
                return Ok(());
            };
            (frame.data, frame.sample_rate)
        } else {
            (audio, source)
        };
        self.send_input(entry, audio, source, provider_rate, epoch)
            .await
    }

    async fn send_input(
        &self,
        entry: &Entry,
        audio: Bytes,
        source: u32,
        provider_rate: u32,
        epoch: u64,
    ) -> Result<(), ChannelError> {
        // Each room recorder owns its rate converter, isolated from the provider's
        // filter history across consent changes.
        let recorded = entry
            .room_audio
            .get()
            .map(|track| (track, audio.clone(), source));
        let rate = lock(&entry.flows.rates).for_provider(source, provider_rate)?;
        let data = super::rates::Rate::convert(rate, Some(audio)).await?;
        if !entry.live()
            || matches!(
                entry.session.state(),
                VoiceSessionState::Paused | VoiceSessionState::Ended
            )
        {
            return Ok(());
        }
        self.audio_level(entry, &data, false).await;
        if entry.flows.input_muted() {
            return Ok(());
        }
        if let Some((track, raw, source)) = recorded {
            track.realtime(&raw, source, false, epoch);
        }
        let mut ending = entry.ending.subscribe();
        tokio::select! {
            biased;
            _ = ending.wait_for(|end| *end) => Ok(()),
            result = self.provider.send_audio(&entry.session, data) => result,
        }
    }
}
