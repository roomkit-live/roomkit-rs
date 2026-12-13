//! Separate filter histories for the two directions of one voice session.
use super::{RealtimeVoiceChannelOptions, SessionFlows, lock};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    voice::{VoiceSession, pipeline::PcmRateConverter},
};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub(super) struct Rate {
    pub(super) src: u32,
    pub(super) dst: u32,
    state: Arc<Mutex<PcmRateConverter>>,
}
impl Rate {
    fn negotiated(src: u32, dst: u32) -> Result<Option<Self>, ChannelError> {
        let filter = PcmRateConverter::new(src, dst)?;
        Ok((src != dst).then(|| Self {
            src,
            dst,
            state: Arc::new(Mutex::new(filter)),
        }))
    }

    pub(super) async fn convert(
        rate: Option<Self>,
        data: Option<Bytes>,
    ) -> Result<Bytes, ChannelError> {
        let Some(rate) = rate else {
            return Ok(data.unwrap_or_default());
        };
        tokio::task::spawn_blocking(move || {
            let mut filter = lock(&rate.state);
            match data {
                Some(data) => filter.push(data),
                None => Ok(filter.flush()),
            }
        })
        .await?
    }
}

#[derive(Default)]
pub(super) struct Rates {
    pub(super) capture_rate: Option<u32>,
    pub(super) input: Option<Rate>,
    pub(super) output: Option<Rate>,
}
impl Rates {
    pub(super) fn for_provider(
        &mut self,
        src: u32,
        dst: u32,
    ) -> Result<Option<Rate>, ChannelError> {
        if self.input.as_ref().map_or(dst, |filter| filter.src) != src {
            self.input = Rate::negotiated(src, dst)?;
        }
        Ok(self.input.clone())
    }

    pub(super) fn interrupt(&mut self) -> Result<(), ChannelError> {
        // Outstanding DSP work owns the old history and cannot contaminate the next utterance.
        if let Some(old) = &self.output {
            self.output = Rate::negotiated(old.src, old.dst)?;
        }
        Ok(())
    }
}

impl SessionFlows {
    pub(crate) fn capture_rate(&self, fallback: u32) -> u32 {
        lock(&self.rates).capture_rate.unwrap_or(fallback)
    }

    pub(crate) fn negotiate(
        &self,
        session: &VoiceSession,
        options: &RealtimeVoiceChannelOptions,
    ) -> Result<(), ChannelError> {
        let metadata = lock(&session.metadata);
        let rate = |key: &str, default: Option<u32>| -> Result<Option<u32>, ChannelError> {
            match metadata.get(key) {
                None => Ok(default),
                Some(serde_json::Value::Null) => Ok(None),
                Some(value) => Ok(Some(serde_json::from_value(value.clone())?)),
            }
        };
        let input = rate("transport_sample_rate", options.transport_sample_rate)?;
        let output = rate("transport_output_sample_rate", input)?;
        if input.is_none() && output.is_none() {
            return Ok(());
        }
        let output =
            output.ok_or("negotiated transport output rate must be between 1 and 192000 Hz")?;
        *lock(&self.rates) = Rates {
            capture_rate: input,
            input: Rate::negotiated(
                input.unwrap_or(options.input_sample_rate),
                options.input_sample_rate,
            )?,
            output: Rate::negotiated(options.output_sample_rate, output)?,
        };
        Ok(())
    }
}
