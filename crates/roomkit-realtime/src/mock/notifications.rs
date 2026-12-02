//! Provider notifications emitted by the in-memory peer.
use super::{MockRealtimeProvider, lock};
use crate::{
    RealtimeAudioCallback, RealtimeSpeechStartCallback, RealtimeTranscriptionCallback,
    RealtimeUsageCallback, TranscriptionRole,
};
use bytes::Bytes;
use roomkit::{ChannelError, model::Metadata, voice::VoiceSession};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(super) struct Notifications {
    pub(super) delegations: Mutex<Vec<crate::RealtimeDelegationCallback>>,
    pub(super) cancelled: Mutex<Vec<crate::RealtimeToolCallCancelledCallback>>,
    pub(super) tool_calls: Mutex<Vec<crate::RealtimeToolCallCallback>>,
    pub(super) audio: Mutex<Vec<RealtimeAudioCallback>>,
    pub(super) transcription: Mutex<Vec<RealtimeTranscriptionCallback>>,
    pub(super) speech_start: Mutex<Vec<RealtimeSpeechStartCallback>>,
    pub(super) speech_end: Mutex<Vec<RealtimeSpeechStartCallback>>,
    pub(super) response_start: Mutex<Vec<RealtimeSpeechStartCallback>>,
    pub(super) response_end: Mutex<Vec<RealtimeSpeechStartCallback>>,
    pub(super) usage: Mutex<Vec<RealtimeUsageCallback>>,
    usage_tasks: Mutex<tokio::task::JoinSet<()>>,
}

/// Optional arguments of a simulated provider transcription.
#[derive(Debug, Clone, Copy)]
pub struct SimulateTranscriptionOptions {
    /// Speaker reported by the provider.
    pub role: TranscriptionRole,
    /// Whether this completes the utterance.
    pub is_final: bool,
}
impl Default for SimulateTranscriptionOptions {
    fn default() -> Self {
        Self {
            role: TranscriptionRole::Assistant,
            is_final: true,
        }
    }
}

/// Optional provider breakdown for a simulated usage report.
#[derive(Clone, Debug, Default)]
pub struct SimulateUsageOptions {
    /// Details that extend or override the two token totals.
    pub details: Option<Metadata>,
}

/// Options of a simulated delegation announcement.
#[derive(Clone, Copy, Debug)]
pub struct SimulateDelegationOptions {
    /// The backend responsible for the request, integrator by default.
    pub target: crate::DelegationTarget,
}

impl Default for SimulateDelegationOptions {
    fn default() -> Self {
        Self {
            target: crate::DelegationTarget::Integrator,
        }
    }
}

impl MockRealtimeProvider {
    /// Announce the outstanding calls the model abandoned.
    ///
    /// # Errors
    /// Returns an error raised by an observer.
    pub async fn simulate_tool_call_cancellation(
        &self,
        session: &Arc<VoiceSession>,
        call_ids: &[String],
    ) -> Result<(), ChannelError> {
        let observers = lock(&self.notifications.cancelled).clone();
        for observer in observers {
            observer(Arc::clone(session), call_ids.to_vec()).await?;
        }
        Ok(())
    }

    /// Announce a delegation to the registered provider observers.
    ///
    /// # Errors
    /// Returns an error raised by an observer.
    pub async fn simulate_delegation(
        &self,
        session: &Arc<VoiceSession>,
        delegation_id: &str,
        options: SimulateDelegationOptions,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.delegations).clone();
        for callback in callbacks {
            callback(
                Arc::clone(session),
                delegation_id.to_owned(),
                options.target,
            )
            .await?;
        }
        Ok(())
    }

    /// Read and deliver an incoming call as a realtime provider would.
    ///
    /// # Errors
    /// Returns an error raised by a subscriber.
    pub async fn simulate_tool_call(
        &self,
        session: &Arc<VoiceSession>,
        call_id: &str,
        name: &str,
        arguments: Option<crate::RealtimeToolArguments>,
    ) -> Result<(), ChannelError> {
        let arguments = arguments
            .unwrap_or_else(|| crate::RealtimeToolArguments::Object(Metadata::new()))
            .read();
        let callbacks = lock(&self.notifications.tool_calls).clone();
        for callback in callbacks {
            callback(
                Arc::clone(session),
                call_id.to_owned(),
                name.to_owned(),
                arguments.clone(),
            )
            .await?;
        }
        Ok(())
    }

    /// Deliver generated PCM to subscribers.
    ///
    /// # Errors
    /// Returns an error raised by an audio subscriber.
    pub async fn simulate_audio(
        &self,
        session: &Arc<VoiceSession>,
        audio: Bytes,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.audio).clone();
        for cb in callbacks {
            cb(Arc::clone(session), audio.clone()).await?;
        }
        Ok(())
    }
    /// Deliver words as a partial or final transcription.
    ///
    /// # Errors
    /// Returns an error raised by a transcription subscriber.
    pub async fn simulate_transcription(
        &self,
        session: &Arc<VoiceSession>,
        text: &str,
        options: SimulateTranscriptionOptions,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.transcription).clone();
        for cb in callbacks {
            cb(
                Arc::clone(session),
                text.into(),
                options.role,
                options.is_final,
            )
            .await?;
        }
        Ok(())
    }
    /// Report a speech start to observers.
    ///
    /// # Errors
    /// Returns an error raised by a subscriber.
    pub async fn simulate_speech_start(
        &self,
        session: &Arc<VoiceSession>,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.speech_start).clone();
        fire_boundary(callbacks, session).await
    }
    /// Report a speech end to observers.
    ///
    /// # Errors
    /// Returns an error raised by a subscriber.
    pub async fn simulate_speech_end(
        &self,
        session: &Arc<VoiceSession>,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.speech_end).clone();
        fire_boundary(callbacks, session).await
    }
    /// Report a response start to observers.
    ///
    /// # Errors
    /// Returns an error raised by a subscriber.
    pub async fn simulate_response_start(
        &self,
        session: &Arc<VoiceSession>,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.response_start).clone();
        fire_boundary(callbacks, session).await
    }
    /// Report a response end to observers.
    ///
    /// # Errors
    /// Returns an error raised by a subscriber.
    pub async fn simulate_response_end(
        &self,
        session: &Arc<VoiceSession>,
    ) -> Result<(), ChannelError> {
        let callbacks = lock(&self.notifications.response_end).clone();
        fire_boundary(callbacks, session).await
    }
    /// Replace the session snapshot and notify subscribers independently of the receive loop.
    pub async fn simulate_usage(
        &self,
        session: &Arc<VoiceSession>,
        input_tokens: u64,
        output_tokens: u64,
        options: SimulateUsageOptions,
    ) {
        let mut usage = Metadata::from_iter([
            ("input_tokens".into(), json!(input_tokens)),
            ("output_tokens".into(), json!(output_tokens)),
        ]);
        usage.extend(options.details.into_iter().flatten());
        session.set_last_usage(usage.clone());
        let callbacks = lock(&self.notifications.usage).clone();
        if callbacks.is_empty() {
            return;
        }
        let session = Arc::clone(session);
        // Begin delivery in report order. A subscriber that yields must never hold up the provider.
        let mut delivery = Box::pin(async move {
            for cb in callbacks {
                if let Err(error) = cb(Arc::clone(&session), usage.clone()).await {
                    tracing::warn!(%error, "realtime usage observer failed");
                }
            }
        });
        let (started, first_poll) = tokio::sync::oneshot::channel();
        {
            let mut tasks = lock(&self.notifications.usage_tasks);
            while tasks.try_join_next().is_some() {}
            tasks.spawn(async move {
                let mut started = Some(started);
                std::future::poll_fn(|cx| {
                    let progress = delivery.as_mut().poll(cx);
                    if let Some(first) = started.take() {
                        let _ = first.send(());
                    }
                    progress
                })
                .await;
            });
        }
        let _ = first_poll.await;
    }
}

async fn fire_boundary(
    callbacks: Vec<RealtimeSpeechStartCallback>,
    session: &Arc<VoiceSession>,
) -> Result<(), ChannelError> {
    for cb in callbacks {
        cb(Arc::clone(session)).await?;
    }
    Ok(())
}

impl Notifications {
    pub(super) async fn close(&self) {
        let mut tasks = std::mem::take(&mut *lock(&self.usage_tasks));
        tasks.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MockRealtimeTransport, RealtimeVoiceChannel, RealtimeVoiceChannelOptions,
        SessionInjectTextOptions, StartSessionOptions,
    };
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn a_user_transcription_resets_depth_when_the_provider_calls_back()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let provider = Arc::new(MockRealtimeProvider::default());
        let channel = RealtimeVoiceChannel::new(
            "voice".parse()?,
            Arc::<MockRealtimeProvider>::clone(&provider),
            Arc::new(MockRealtimeTransport::new()),
            RealtimeVoiceChannelOptions::default(),
        )?;
        let session = channel
            .start_session(
                "room".parse()?,
                "alice".parse()?,
                Arc::new(()),
                StartSessionOptions::default(),
            )
            .await?;
        let entry = channel.0.entry(&session).ok_or("missing session")?;
        let callback = lock(&provider.notifications.transcription)
            .first()
            .cloned()
            .ok_or("missing subscription")?;
        let at_depth = SessionInjectTextOptions {
            chain_depth: 3,
            ..SessionInjectTextOptions::default()
        };
        channel.inject_text(&session, "first", &at_depth).await?;
        let pending = callback(
            Arc::clone(&session),
            "hi".into(),
            TranscriptionRole::User,
            false,
        );
        assert_eq!(entry.flows.heard_depth.load(Ordering::Acquire), 0);
        channel.inject_text(&session, "second", &at_depth).await?;
        pending.await?;
        assert_eq!(entry.flows.heard_depth.load(Ordering::Acquire), 3);
        channel.close().await;
        Ok(())
    }
}
