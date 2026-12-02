//! A realtime session's trace and the parent carried to its reasoning backend.
use super::{VoiceSession, VoiceSessionState};
use crate::{
    model::Metadata,
    telemetry::{Attr, OpenSpan, SpanKind, StartSpanOptions},
    turns::TurnWiring,
};
use std::{future::Future, pin::Pin, sync::PoisonError};

impl TurnWiring {
    /// Begin the voice session's lifetime span using the registered kit's telemetry.
    #[doc(hidden)]
    pub fn start_realtime_span(&self, session: &VoiceSession, provider: &str) {
        let Some(telemetry) = self.kit.telemetry() else {
            return;
        };
        let mut slot = session.span.lock().unwrap_or_else(PoisonError::into_inner);
        if slot.is_some() || session.state() == VoiceSessionState::Ended {
            return;
        }
        let mut attributes =
            Metadata::from_iter([(Attr::REALTIME_PROVIDER.into(), provider.into())]);
        if telemetry.sensitive {
            attributes.insert(
                "participant_id".into(),
                session.participant_id.to_string().into(),
            );
        }
        let options = StartSpanOptions {
            room_id: Some(session.room_id.to_string()),
            session_id: Some(session.id.clone()),
            channel_id: Some(session.channel_id.to_string()),
            attributes,
            ..Default::default()
        };
        *slot = Some(OpenSpan::start(
            &telemetry,
            SpanKind::RealtimeSession,
            "realtime_session",
            options,
        ));
    }
}

impl VoiceSession {
    /// Execute delegated work under this voice session's trace.
    #[doc(hidden)]
    pub fn within_realtime_span<'a, F>(
        &self,
        work: F,
    ) -> Pin<Box<dyn Future<Output = F::Output> + Send + 'a>>
    where
        F: Future + Send + 'a,
    {
        match self
            .span
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            Some(span) => Box::pin(span.within(work)),
            None => Box::pin(work),
        }
    }

    /// Complete the lifetime span after session teardown.
    #[doc(hidden)]
    pub fn end_realtime_span(&self) {
        let span = self
            .span
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(span) = span {
            span.end(Metadata::new());
        }
    }
}
