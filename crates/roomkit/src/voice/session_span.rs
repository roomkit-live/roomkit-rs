//! A realtime session's trace and the parent carried to its reasoning backend.
use super::{VoiceSession, VoiceSessionState};
use crate::{
    model::{Metadata, ToolCallOutcome},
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
            room_id: Some(session.routing_room().to_string()),
            session_id: Some(session.id.clone()),
            channel_id: Some(session.routing_channel().to_string()),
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

/// The telemetry record for one application tool recovered from the assistant's speech.
#[derive(Debug)]
pub struct RecoveredToolSpan(OpenSpan);

impl RecoveredToolSpan {
    /// End the record with the tool outcome, omitting the handler's private error.
    pub fn finish(self, outcome: ToolCallOutcome, name: &str) {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only refusal, cancellation, and failure annotate a recovery span"
        )]
        match outcome {
            ToolCallOutcome::Refused => self.0.end(Metadata::from_iter([(
                Attr::REALTIME_TOOL_DENIED.into(),
                true.into(),
            )])),
            ToolCallOutcome::Cancelled => self.0.cancel(Metadata::new()),
            ToolCallOutcome::Failed => self.0.fail(format!("tool {name} failed"), Metadata::new()),
            _ => self.0.end(Metadata::new()),
        }
    }
}

impl TurnWiring {
    /// Begin a recovered tool's record under its voice session.
    #[doc(hidden)]
    pub fn start_recovered_tool_span(
        &self,
        session: &VoiceSession,
        call_id: &str,
        name: &str,
    ) -> Option<RecoveredToolSpan> {
        let telemetry = self.kit.telemetry()?;
        let options = StartSpanOptions {
            room_id: Some(session.routing_room().to_string()),
            session_id: Some(session.id.clone()),
            channel_id: Some(session.routing_channel().to_string()),
            attributes: Metadata::from_iter([
                (Attr::REALTIME_TOOL_NAME.into(), name.into()),
                ("tool_call_id".into(), call_id.into()),
            ]),
            ..Default::default()
        };
        Some(RecoveredToolSpan(OpenSpan::start(
            &telemetry,
            SpanKind::RealtimeToolRecovery,
            &format!("recovered_tool:{name}"),
            options,
        )))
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
