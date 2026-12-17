//! Relay an integrator backend's stream without holding up incoming provider frames.
use super::{Entry, Inner, ledger::Handover, lock};
use crate::{ReasoningBackend, ReasoningRequest, calls::BackendTools};
use futures_util::StreamExt;
use roomkit::{ChannelError, turns::TurnWiring};
use roomkit_core::rules::transcript::without_mark_copies;
use std::sync::Arc;

const NO_BACKEND: &str = "No backend is available to handle delegated work in this session.";
const NO_QUESTION: &str = "Please repeat your question.";
const NO_ANSWER: &str = "The delegated work finished without an answer.";
const FAILURE: &str = "The delegated work could not be completed.";
const TIMEOUT: &str = "The delegated work took too long and was abandoned.";

impl Inner {
    pub(super) fn start_delegation(self: &Arc<Self>, entry: &Arc<Entry>, id: String, depth: u32) {
        let backend = self.backend.clone();
        let timeout = lock(&self.options).reasoning_timeout_s;
        let handover = backend.as_ref().map(|_| entry.delegations.handover(entry));
        let tools = BackendTools::new(self, entry, &id);
        entry.delegations.started(&tools);
        entry.flows.update_idle(entry);
        let (channel, active) = (Arc::clone(self), Arc::clone(entry));
        entry.runtime.spawn(TurnWiring::within_voice_transcript(depth, async move {
            let _running = Running(Arc::clone(&active), tools.clone());
            let relay = async {
                match (backend, handover) {
                    (Some(backend), Some(handover)) => channel.schedule.delegation(channel.relay(&active, &id, tools.clone(), handover, &*backend)).await,
                    _ => Ok(Some(NO_BACKEND)),
                }
            };
            let fallback = tokio::select! {
                biased;
                result = tokio::time::timeout(timeout, active.session.within_realtime_span(relay)) => channel.fallback(&active,result),
                () = tools.ending(&active) => None,
            };
            tools.close();
            if let Some(text) = fallback && active.live() {
                channel.speak_fallback(&active, &id, text).await;
            }
        }));
    }

    fn fallback(
        &self,
        entry: &Entry,
        result: Result<Result<Option<&'static str>, ChannelError>, tokio::time::error::Elapsed>,
    ) -> Option<&'static str> {
        match result {
            Ok(Ok(fallback)) => fallback,
            Ok(Err(error)) => {
                if entry.live() {
                    self.reasoning_failure(entry, error.as_ref());
                }
                Some(FAILURE)
            }
            Err(_) => {
                tracing::warn!(session_id = %entry.session.id, "reasoning delegation exceeded its deadline");
                Some(TIMEOUT)
            }
        }
    }

    fn reasoning_failure(
        &self,
        entry: &Entry,
        error: &(dyn std::error::Error + Send + Sync + 'static),
    ) {
        if error.is::<roomkit::TurnCutShortError>() || error.is::<crate::ReasoningCutShortError>() {
            tracing::warn!(session_id = %entry.session.id, %error, "reasoning turn ended before its answer");
            return;
        }
        let backend = self
            .backend
            .as_ref()
            .map_or("ReasoningBackend", |b| b.backend_name());
        let provider = error.downcast_ref::<roomkit_ai::ProviderError>();
        let kind = if provider.is_some() {
            "ProviderError"
        } else {
            "ReasoningError"
        };
        if provider.is_some_and(|e| transient(e.status_code)) {
            tracing::warn!(session_id = %entry.session.id, backend, %error, "reasoning delegation failed");
        } else {
            tracing::error!(session_id = %entry.session.id, backend, %error, "reasoning delegation failed");
        }
        if let Some(wiring) = lock(&self.wiring).clone() {
            wiring.voice_session_error(
                &entry.session,
                backend,
                "reasoning",
                kind.into(),
                error.to_string(),
            );
        }
    }

    async fn speak_fallback(&self, entry: &Entry, id: &str, text: &str) {
        let mut ending = entry.ending.subscribe();
        tokio::select! {
            _ = ending.wait_for(|end| *end) => {},
            result = self.delegation_output(entry,id,text,true) => {
                if let Err(error) = result { tracing::warn!(%error,"could not deliver the spoken fallback"); }
            }
        }
    }

    async fn relay(
        &self,
        entry: &Entry,
        id: &str,
        access: BackendTools,
        handover: Handover,
        backend: &dyn ReasoningBackend,
    ) -> Result<Option<&'static str>, ChannelError> {
        let Some((first, transcript)) = handover.transcript().await else {
            return Ok(Some(NO_QUESTION));
        };
        let request = self
            .prepare_request(entry, id, first, transcript, &access)
            .await?;
        if !entry.live() {
            return Ok(None);
        }
        let mut stream = backend.run(request);
        handover.delivered();
        drop(handover);
        let mut answered = false;
        while let Some(output) = stream.next().await {
            let output = output?;
            if !entry.live() {
                return Ok(None);
            }
            let text = without_mark_copies(output.text.trim());
            if !text.is_empty() {
                self.delegation_output(entry, id, &text, output.spoken)
                    .await?;
                answered = true;
            }
        }
        Ok((!answered).then_some(NO_ANSWER))
    }

    async fn prepare_request(
        &self,
        entry: &Entry,
        id: &str,
        first: bool,
        transcript: Vec<crate::TranscriptLine>,
        access: &BackendTools,
    ) -> Result<ReasoningRequest, ChannelError> {
        let wiring = lock(&self.wiring).clone();
        let role = match wiring {
            Some(wiring) => wiring.voice_participant_role(&entry.session).await?,
            None => None,
        };
        let policy = lock(&self.options).tool_policy.clone();
        let policy = policy.as_ref().map(|p| p.resolve(role)).transpose()?;
        let (tools, unavailable) = {
            let catalogue = self.session_catalogue(entry);
            let mut permitted = Vec::new();
            let mut unavailable = std::collections::BTreeMap::new();
            for tool in &catalogue.tools {
                let Some(name) = crate::search::name(tool) else {
                    continue;
                };
                if let Some(why) = catalogue.application_refusal(name, policy.as_deref(), false) {
                    unavailable.insert(name.to_owned(), why);
                } else {
                    permitted.push(tool.clone());
                }
            }
            (permitted, unavailable)
        };
        let mut request = ReasoningRequest {
            tools,
            unavailable,
            participant_role: role.map(str::to_owned),
            ..ReasoningRequest::new(Arc::clone(&entry.session), id, transcript, first)
        };
        access.wire(&mut request);
        Ok(request)
    }

    async fn delegation_output(
        &self,
        entry: &Entry,
        id: &str,
        text: &str,
        spoken: bool,
    ) -> Result<(), ChannelError> {
        let expected = spoken.then(|| {
            let generation = lock(&entry.calls).expect_answer();
            entry.flows.update_idle(entry);
            ExpectAnswer {
                entry,
                generation,
                pending: true,
            }
        });
        let result = self
            .provider
            .submit_delegation_output(&entry.session, id, text, spoken)
            .await;
        if let Some(mut expected) = expected {
            expected.pending = result.is_err();
        }
        result
    }
}

struct Running(Arc<Entry>, BackendTools);
impl Drop for Running {
    fn drop(&mut self) {
        self.1.close();
        self.0.delegations.finished(&self.1);
        self.0.flows.update_idle(&self.0);
    }
}

struct ExpectAnswer<'a> {
    entry: &'a Entry,
    generation: u64,
    pending: bool,
}
impl Drop for ExpectAnswer<'_> {
    fn drop(&mut self) {
        if self.pending {
            lock(&self.entry.calls).withdraw(self.generation);
            self.entry.flows.update_idle(self.entry);
        }
    }
}

fn transient(status: Option<u16>) -> bool {
    status.is_none_or(|code| code != 404 && code < 500)
}

#[cfg(test)]
mod tests {
    #[test]
    fn reasoning_provider_errors_use_the_reference_severity() {
        assert!(super::transient(None));
        assert!(super::transient(Some(429)));
        assert!(!super::transient(Some(404)));
        assert!(!super::transient(Some(503)));
    }
}
