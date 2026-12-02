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
        entry.delegations.running.send_modify(|n| *n += 1);
        entry.flows.update_idle(entry);
        let (channel, active) = (Arc::clone(self), Arc::clone(entry));
        entry.runtime.spawn(TurnWiring::within_voice_transcript(depth, async move {
            let _running = Running(Arc::clone(&active));
            let tools = BackendTools::new(&channel, &active, &id);
            let relay = async {
                match (backend, handover) {
                    (Some(backend), Some(handover)) => channel.relay(&active, &id, tools.clone(), handover, &*backend).await,
                    _ => Ok(Some(NO_BACKEND)),
                }
            };
            let fallback = tokio::select! {
                biased;
                result = tokio::time::timeout(timeout, relay) => channel.fallback(&active,result),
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
                let wiring = lock(&self.wiring).clone();
                if entry.live()
                    && !error.is::<roomkit::TurnCutShortError>()
                    && let Some(wiring) = wiring
                {
                    wiring.voice_session_error(
                        &entry.session,
                        self.provider.name(),
                        "reasoning",
                        "ReasoningError".into(),
                        error.to_string(),
                    );
                }
                Some(FAILURE)
            }
            Err(_) => Some(TIMEOUT),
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
            let catalogue = lock(&entry.tools);
            let mut permitted = Vec::new();
            let mut unavailable = std::collections::BTreeMap::new();
            for tool in &catalogue.tools {
                let Some(name) = crate::search::name(tool) else {
                    continue;
                };
                if let Some(why) = catalogue.backend_refusal(name, policy.as_deref()) {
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

struct Running(Arc<Entry>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.delegations.running.send_modify(|n| *n -= 1);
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
