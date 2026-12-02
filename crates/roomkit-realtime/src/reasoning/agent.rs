//! An AI channel driving its normal tool loop inside a voice delegation.
mod history;
mod tools;
use super::{
    ReasoningBackend, ReasoningOutput, ReasoningRequest, ReasoningStream,
    RenderTranscriptRequestOptions, render_transcript_request,
};
use crate::mock::lock;
use futures_util::{StreamExt, TryStreamExt, stream};
use history::{Conversation, TurnHistory};
use roomkit::{
    Channel, ChannelError,
    model::{ChannelId, LoopEndReason},
    voice::VoiceFuture,
};
use roomkit_ai::{AiChannel, AiChannelOptions, AiProvider, DrivenTurn, DrivenTurnEvent};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

/// Options for delegating to an existing AI agent.
#[derive(Clone, Copy, Debug, Default)]
pub struct AgentReasoningBackendOptions {
    /// Whether the voice provider speaks intermediate progress.
    pub spoken_progress: bool,
}

/// An application-owned AI agent serving voice delegations through the session's tool gate.
pub struct AgentReasoningBackend<P> {
    agent: AiChannel<P>,
    spoken_progress: bool,
    sessions: Mutex<HashMap<String, Arc<Conversation>>>,
}

impl<P> std::fmt::Debug for AgentReasoningBackend<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentReasoningBackend")
            .field("spoken_progress", &self.spoken_progress)
            .finish_non_exhaustive()
    }
}

impl<P: AiProvider> AgentReasoningBackend<P> {
    /// Take an agent that serves the session's tools; progress is silent by default.
    ///
    /// # Errors
    /// Returns an error if the agent has another host or carries tools that bypass this session.
    pub fn new(
        agent: AiChannel<P>,
        options: AgentReasoningBackendOptions,
    ) -> Result<Self, ChannelError> {
        agent.claim_realtime_backend()?;
        Ok(Self {
            agent,
            spoken_progress: options.spoken_progress,
            sessions: Mutex::default(),
        })
    }
    /// The agent executing each handover.
    pub fn agent(&self) -> &AiChannel<P> {
        &self.agent
    }
    /// The model behind the agent, when its router does not choose one per turn.
    pub fn provider(&self) -> Option<&P> {
        self.agent.provider()
    }
}

impl<P: AiProvider> ReasoningBackend for AgentReasoningBackend<P> {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        let session = Arc::clone(
            lock(&self.sessions)
                .entry(request.session.id.clone())
                .or_default(),
        );
        let prepared = async move {
            let transcript = render_transcript_request(
                &request.transcript,
                request.first,
                &RenderTranscriptRequestOptions::default(),
            );
            let serial = session.reserve().await;
            let tools = Arc::new(tools::Relay { request });
            let input = DrivenTurn {
                room_id: tools.request.session.room_id.clone(),
                participant_role: tools.request.participant_role.clone(),
                prior: session.prior(),
                transcript: transcript.clone(),
                observer: Arc::<tools::Relay>::clone(&tools),
                tools: tools.definitions(),
                unavailable: tools.request.unavailable.clone(),
                handler: tools.handler(),
            };
            let events = self.agent.driven_turn(input).await?;
            let state = Turn {
                events: Box::pin(events),
                history: TurnHistory::begin(session, transcript, serial),
                tools,
                spoken_progress: self.spoken_progress,
                ended: false,
            };
            Ok::<_, ChannelError>(stream::try_unfold(state, Turn::output))
        };
        Box::pin(stream::once(prepared).try_flatten())
    }
    fn served_names(&self) -> BTreeSet<String> {
        self.agent.own_tool_names().into_iter().collect()
    }
    fn session_ended<'a>(&'a self, id: &'a str) -> VoiceFuture<'a> {
        Box::pin(async move {
            lock(&self.sessions).remove(id);
            Ok(())
        })
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async {
            self.agent.close().await;
            lock(&self.sessions).clear();
            Ok(())
        })
    }
}

struct Turn<S> {
    events: std::pin::Pin<Box<S>>,
    history: TurnHistory,
    tools: Arc<tools::Relay>,
    spoken_progress: bool,
    ended: bool,
}
impl<S: futures_core::Stream<Item = Result<DrivenTurnEvent, ChannelError>>> Turn<S> {
    async fn output(mut self) -> Result<Option<(ReasoningOutput, Self)>, ChannelError> {
        if self.ended {
            return Ok(None);
        }
        while let Some(event) = self.events.next().await {
            match event? {
                DrivenTurnEvent::Text(s) => self.history.text(&s),
                DrivenTurnEvent::ToolStart(call) => {
                    let progress = self.history.start(call);
                    if let Some(output) = self.progress(progress) {
                        return Ok(Some((output, self)));
                    }
                }
                DrivenTurnEvent::ToolEnd {
                    call,
                    outcome,
                    result,
                } => {
                    self.history.result(&call.id, outcome, &result);
                }
                DrivenTurnEvent::History(messages) => self.history.commit(messages),
                DrivenTurnEvent::SegmentBreak => {
                    let progress = self.history.segment();
                    if let Some(output) = self.progress(progress) {
                        return Ok(Some((output, self)));
                    }
                }
                DrivenTurnEvent::End(reason) => {
                    self.ended = true;
                    if reason != LoopEndReason::Completed {
                        return Err(self.interrupted(Some(reason)));
                    }
                    let answer = self.history.answer();
                    if answer.is_empty() {
                        return Ok(None);
                    }
                    return Ok(Some((
                        ReasoningOutput {
                            is_final: true,
                            ..ReasoningOutput::new(answer)
                        },
                        self,
                    )));
                }
            }
        }
        Err(self.interrupted(None))
    }
    fn progress(&self, text: String) -> Option<ReasoningOutput> {
        (!text.is_empty()).then(|| ReasoningOutput {
            spoken: self.spoken_progress,
            ..ReasoningOutput::new(text)
        })
    }
    fn interrupted(&self, reason: Option<LoopEndReason>) -> ChannelError {
        let reason = reason.map(|r| r.to_string());
        Box::new(super::ReasoningCutShortError::new(
            self.tools.request.delegation_id.clone(),
            reason,
        ))
    }
}

/// A text provider installed as the reasoning agent for voice delegations.
#[derive(Debug)]
pub struct AIProviderReasoningBackend<P>(AgentReasoningBackend<P>);

/// Configuration of the agent built around a text provider.
#[derive(Clone, Debug)]
pub struct AIProviderReasoningBackendOptions {
    /// Instructions sent to the reasoning model.
    pub system_prompt: Option<String>,
    /// Allowed rounds of tool calls per delegation.
    pub max_tool_rounds: u32,
    /// Sampling temperature, or the AI channel's default.
    pub temperature: Option<f64>,
    /// Whether the voice provider speaks intermediate progress.
    pub spoken_progress: bool,
}
impl Default for AIProviderReasoningBackendOptions {
    fn default() -> Self {
        Self {
            system_prompt: None,
            max_tool_rounds: 5,
            temperature: None,
            spoken_progress: false,
        }
    }
}
impl<P: AiProvider> AIProviderReasoningBackend<P> {
    /// Build the default reasoning agent for this provider.
    ///
    /// # Errors
    /// Returns the AI channel's configuration error.
    pub fn new(
        provider: P,
        options: AIProviderReasoningBackendOptions,
    ) -> Result<Self, ChannelError> {
        let defaults = AiChannelOptions::default();
        let settings = AiChannelOptions {
            system_prompt: options.system_prompt,
            max_tool_rounds: options.max_tool_rounds,
            temperature: options.temperature.unwrap_or(defaults.temperature),
            tool_search: Some(false),
            ..defaults
        };
        let agent = AiChannel::new(ChannelId::new("reasoning-backend")?, provider, settings)?;
        Ok(Self(AgentReasoningBackend::new(
            agent,
            AgentReasoningBackendOptions {
                spoken_progress: options.spoken_progress,
            },
        )?))
    }
    /// The wrapped reasoning agent.
    pub fn agent(&self) -> &AiChannel<P> {
        self.0.agent()
    }
    /// The text provider serving the agent.
    pub fn provider(&self) -> Option<&P> {
        self.0.provider()
    }
}
impl<P: AiProvider> ReasoningBackend for AIProviderReasoningBackend<P> {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        self.0.run(request)
    }
    fn served_names(&self) -> BTreeSet<String> {
        self.0.served_names()
    }
    fn session_ended<'a>(&'a self, id: &'a str) -> VoiceFuture<'a> {
        self.0.session_ended(id)
    }
    fn close(&self) -> VoiceFuture<'_> {
        self.0.close()
    }
}
