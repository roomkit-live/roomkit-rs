//! Running the agent's tool loop with a conversation and catalogue handed to it by another channel.
use super::{AiChannel, AiProvider, Channel, ChannelError, RoomContext, RoomEvent, TurnHostTools};
use crate::provider::AiMessage;
use crate::tool_loop::TurnItem;
use crate::tools::{ToolEntry, ToolHandler, served_by};
use futures_core::Stream;
use roomkit::TurnRecord;
use roomkit::model::{
    ChannelBinding, ChannelType, LoopEndReason, Metadata, Room, RoomId, ToolCall, ToolCallOutcome,
};
use roomkit_core::rules::transcript::Message;
use std::sync::{Arc, Mutex, PoisonError};
use std::{collections::BTreeMap, future::poll_fn, pin::Pin};

/// One standalone generation on an agent with a catalogue supplied by the caller.
#[doc(hidden)]
#[derive(Debug)]
pub struct DrivenTurn {
    /// Room that owns the conversation.
    pub room_id: RoomId,
    /// Role whose policy is resolved for this turn.
    pub participant_role: Option<String>,
    /// Model-visible messages from preceding delegations.
    pub prior: Vec<AiMessage>,
    /// The current user request.
    pub transcript: String,
    /// Settled calls owned by the voice session.
    pub observer: Arc<dyn DrivenTurnObserver>,
    /// Function definitions served through the supplied handler.
    pub tools: Vec<Metadata>,
    /// Why a known tool could not be offered at handover.
    pub unavailable: BTreeMap<String, String>,
    /// Application gate serving a call admitted by the agent.
    pub handler: ToolHandler,
}

/// Items a host needs to present a driven turn and retain its conversation.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub enum DrivenTurnEvent {
    /// A text delta.
    Text(String),
    /// A tool call the model started.
    ToolStart(ToolCall),
    /// A tool call's result for the next generation.
    ToolEnd {
        /// The model's call and settled arguments.
        call: ToolCall,
        /// The outcome the model reads.
        outcome: ToolCallOutcome,
        /// The text returned to the model.
        result: String,
    },
    /// Complete messages from this delegation, including provider-owned content.
    History(Vec<AiMessage>),
    /// The next text is a separate segment.
    SegmentBreak,
    /// The tool loop has ended.
    End(LoopEndReason),
}

/// Receives outcomes of calls the session gate did not execute.
#[doc(hidden)]
pub trait DrivenTurnObserver: std::fmt::Debug + Send + Sync {
    /// Relay the outcome to the session's observers.
    fn report(
        &self,
        report: roomkit::ToolCallReport,
        provider_served: bool,
    ) -> roomkit::voice::VoiceFuture<'static>;
}

#[derive(Clone, Debug)]
pub(crate) struct DrivenHost {
    pub(crate) observer: Arc<dyn DrivenTurnObserver>,
    pub(crate) history: Arc<Mutex<Option<Vec<AiMessage>>>>,
}

impl DrivenHost {
    /// The channel tracks the report independently so a cut during an observer's await
    /// still lets it finish and channel close can join it.
    pub(crate) async fn report(
        &self,
        report: &roomkit::ToolCallReport,
        provider_served: bool,
        entry: &crate::tools::Occurrence,
        tracker: &Arc<crate::shutdown::Reports>,
    ) {
        if (!provider_served && report.outcome == Some(ToolCallOutcome::Served)) || !entry.claim() {
            return;
        }
        let (finished, waiting) = tokio::sync::oneshot::channel();
        let work = self.observer.report(report.clone(), provider_served);
        tracker.prepare(Box::pin(async move {
            if let Err(error) = work.await {
                tracing::error!(%error, "Could not report a delegated tool call");
            }
            let _ = finished.send(());
        }))();
        let _ = waiting.await;
    }
}

impl DrivenTurn {
    /// Read the partial round preserved when a delegation was interrupted.
    pub fn read_partial(messages: &[Message]) -> Vec<AiMessage> {
        crate::provider::ai_messages(messages)
    }
}

impl<P: AiProvider> AiChannel<P> {
    /// Claim the channel and its provider for one voice backend, across all channel clones.
    ///
    /// # Errors
    /// Returns an error if another host owns the channel or its tools.
    #[doc(hidden)]
    pub fn claim_realtime_backend(&self) -> Result<(), ChannelError> {
        self.validate_realtime_backend()?;
        let mut owner = self.owner.write().unwrap_or_else(PoisonError::into_inner);
        if owner.wiring.is_some() || owner.reasoning_backend {
            return Err(format!(
                "Agent '{}' already serves a reasoning backend",
                self.channel_id
            )
            .into());
        }
        owner.reasoning_backend = true;
        Ok(())
    }

    /// Check that the host can own every tool supplied to this agent for a driven turn.
    ///
    /// # Errors
    /// An agent already registered with a kit or carrying host tools or unsupported
    /// features would execute calls outside the session's gate.
    #[doc(hidden)]
    fn validate_realtime_backend(&self) -> Result<(), ChannelError> {
        if self.turn_wiring().is_some() {
            return Err(format!("A reasoning backend's agent serves the voice session only; agent '{}' is registered with a kit", self.channel_id).into());
        }
        let features: Vec<_> = [
            (
                !self.extra_tools().is_empty() || self.tool_handler().is_some(),
                "tools",
            ),
            (self.skills.is_some(), "skills"),
            (self.human_input.is_some(), "a human-input handler"),
            (self.planner.is_some(), "planning"),
            (self.sandbox.is_some(), "a sandbox"),
            (
                self.external_tool_handler.is_some(),
                "an external tool handler",
            ),
            (self.host_tools.has_sources(), "tool sources"),
        ]
        .into_iter()
        .filter_map(|(present, name)| present.then_some(name))
        .collect();
        if features.is_empty() {
            return Ok(());
        }
        Err(format!("A reasoning backend's agent serves the voice session's tools only, through the voice channel's gate; agent '{}' carries {}", self.channel_id, features.join(", ")).into())
    }

    /// Run the normal agent loop over the host's own conversation and per-turn tools.
    ///
    /// # Errors
    /// Reports invalid room or tool settings, and generation failures through the stream.
    #[doc(hidden)]
    pub async fn driven_turn(
        &self,
        input: DrivenTurn,
    ) -> Result<
        impl Stream<Item = Result<DrivenTurnEvent, ChannelError>> + Send + use<P>,
        ChannelError,
    > {
        self.validate_realtime_backend()?;
        let host = session_tools(input.handler, input.tools)?;
        let binding = ChannelBinding::new(
            self.channel_id.clone(),
            input.room_id.clone(),
            ChannelType::AI,
        );
        let event = RoomEvent::new(
            input.room_id.clone(),
            self.source(),
            roomkit::model::TextContent::new(""),
        );
        let scope = crate::ToolTurnContextOptions {
            room_id: Some(input.room_id.clone()),
            ..Default::default()
        };
        let context = RoomContext::new(Room::new(input.room_id));
        let record = TurnRecord::default();
        let (mut looped, _, settings) = crate::tools::within_ai_turn(
            scope.clone(),
            self.prepare_loop(
                &event,
                &binding,
                context,
                record,
                input.participant_role.as_deref(),
                Some((host, &input.transcript)),
            ),
        )
        .await?;
        settings.validated()?;
        let driven = DrivenHost {
            observer: input.observer,
            history: Arc::default(),
        };
        looped.driven = Some(driven.clone());
        looped.adopted.messages = Some((input.prior, 0));
        looped.unavailable = input.unavailable;
        looped.bounds.tool_timeout = None;
        looped.bounds.tool_timeouts.clear();
        Ok(driven.events(looped, scope, input.transcript))
    }
}

fn session_tools(gate: ToolHandler, tools: Vec<Metadata>) -> Result<TurnHostTools, ChannelError> {
    let handler = ToolHandler::new(move |name, arguments| {
        crate::tools::claim_driven_tool();
        gate.call(name, arguments)
    });
    let (toolset, definitions) = served_by(
        Some(handler),
        tools.into_iter().map(ToolEntry::Schema).collect(),
    )?
    .ok_or("driven turn has no handler")?;
    Ok(TurnHostTools {
        tools: definitions
            .into_iter()
            .map(|tool| (tool, Some(0)))
            .collect(),
        sources: vec![toolset],
    })
}

impl DrivenHost {
    fn events(
        self,
        looped: crate::tool_loop::Loop,
        scope: crate::ToolTurnContextOptions,
        transcript: String,
    ) -> impl Stream<Item = Result<DrivenTurnEvent, ChannelError>> + Send {
        let record = looped.record.clone();
        crate::stream::items(move |out| {
            crate::tools::within_ai_turn(scope, async move {
                looped.resolve_tool_catalogue();
                let mut stream = record.scope_stream(looped.run(vec![Message::new(
                    roomkit_core::rules::transcript::Role::User,
                    transcript,
                )]));
                while let Some(item) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
                    let completed = self
                        .history
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(messages) = completed {
                        out.give(Ok(DrivenTurnEvent::History(messages))).await;
                    }
                    let event = match item {
                        Ok(TurnItem::Text(s)) => DrivenTurnEvent::Text(s),
                        Ok(TurnItem::ToolStart(call)) => DrivenTurnEvent::ToolStart(call),
                        Ok(TurnItem::ToolEnd(end)) => DrivenTurnEvent::ToolEnd {
                            call: end.call,
                            outcome: end.outcome,
                            result: end.result.as_text(),
                        },
                        Ok(TurnItem::SegmentBreak) => DrivenTurnEvent::SegmentBreak,
                        Ok(TurnItem::End(end)) => DrivenTurnEvent::End(end.reason),
                        Ok(
                            TurnItem::Thinking(_)
                            | TurnItem::Usage(_)
                            | TurnItem::InstructionRead(_),
                        ) => continue,
                        Err(err) => {
                            let error: ChannelError = Box::new(err);
                            out.give(Err(error)).await;
                            return;
                        }
                    };
                    out.give(Ok(event)).await;
                }
            })
        })
    }
}
