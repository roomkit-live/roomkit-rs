//! A message arriving from outside the framework (RFC §5.12).

use serde::{Deserialize, Serialize};
use std::{any::Any, sync::Arc};

use super::{ChannelId, EventContent, EventId, EventReport, EventType, Metadata, Visibility};

/// A local connection carried through admission (§5.12). Clones refer to the
/// same transport object. A wire message cannot manufacture a connection.
#[derive(Clone)]
pub struct InboundSession(Arc<dyn Any + Send + Sync>);

impl InboundSession {
    /// Share the original transport connection with the receiving channel.
    pub fn new<T: Any + Send + Sync>(session: Arc<T>) -> Self {
        Self(session)
    }

    /// Recover this channel's connection type, or none for a different transport.
    pub fn downcast<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.0).downcast().ok()
    }
}

impl std::fmt::Debug for InboundSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InboundSession").finish_non_exhaustive()
    }
}

impl PartialEq for InboundSession {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for InboundSession {}

/// The normalized form of a message arriving from outside (RFC §5.12).
///
/// The room, when the caller knows it, is passed beside the message rather
/// than in it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboundMessage {
    /// The registered channel the message arrived on.
    pub channel_id: ChannelId,
    /// The sender's address: a phone number, an email address, a user id.
    /// The pipeline writes it in its channel's form before anything reads it
    /// (RFC §5.7, §10.1 step 1).
    pub sender_id: String,
    /// The parsed content.
    pub content: EventContent,
    /// The event type: `message`, `system` for a session start,
    /// `instruction` (RFC §10.1.1), or `report` (RFC §10.1.2), which a
    /// message carrying a report is committed as whatever it names.
    #[serde(default)]
    pub event_type: EventType,
    /// The provider's reference.
    #[serde(default)]
    pub external_id: Option<String>,
    /// The provider's native thread reference, passed through to it.
    #[serde(default)]
    pub thread_id: Option<String>,
    /// The in-app thread: the event this message replies to; the pipeline
    /// stores its thread's root (RFC §10.1 step 8).
    #[serde(default)]
    pub parent_event_id: Option<EventId>,
    /// The key that prevents a duplicate (RFC §13.4).
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// The provider's original payload.
    #[serde(default)]
    pub raw_payload: Metadata,
    /// The provider's message id.
    #[serde(default)]
    pub provider_message_id: Option<String>,
    /// Extra data.
    #[serde(default)]
    pub metadata: Metadata,
    /// A live session to connect after admission. Never stored or transmitted.
    #[serde(skip)]
    pub session: Option<InboundSession>,
    /// Who may see the event (RFC §7.3).
    #[serde(default)]
    pub visibility: Visibility,
    /// The intelligence channels asked to act; `None` for any eligible one
    /// (RFC §19.3).
    #[serde(default)]
    pub addressed_to: Option<Vec<ChannelId>>,
    /// Where the answers to the message may go; `None` for anywhere. Each
    /// response its event, or its instruction, gets keeps the visibility its
    /// channel gave it within this one, then its commit narrows it to its
    /// source binding's (RFC §5.12, §7.3, gap G-073); an answer to that
    /// response is not restricted. Never `internal`, which only the
    /// framework writes (gap G-041).
    #[serde(default)]
    pub response_visibility: Option<Visibility>,
    /// The chain the message continues (RFC §8.3).
    #[serde(default)]
    pub chain_depth: u32,
    /// For an instruction only: the turn reads nothing of the room (RFC
    /// §10.1.1).
    #[serde(default)]
    pub standalone: bool,
    /// What happened outside the conversation (RFC §10.1.2): the message is
    /// committed as a `report` event, shown to the room, which the agents
    /// it addresses judge, their speak policy consulted. A `message` or a
    /// `report` only.
    #[serde(default)]
    pub report: Option<EventReport>,
    /// A report shown to the room and read by no agent (RFC §10.1.2 rule
    /// 4): committed for the transports alone. Reports only.
    #[serde(default)]
    pub silent: bool,
    /// The caller's name for the message's delivery while it is in flight;
    /// never stored (RFC §10.1).
    #[serde(default)]
    pub delivery_key: Option<String>,
}

impl InboundMessage {
    /// A message with the RFC defaults: a `message` event visible to all.
    pub fn new(
        channel_id: ChannelId,
        sender_id: impl Into<String>,
        content: impl Into<EventContent>,
    ) -> Self {
        Self {
            channel_id,
            sender_id: sender_id.into(),
            content: content.into(),
            event_type: EventType::Message,
            external_id: None,
            thread_id: None,
            parent_event_id: None,
            idempotency_key: None,
            raw_payload: Metadata::new(),
            provider_message_id: None,
            metadata: Metadata::new(),
            session: None,
            visibility: Visibility::All,
            addressed_to: None,
            response_visibility: None,
            chain_depth: 0,
            standalone: false,
            report: None,
            silent: false,
            delivery_key: None,
        }
    }
}
