//! Event-driven inputs selected by the host (RFC §6.5).
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::model::{ChannelId, DeliveryError, InboundMessage, RoomId, Timestamp};
use crate::{DeliveryStrategy, InMemoryStore, InboundResult, RoomKitError};

/// Future returned by the asynchronous source interface.
pub type SourceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Callback handed to a running source. Copies belong to the same attachment.
#[derive(Clone)]
pub struct EmitCallback {
    pub(crate) send: Arc<
        dyn Fn(InboundMessage) -> SourceFuture<'static, Result<InboundResult, RoomKitError>>
            + Send
            + Sync,
    >,
    pub(crate) status: Arc<dyn Fn(SourceStatus, Option<String>) + Send + Sync>,
}

impl EmitCallback {
    /// Submits a message and waits for its inbound or delivery result.
    ///
    /// # Errors
    /// Returns the underlying kit error if submission fails.
    pub async fn emit(&self, message: InboundMessage) -> Result<InboundResult, RoomKitError> {
        (self.send)(message).await
    }

    /// Reports a connection transition to the kit (RFC §8.2).
    pub fn set_status(&self, status: SourceStatus, error: Option<String>) {
        (self.status)(status, error);
    }
}

impl fmt::Debug for EmitCallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmitCallback").finish_non_exhaustive()
    }
}

/// Connection state reported by a source.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceStatus {
    /// The source is stopped.
    #[default]
    Stopped,
    /// Opening the first connection.
    Connecting,
    /// Ready to receive events.
    Connected,
    /// Opening a replacement connection.
    Reconnecting,
    /// The source failed.
    Error,
}

/// Health of an event source.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceHealth {
    /// Current connection state.
    pub status: SourceStatus,
    /// When the connection was established.
    pub connected_at: Option<Timestamp>,
    /// When the last message was received.
    pub last_message_at: Option<Timestamp>,
    /// Messages received by the source.
    pub messages_received: u64,
    /// The most recent failure.
    pub error: Option<String>,
    /// Additional diagnostics from the provider.
    pub metadata: BTreeMap<String, String>,
}

/// A host's asynchronous source. Returning from start ends the attachment;
/// an error applies the configured restart policy.
pub trait SourceProvider: Send + Sync + 'static {
    /// Authoritative name stamped on reports.
    fn name(&self) -> &str;
    /// Runs until stopped, disconnected or finished.
    fn start(&self, emit: EmitCallback) -> SourceFuture<'_, Result<(), String>>;
    /// Stops the provider and releases its resources.
    fn stop(&self) -> SourceFuture<'_, Result<(), String>>;
    /// Whether the kit maintains the reported status through failures between runs.
    fn tracks_status(&self) -> bool {
        false
    }
    /// Connection state for a provider managing its own status.
    fn status(&self) -> SourceStatus {
        SourceStatus::Stopped
    }
    /// Provider-specific health counters and timestamps.
    fn healthcheck(&self) -> SourceFuture<'_, Result<SourceHealth, String>> {
        Box::pin(async {
            Ok(SourceHealth {
                status: self.status(),
                ..Default::default()
            })
        })
    }
}

/// Destination and publication policy for an observation.
pub struct SourceDelivery<S = InMemoryStore> {
    /// Room receiving the report.
    pub room_id: RoomId,
    /// Intelligence channels asked to consider the report.
    pub addressed_to: Option<Vec<ChannelId>>,
    /// Transport override.
    pub channel_id: Option<ChannelId>,
    /// Exact realtime session, when requested.
    pub session_id: Option<String>,
    /// Strategy override for this publication.
    pub strategy: Option<Arc<dyn DeliveryStrategy<S>>>,
    /// Show the report on the transport without opening an agent turn.
    pub silent: bool,
}

impl<S> Clone for SourceDelivery<S> {
    fn clone(&self) -> Self {
        Self {
            room_id: self.room_id.clone(),
            addressed_to: self.addressed_to.clone(),
            channel_id: self.channel_id.clone(),
            session_id: self.session_id.clone(),
            strategy: self.strategy.clone(),
            silent: self.silent,
        }
    }
}

impl<S> fmt::Debug for SourceDelivery<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceDelivery")
            .field("room_id", &self.room_id)
            .field("addressed_to", &self.addressed_to)
            .field("channel_id", &self.channel_id)
            .field("session_id", &self.session_id)
            .field("silent", &self.silent)
            .finish_non_exhaustive()
    }
}

impl<S> SourceDelivery<S> {
    /// Uses the room's normal delivery strategy and transport.
    pub fn new(room_id: RoomId) -> Self {
        Self {
            room_id,
            addressed_to: None,
            channel_id: None,
            session_id: None,
            strategy: None,
            silent: false,
        }
    }
}

/// Per-message host decision. None declines a single observation.
pub type SourceDecision<S = InMemoryStore> = Arc<
    dyn Fn(
            InboundMessage,
        ) -> SourceFuture<'static, Result<Option<SourceDelivery<S>>, DeliveryError>>
        + Send
        + Sync,
>;

/// Fixed destination or a per-message decision (RFC §6.5).
pub enum SourceRouting<S = InMemoryStore> {
    /// Deliver all observations alike.
    Fixed(SourceDelivery<S>),
    /// Ask the host separately for each observation.
    Decide(SourceDecision<S>),
}

impl<S> fmt::Debug for SourceRouting<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fixed(route) => f.debug_tuple("Fixed").field(route).finish(),
            Self::Decide(_) => f.write_str("Decide(..)"),
        }
    }
}

/// Options for attaching an event source, with the Python defaults.
#[derive(Debug)]
pub struct AttachSourceOptions<S = InMemoryStore> {
    /// Restart after failure.
    pub auto_restart: bool,
    /// First delay after failure.
    pub restart_delay: Duration,
    /// Maximum exponential backoff.
    pub max_restart_delay: Duration,
    /// Stop retrying after this many consecutive failures.
    pub max_restart_attempts: Option<u64>,
    /// Maximum simultaneous emissions from this attachment.
    pub max_concurrent_emits: Option<usize>,
    /// None routes messages through the ordinary inbound pipeline.
    pub delivery: Option<SourceRouting<S>>,
}

impl<S> Default for AttachSourceOptions<S> {
    fn default() -> Self {
        Self {
            auto_restart: true,
            restart_delay: Duration::from_secs(5),
            max_restart_delay: Duration::from_secs(300),
            max_restart_attempts: None,
            max_concurrent_emits: Some(10),
            delivery: None,
        }
    }
}
