//! The room reads and outlets an executor gives the channels it wires (RFC §10.6.2).
mod emitter;
mod inputs;
pub use emitter::{EmitOptions, FrameworkEmitter};
mod direct;
pub use direct::DirectPrompt;
mod hooks;
mod kit;
pub use hooks::ChannelTurnHooks;
mod loaders;
mod plan;
mod realtime;
mod rows;
pub use realtime::TurnRealtime;
mod worker;
pub(crate) use kit::KitWiringEnv;
pub(crate) use worker::WorkerWiringEnv;

use super::{TurnFuture, TurnRequest};
use crate::model::{ChannelId, Metadata, RoomContext, RoomEvent, RoomId, Timestamp};
use crate::realtime::{EphemeralEvent, RealtimeBackend};
use crate::{Channel, HookTrigger, RoomKitError};
use std::sync::Arc;

/// Room data available to an executor independently of its transport.
/// A kit reads its store. A separate worker reads its owner's request and link.
pub trait WiringEnv: Send + Sync + 'static {
    /// Read the current room for a hook. The caller may already have loaded its history.
    fn context<'a>(
        &'a self,
        room_id: &'a RoomId,
        carrying: Option<&'a RoomContext>,
    ) -> TurnFuture<'a, Result<RoomContext, RoomKitError>>;
    /// Read the room for a tool handler that runs outside a turn.
    #[doc(hidden)]
    fn tool_room<'a>(
        &'a self,
        room: &'a RoomId,
    ) -> TurnFuture<'a, Result<Option<crate::model::Room>, RoomKitError>> {
        Box::pin(async move { Ok(Some(self.context(room, None).await?.room)) })
    }
    /// Read this channel's latest tool-call rows, returned oldest first.
    fn tool_rows<'a>(
        &'a self,
        room_id: &'a RoomId,
        channel_id: &'a ChannelId,
        limit: u64,
    ) -> TurnFuture<'a, Result<Vec<RoomEvent>, RoomKitError>>;
    /// Read the first page of this channel's tool and instruction rows after a position.
    fn history_rows<'a>(
        &'a self,
        room_id: &'a RoomId,
        channel_id: &'a ChannelId,
        after_index: Option<u64>,
        limit: u64,
    ) -> TurnFuture<'a, Result<Vec<RoomEvent>, RoomKitError>>;
    /// The last message index before this position, or none if no earlier message is available.
    fn message_before<'a>(
        &'a self,
        room_id: &'a RoomId,
        index: u64,
    ) -> TurnFuture<'a, Result<Option<u64>, RoomKitError>>;
    /// Whether an authoritative binding currently lets this channel write to
    /// all in this incarnation of the room. A cached turn snapshot cannot
    /// grant this permission. Hosts without a live reader suppress publication.
    fn can_publish_direct<'a>(
        &'a self,
        _room_id: &'a RoomId,
        _channel_id: &'a ChannelId,
        _created_at: Timestamp,
    ) -> TurnFuture<'a, bool> {
        Box::pin(async { false })
    }
    /// Resolve a media reference on the host serving this turn.
    fn media_resolver(&self) -> Option<crate::MediaResolver> {
        None
    }
    /// Read the attachments this host associates with an event.
    fn attached_media(&self) -> Option<crate::AttachedMedia> {
        None
    }
    /// The backend for publications made outside a turn.
    fn realtime(&self) -> Option<Arc<dyn RealtimeBackend>> {
        None
    }
    /// Return the current application callback for a framework event emitted outside a turn.
    fn emitter(&self) -> Option<FrameworkEmitter> {
        None
    }
    /// Creation mark used to scope a publication to the right incarnation of its room.
    fn room_mark<'a>(&'a self, _room_id: &'a RoomId) -> TurnFuture<'a, Option<Timestamp>> {
        Box::pin(async { None })
    }
    /// Remember what a turn of an admitted organization brings.
    fn turn_started(&self, _request: &TurnRequest) {}
    /// Release conversation data when a channel detaches.
    fn room_left(&self, _room_id: &RoomId, _channel_id: &ChannelId) {}
    /// Latest camera note from this environment outside a turn (RFC §12.8.7).
    fn room_vision(&self, _context: &RoomContext) -> Option<String> {
        None
    }
    /// Background tasks known to this environment outside a turn.
    fn room_tasks<'a>(
        &'a self,
        _room_id: &'a RoomId,
    ) -> TurnFuture<'a, Result<Vec<Metadata>, RoomKitError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

/// A snapshot of the environment selected for wiring channels on an executor.
#[derive(Clone)]
pub struct TurnWiring {
    pub(crate) kit: Arc<dyn crate::turn::TurnKit>,
    pub(crate) kit_defaults: bool,
    /// Reads and outlets supplied by the host.
    pub env: Arc<dyn WiringEnv>,
}

impl std::fmt::Debug for TurnWiring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TurnWiring").finish_non_exhaustive()
    }
}

impl TurnWiring {
    pub(crate) fn for_kit<S: crate::ConversationStore>(
        kit: std::sync::Weak<crate::kit::Inner<S>>,
    ) -> Self {
        Self {
            kit_defaults: true,
            env: Arc::new(KitWiringEnv(std::sync::Weak::clone(&kit))),
            kit: Arc::new(kit),
        }
    }

    /// Give an external handler the executor's gate and reporting hooks.
    pub fn wire_external_tool_handler(
        &self,
        channel_id: &ChannelId,
        handler: &crate::external_tools::ExternalToolBridge,
    ) {
        self.kit
            .wire_external_tools(channel_id, handler, self.clone());
    }

    /// Wire the channel's callbacks and its input handler before registration.
    ///
    /// # Errors
    /// A human-input handler closed as a whole refuses new registrations.
    pub fn wire(&self, channel: &impl Channel) -> Result<(), RoomKitError> {
        self.bind(
            channel,
            &channel.channel_id(),
            channel.human_input_handler(),
        )
    }

    pub(crate) fn bind(
        &self,
        channel: &dyn crate::channel::DynChannel,
        id: &ChannelId,
        input: Option<crate::human_input::HumanInputHandler>,
    ) -> Result<(), RoomKitError> {
        channel.set_turn_wiring(self.clone());
        if let Some(handler) = channel.external_tool_bridge() {
            self.wire_external_tool_handler(id, &handler);
        }
        if let Some(publication) = channel.channel_publication() {
            publication.wire_to(self.clone());
        }
        if let Some(handler) = input {
            let registration = handler.register(id.as_str())?;
            channel.human_input_registered(registration);
            self.kit.wire_human_input(id, &handler, self.clone());
        }
        Ok(())
    }

    /// Read the hook's room. A failed read leaves the hook without a context.
    pub async fn hook_context(
        &self,
        room_id: &RoomId,
        trigger: HookTrigger,
        carrying: Option<&RoomContext>,
    ) -> Option<RoomContext> {
        match self.env.context(room_id, carrying).await {
            Ok(context) => Some(context),
            Err(error) => {
                tracing::warn!(room = %room_id, ?trigger, %error, "could not build the room context for a turn hook");
                None
            }
        }
    }

    /// Publish an event to its room, through the owner of the current turn when available.
    pub(crate) async fn publish_to_room(&self, event: EphemeralEvent) {
        if let Some(host) = crate::turn::turn_in_scope() {
            host.publish_from_channel(event);
        } else if let Some(prompt) = DirectPrompt::current() {
            prompt.publish(self, event).await;
        } else {
            self.publish_outside(event).await;
        }
    }

    pub(crate) async fn publish_outside(&self, event: EphemeralEvent) {
        let room = event.room_id.clone();
        if let Err(error) = self
            .realtime()
            .outside_room(&room, event, DirectPrompt::current().as_ref())
            .await
        {
            tracing::debug!(%room, %error, "publishing a channel notification failed");
        }
    }

    /// Background tasks as read by a text channel's notes.
    ///
    /// # Errors
    /// Propagates failure to read the room's tasks.
    #[doc(hidden)]
    pub async fn room_tasks(&self, room: &RoomId) -> Result<Vec<Metadata>, RoomKitError> {
        if let Some(host) = crate::current_turn_host().filter(crate::TurnHost::open) {
            return host.room_tasks().await;
        }
        self.env.room_tasks(room).await
    }
}
