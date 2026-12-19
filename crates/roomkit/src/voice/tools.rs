//! Serve a channel's delegate tool and its room's strategy tools under the calling session.
use crate::{
    ConversationStore, OwnerToolAnswer, RoomKitError,
    model::{ChannelId, Metadata, RoomId},
    tasks::DelegateHandler,
    turn::OwnerCall,
    turns::{TurnWiring, wire::OwnerTool},
};
use serde_json::Value;
use std::sync::Arc;

fn no_call_room() -> OwnerToolAnswer {
    OwnerToolAnswer::Served(Value::String(
        r#"{"error": "This tool acts on the room of a tool call, and was called outside one"}"#
            .to_owned(),
    ))
}

impl OwnerCall {
    fn from_voice(arguments: Metadata) -> Result<Self, OwnerToolAnswer> {
        let ctx = crate::current_tool_call_scope()
            .ok_or_else(no_call_room)?
            .owner_context();
        let session = crate::get_current_voice_session().ok_or_else(no_call_room)?;
        Ok(Self {
            room_id: session.routing_room(),
            room_metadata: Arc::new(
                ctx.room
                    .as_ref()
                    .map(|room| room.metadata.clone())
                    .unwrap_or_default(),
            ),
            channel_id: session.routing_channel().clone(),
            tool_call_id: ctx.call.map(|call| call.tool_call_id).unwrap_or_default(),
            requester: ctx.requester,
            arguments,
        })
    }
}

/// A delegate tool set up directly on a channel, even before the channel joins its kit.
#[derive(Clone)]
pub struct VoiceDelegate {
    pub definition: Value,
    pub owner: usize,
    pub serve:
        Arc<dyn Fn(Metadata) -> crate::channel::BoxFuture<'static, OwnerToolAnswer> + Send + Sync>,
}

impl std::fmt::Debug for VoiceDelegate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VoiceDelegate")
            .field("definition", &self.definition)
            .finish_non_exhaustive()
    }
}

impl<S: ConversationStore> DelegateHandler<S> {
    /// Prepare the same checked definition and target restrictions used by text delegation.
    #[doc(hidden)]
    pub fn voice_delegate(
        &self,
        channel: ChannelId,
        tool: Option<Value>,
    ) -> Result<VoiceDelegate, RoomKitError> {
        let (definition, serve) = self.delegate_entry(channel, tool)?;
        let handler = self.clone();
        Ok(VoiceDelegate {
            owner: self.registration_owner(),
            definition,
            serve: Arc::new(move |arguments| {
                let call = OwnerCall::from_voice(arguments);
                let kit = handler.kit();
                let serve = Arc::clone(&serve);
                Box::pin(async move {
                    let call = match call {
                        Ok(call) => call,
                        Err(answer) => return answer,
                    };
                    match kit {
                        Ok(kit) => serve(kit, call).await,
                        Err(e) => OwnerToolAnswer::Failed {
                            kind: e.class_name(),
                            message: e.to_string(),
                        },
                    }
                })
            }),
        })
    }
}

impl TurnWiring {
    /// What already claims the name in any room on this channel.
    #[doc(hidden)]
    pub fn voice_tool_clash(&self, channel: &ChannelId, name: &str) -> Option<String> {
        self.kit.voice_tool_clash(channel, name)
    }

    /// Room-scoped declarations for the realtime session's catalogue.
    #[doc(hidden)]
    pub fn voice_owner_tools(&self, channel: &ChannelId, room: &RoomId) -> Vec<OwnerTool> {
        self.kit.owner_tools(channel, room)
    }

    /// Serve the tool of the room whose session issued this call.
    #[doc(hidden)]
    pub async fn serve_voice_tool(&self, name: String, args: Metadata) -> OwnerToolAnswer {
        match OwnerCall::from_voice(args) {
            Ok(call) => self.kit.serve_owner_tool(name, call).await,
            Err(answer) => answer,
        }
    }
}
