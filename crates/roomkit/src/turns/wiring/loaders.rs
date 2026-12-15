//! Readers a channel can retain after an executor wires it.
use super::TurnWiring;
use crate::RoomKitError;
use crate::history::TOOL_ROWS;
use crate::model::{ChannelId, Metadata, RoomContext, RoomEvent, RoomId};
use crate::turns::TurnFuture;
use roomkit_core::rules::transcript::remembered_calls;
use std::sync::Arc;

impl TurnWiring {
    /// Read the channel's most recent remembered tool calls in execution order.
    pub fn build_tool_usage_loader(
        &self,
        channel_id: &ChannelId,
    ) -> impl Fn(RoomId) -> TurnFuture<'static, Result<Vec<Metadata>, RoomKitError>> + Send + Sync + use<>
    {
        let env = Arc::clone(&self.env);
        let channel = channel_id.clone();
        move |room| {
            let env = Arc::clone(&env);
            let channel = channel.clone();
            Box::pin(async move {
                let rows = env.tool_rows(&room, &channel, TOOL_ROWS).await?;
                Ok(remembered_calls(&rows))
            })
        }
    }

    /// Read the channel's replayable rows since the message preceding a history's first index.
    /// A negative index starts from the beginning of the room.
    pub fn build_tool_history_loader(
        &self,
        channel_id: &ChannelId,
    ) -> impl Fn(RoomId, i64) -> TurnFuture<'static, Result<Vec<RoomEvent>, RoomKitError>>
    + Send
    + Sync
    + use<> {
        let wiring = self.clone();
        let channel = channel_id.clone();
        move |room, first| {
            let wiring = wiring.clone();
            let channel = channel.clone();
            Box::pin(async move {
                wiring
                    .tool_history(&channel, &room, u64::try_from(first).ok())
                    .await
            })
        }
    }

    /// Read the owner's latest view during a turn, otherwise the local view.
    pub fn build_room_vision_loader(
        &self,
    ) -> impl Fn(RoomContext) -> TurnFuture<'static, Result<Option<String>, RoomKitError>>
    + Send
    + Sync
    + use<> {
        let wiring = self.clone();
        move |context| {
            let wiring = wiring.clone();
            Box::pin(async move {
                Self::read_room_vision(crate::current_turn_host().as_ref(), Some(&wiring), &context)
                    .await
            })
        }
    }

    /// Resolve a channel's explicit turn without copying its room context.
    #[doc(hidden)]
    pub async fn read_room_vision(
        turn: Option<&crate::TurnHost>,
        wiring: Option<&Self>,
        context: &RoomContext,
    ) -> Result<Option<String>, RoomKitError> {
        match turn.filter(|host| host.open()) {
            Some(host) => host.room_vision().await,
            None => Ok(wiring.and_then(|w| w.env.room_vision(context))),
        }
    }

    /// Read the owner's current background tasks inside a turn and the bound environment's outside one.
    pub fn build_room_tasks_loader(
        &self,
    ) -> impl Fn(RoomId) -> TurnFuture<'static, Result<Vec<Metadata>, RoomKitError>> + Send + Sync + use<>
    {
        let wiring = self.clone();
        move |room| {
            let wiring = wiring.clone();
            Box::pin(async move { wiring.room_tasks(&room).await })
        }
    }
}
