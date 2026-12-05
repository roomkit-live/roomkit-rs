//! RFC §12.10.4: a detach whose channel's `on_room_detached` closes the kit
//! is spared by that close, resumes into the sealed kit and is refused
//! before its announcement, as Python's `detach_channel`, whose
//! announcement the seal refuses (scenarios
//! `kit-close/a-detach-whose-channel-closes-the-kit-*`).

use std::future::{Future, ready};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCapabilities, ChannelCategory, ChannelDirection, ChannelId,
    ChannelOutput, ChannelType, InboundMessage, RoomContext, RoomEvent, RoomId,
};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ConversationStore, CreateRoomOptions,
    DetachChannelOptions, HookExecution, HookOptions, HookTrigger, RoomKit, RoomKitError,
    RoomKitOptions,
};

use crate::support::{BOUND, channel, room_id, transport};

/// A transport whose `on_room_detached` closes the kit, awaiting that
/// close, then raises when it `raises`.
#[derive(Clone)]
struct ClosesOnDetach {
    kit: Arc<OnceLock<RoomKit>>,
    raises: bool,
}

impl Channel for ClosesOnDetach {
    fn channel_id(&self) -> ChannelId {
        transport("x").channel_id
    }

    fn channel_type(&self) -> ChannelType {
        transport("x").channel_type
    }

    fn category(&self) -> ChannelCategory {
        transport("x").category
    }

    fn direction(&self) -> ChannelDirection {
        transport("x").direction
    }

    fn capabilities(&self) -> ChannelCapabilities {
        transport("x").capabilities
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        ready(Ok(ChannelOutput::default()))
    }

    fn on_room_detached(
        &self,
        _room_id: RoomId,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send {
        let (kit, raises) = (self.kit.get().cloned(), self.raises);
        async move {
            if let Some(kit) = kit {
                kit.close().await.unwrap();
            }
            if raises {
                return Err("let go badly".into());
            }
            Ok(())
        }
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(Ok(roomkit::default_inbound_event(self, &message, &context)))
    }
}

/// What a detach of `x`, whose `on_room_detached` closes the kit (then
/// raises when `raises`), answers: its error, how many
/// `ON_CHANNEL_DETACHED` hooks ran, and whether the room still binds `x`.
async fn detached_closing(raises: bool) -> (Option<String>, usize, bool) {
    let x = ClosesOnDetach {
        kit: Arc::default(),
        raises,
    };
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(x.clone()).unwrap();
    x.kit.set(kit.clone()).ok().unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room_id()),
        ..Default::default()
    })
    .await
    .unwrap();
    kit.attach_channel(&room_id(), &channel("x"), AttachChannelOptions::default())
        .await
        .unwrap();
    let fired = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&fired);
    kit.hook(
        HookTrigger::OnChannelDetached,
        move |_event: RoomEvent, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {}
        },
        HookOptions {
            execution: HookExecution::Async,
            name: "detached".to_owned(),
            ..Default::default()
        },
    )
    .unwrap();

    let detached = tokio::time::timeout(
        BOUND,
        kit.detach_channel(&room_id(), &channel("x"), DetachChannelOptions::default()),
    )
    .await
    .unwrap();
    roomkit::testing::idle(&kit).await;
    let bound = kit
        .store()
        .get_binding(&room_id(), &channel("x"))
        .await
        .unwrap()
        .is_some();
    let refused = detached.err().map(|error| {
        if let RoomKitError::Channel { channel_id, .. } = &error {
            return format!("channel {channel_id} failed");
        }
        error.code().unwrap_or_else(|| format!("{error:?}"))
    });
    (refused, fired.load(Ordering::SeqCst), bound)
}

/// The detach is spared by the close its channel's `on_room_detached`
/// calls, which runs to its end, and resumes into the sealed kit: refused
/// with the close's error, `kit_closed`, its binding removed and its
/// announcement never made (RFC §12.10.4 RK-12.10.4-033, RK-12.10.4-072);
/// a channel that raises as well fails it with its own error
/// (RK-6.1-014), as Python's `detach_channel` raises it. On 9525d97c2 the
/// first answered `Ok(true)`; the second already failed with the
/// channel's error.
#[tokio::test]
async fn a_detach_whose_channel_closes_the_kit_is_refused() {
    let mut rows = Vec::new();
    for raises in [false, true] {
        rows.push((raises, detached_closing(raises).await));
    }

    assert_eq!(
        rows,
        vec![
            (false, (Some("kit_closed".to_owned()), 0, false)),
            (true, (Some("channel x failed".to_owned()), 0, false)),
        ]
    );
}
