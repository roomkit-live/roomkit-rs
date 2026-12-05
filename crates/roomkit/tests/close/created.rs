//! RFC §12.10.4: a room whose `ON_ROOM_CREATED` hook closes the kit. The
//! creation awaits its hooks, so the close spares it and returns at once;
//! the creation then resumes into the sealed kit and is refused before it
//! emits `room_created`, as Python's `create_room` (scenarios
//! `kit-close/a-room-whose-created-hook-closes-the-kit-*`).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use roomkit::model::RoomEvent;
use roomkit::{
    ConversationStore, CreateRoomOptions, HookExecution, HookOptions, HookTrigger, RoomKit,
    RoomKitOptions,
};

use crate::support::{BOUND, room_id};

/// The room `room_1` is created, its `ON_ROOM_CREATED` hook closing the
/// kit: the creation is refused with the close's error, the hook's close
/// returns `Ok`, the room is stored and `room_created` is never emitted
/// (RFC §12.10.4 RK-12.10.4-033, RK-12.10.4-072). On 9525d97c2 the
/// creation returned the room.
#[tokio::test]
async fn a_room_whose_created_hook_closes_the_kit_is_refused() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let closed: Arc<Mutex<Vec<bool>>> = Arc::default();
    let (handle, outcome) = (kit.clone(), Arc::clone(&closed));
    kit.hook(
        HookTrigger::OnRoomCreated,
        move |_event: RoomEvent, _| {
            let (kit, outcome) = (handle.clone(), Arc::clone(&outcome));
            async move {
                let returned = kit.close().await.is_ok();
                outcome.lock().unwrap().push(returned);
            }
        },
        HookOptions {
            execution: HookExecution::Async,
            name: "closes".to_owned(),
            ..Default::default()
        },
    )
    .unwrap();
    let announced = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&announced);
    kit.on("room_created", move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        async {}
    })
    .unwrap();

    let created = tokio::time::timeout(
        BOUND,
        kit.create_room(CreateRoomOptions {
            room_id: Some(room_id()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    roomkit::testing::idle(&kit).await;
    let stored = kit.store().get_room(&room_id()).await.unwrap().is_some();

    assert_eq!(
        (
            created.err(),
            closed.lock().unwrap().clone(),
            announced.load(Ordering::SeqCst),
            stored
        ),
        (Some(roomkit::RoomKitError::KitClosed), vec![true], 0, true)
    );
}
