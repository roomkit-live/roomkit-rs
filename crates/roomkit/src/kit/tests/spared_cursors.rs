//! RFC §12.10.4, §13.5 (RMK-2422): the close moves the cursor of a set
//! it spares from the start of its last unwind, within that unwind, beside
//! the cut work unwinding.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use roomkit_core::model::{
    ChannelBinding, ChannelId, ChannelOutput, ChannelType, EventId, Identity, IdentityId,
    InboundMessage, Observation, Participant, ParticipantId, Room, RoomContext, RoomEvent, RoomId,
    Task, TaskId, TextContent, ThreadSummary,
};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::shutdown_contracts::Witness;
use crate::store::{
    self, AdvanceDeliveredIndexOptions, ConversationStore, InMemoryStore, StoreError,
};
use crate::tasks::{CUT_UNWIND, Kind};
use crate::{
    AttachChannelOptions, Channel, ChannelError, CreateRoomOptions, ProcessInboundOptions, RoomKit,
    RoomKitOptions, WeakRoomKit,
};

/// An in-memory store whose writes of a room's delivery cursor, once
/// `hangs` is set, never end; and whose next write of the cursor of the
/// room `blocks` names blocks its thread for [`BLOCKED`], then is refused,
/// `blocking` told as it starts.
#[derive(Debug, Default)]
struct HangingCursor {
    store: InMemoryStore,
    hangs: AtomicBool,
    blocks: Mutex<Option<RoomId>>,
    blocking: Notify,
}

/// How long [`HangingCursor`] blocks its thread: past the start of the
/// close's last unwind, a second after its grace, and within it.
const BLOCKED: Duration = Duration::from_millis(1550);

/// Forwards each of the store's methods named to the in-memory store.
macro_rules! forward {
    ($($name:ident($($argument:ident: $kind:ty),*) -> $answer:ty;)*) => {
        $(
            async fn $name(&self, $($argument: $kind),*) -> Result<$answer, StoreError> {
                self.store.$name($($argument),*).await
            }
        )*
    };
}

impl ConversationStore for HangingCursor {
    async fn advance_delivered_index(
        &self,
        room_id: &RoomId,
        index: u64,
        options: AdvanceDeliveredIndexOptions,
    ) -> Result<bool, StoreError> {
        if self.hangs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let blocked = {
            let mut blocks = self.blocks.lock().unwrap();
            blocks.take_if(|blocked| blocked == room_id)
        };
        if blocked.is_some() {
            self.blocking.notify_one();
            // As a store doing blocking I/O: no abort lands in the poll
            // this runs in until it returns.
            std::thread::sleep(BLOCKED);
            return Err(StoreError::unavailable("the write timed out"));
        }
        self.store
            .advance_delivered_index(room_id, index, options)
            .await
    }

    forward! {
        get_delivered_index(room_id: &RoomId) -> i64;
        get_room(room_id: &RoomId) -> Option<Room>;
        create_room(room: Room) -> Room;
        update_room(room: Room) -> Room;
        delete_room(room_id: &RoomId) -> bool;
        list_rooms(options: store::ListRoomsOptions) -> Vec<Room>;
        find_rooms(options: store::FindRoomsOptions) -> Vec<Room>;
        add_binding(binding: ChannelBinding) -> ChannelBinding;
        get_binding(room_id: &RoomId, channel_id: &ChannelId) -> Option<ChannelBinding>;
        update_binding(binding: ChannelBinding) -> ChannelBinding;
        remove_binding(room_id: &RoomId, channel_id: &ChannelId) -> bool;
        list_bindings(room_id: &RoomId) -> Vec<ChannelBinding>;
        list_participants(room_id: &RoomId) -> Vec<Participant>;
        add_participant(participant: Participant) -> Participant;
        get_participant(room_id: &RoomId, participant_id: &ParticipantId) -> Option<Participant>;
        update_participant(participant: Participant) -> Participant;
        delete_participant(room_id: &RoomId, participant_id: &ParticipantId) -> ();
        create_identity(identity: Identity) -> Identity;
        get_identity(identity_id: &IdentityId) -> Option<Identity>;
        resolve_identity(
            channel_type: &ChannelType,
            address: &str,
            options: store::ResolveIdentityOptions
        ) -> Option<Identity>;
        link_address(
            identity_id: &IdentityId,
            channel_type: &ChannelType,
            address: &str,
            options: store::LinkAddressOptions
        ) -> ();
        check_idempotency(room_id: &RoomId, key: &str, channel_id: Option<&ChannelId>) -> bool;
        commit_event(
            room_id: &RoomId,
            event: RoomEvent,
            options: store::CommitEventOptions
        ) -> RoomEvent;
        get_event(event_id: &EventId) -> Option<RoomEvent>;
        update_event(event: RoomEvent) -> RoomEvent;
        delete_event(
            room_id: &RoomId,
            event_id: &EventId,
            options: store::DeleteEventOptions
        ) -> Vec<RoomEvent>;
        get_event_count(room_id: &RoomId, options: store::GetEventCountOptions) -> u64;
        list_events(room_id: &RoomId, options: store::ListEventsOptions) -> Vec<RoomEvent>;
        add_task(task: Task) -> Task;
        add_observation(observation: Observation) -> Observation;
        list_tasks(room_id: &RoomId, options: store::ListTasksOptions) -> Vec<Task>;
        list_observations(room_id: &RoomId) -> Vec<Observation>;
        get_task(task_id: &TaskId) -> Option<Task>;
        update_task(task: Task) -> Task;
        add_event(event: RoomEvent) -> RoomEvent;
        mark_read(room_id: &RoomId, channel_id: &ChannelId, event_id: &EventId) -> ();
        mark_all_read(room_id: &RoomId, channel_id: &ChannelId) -> ();
        get_unread_count(room_id: &RoomId, channel_id: &ChannelId) -> u64;
        list_read_markers(room_id: &RoomId) -> std::collections::BTreeMap<ChannelId, u64>;
        find_latest_room(
            participant_id: &ParticipantId,
            options: store::FindLatestRoomOptions
        ) -> Option<Room>;
        find_room_id_by_channel(
            channel_id: &ChannelId,
            options: store::FindRoomIdByChannelOptions
        ) -> Option<RoomId>;
        get_thread_summaries(
            room_id: &RoomId,
            root_event_ids: &[EventId]
        ) -> std::collections::BTreeMap<EventId, ThreadSummary>;
    }
}

/// A transport whose send closes the kit: the close spares the run of the
/// delivery set that sends.
#[derive(Clone, Default)]
struct Closing {
    kit: Arc<OnceLock<WeakRoomKit<HangingCursor>>>,
}

impl Channel for Closing {
    fn channel_id(&self) -> ChannelId {
        ChannelId::new("closing").unwrap()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::WEBSOCKET
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        std::future::ready(Ok(crate::default_inbound_event(self, &message, &context)))
    }
    fn deliver(
        &self,
        _: RoomEvent,
        _: ChannelBinding,
        _: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        let kit = self.kit.get().and_then(WeakRoomKit::upgrade);
        async move {
            if let Some(kit) = kit {
                kit.close().await.unwrap();
            }
            Ok(ChannelOutput::empty())
        }
    }
}

// Python: tests/test_kit_close_doors.py::test_a_close_from_a_delivery_moves_its_cursor_while_cut_work_unwinds
/// A delivery's send closes the kit while work that ignores its cut spends
/// the grace and both unwinds: the close moves the room's cursor past that
/// delivery from the start of its last unwind and takes the grace and two
/// unwinds, no more, even when the store never answers the write, given up
/// then, logged. On 1ba167b7 the pass took a second of its own after the
/// unwinds: three in all.
#[tokio::test(start_paused = true)]
async fn a_spared_set_s_cursor_is_moved_within_the_last_unwind() {
    let grace = Duration::from_millis(50);
    let mut rows = Vec::new();
    for hangs in [false, true] {
        let (logs, _capture) = crate::test_warnings::Warnings::capture();
        let store = Arc::new(HangingCursor::default());
        let mut options = RoomKitOptions::with_store(HangingCursor::default());
        options.store = Arc::clone(&store);
        options.close_grace = grace;
        let kit = RoomKit::new(options);
        let (source, closing) = (Witness::default(), Closing::default());
        kit.register_channel(source.clone()).unwrap();
        kit.register_channel(closing.clone()).unwrap();
        let room = RoomId::new("r").unwrap();
        kit.create_room(CreateRoomOptions {
            room_id: Some(room.clone()),
            ..CreateRoomOptions::default()
        })
        .await
        .unwrap();
        for channel in [source.channel_id(), closing.channel_id()] {
            kit.attach_channel(&room, &channel, AttachChannelOptions::default())
                .await
                .unwrap();
        }
        // Work that ignores its cut, which no abort reaches.
        let stubborn = kit.inner.tasks.track_unabortable(Kind::Observer);
        closing.kit.set(kit.downgrade()).ok().unwrap();
        store.hangs.store(hangs, Ordering::SeqCst);
        let started = Instant::now();
        let bye = kit
            .process_inbound(
                InboundMessage::new(source.channel_id(), "u", TextContent::new("Bye.")),
                ProcessInboundOptions {
                    room_id: Some(room.clone()),
                    ..ProcessInboundOptions::default()
                },
            )
            .await
            .unwrap();
        let took = started.elapsed();
        drop(stubborn);
        let index = bye.event.unwrap().index;
        let cursor = store.store.get_delivered_index(&room).await.unwrap();
        let gave_up = logs
            .containing("could not be moved before the close's unwind ran out")
            .len();
        rows.push((
            hangs,
            took,
            cursor == i64::try_from(index).unwrap(),
            gave_up,
        ));
    }
    assert_eq!(
        rows,
        [
            (false, grace + CUT_UNWIND * 2, true, 0),
            (true, grace + CUT_UNWIND * 2, false, 1),
        ]
    );
}

// Python: tests/test_kit_close_doors.py::test_a_close_from_a_delivery_moves_its_cursor_while_cut_work_unwinds[cursor-write]
/// A delivery's send closes the kit while another room's run, which the
/// close cuts, is blocked in its own cursor write: its store blocks the
/// thread of the run's poll, then refuses the write. The abort at the end
/// of the first unwind cannot land in that poll, so the run's set is still
/// running as the pass starts. The pass moves the closing room's cursor
/// and moves none past the set it cut, whose index is left a hole, as a cut
/// lane's in Python; a pass over every running set, not only the spared
/// ones, moved it. Real time on a multi-thread runtime, as a blocked poll
/// needs: about 1.6 s, the block outlasting the grace and the first unwind
/// ([`CUT_UNWIND`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_set_the_close_cut_blocked_in_its_cursor_write_is_left_a_hole() {
    let store = Arc::new(HangingCursor::default());
    let mut options = RoomKitOptions::with_store(HangingCursor::default());
    options.store = Arc::clone(&store);
    options.close_grace = Duration::from_millis(50);
    let kit = RoomKit::new(options);
    let (source, closing) = (Witness::default(), Closing::default());
    kit.register_channel(source.clone()).unwrap();
    kit.register_channel(closing.clone()).unwrap();
    let (room, cut) = (RoomId::new("r").unwrap(), RoomId::new("cut").unwrap());
    for room_id in [&room, &cut] {
        kit.create_room(CreateRoomOptions {
            room_id: Some(room_id.clone()),
            ..CreateRoomOptions::default()
        })
        .await
        .unwrap();
        for channel in [source.channel_id(), closing.channel_id()] {
            kit.attach_channel(room_id, &channel, AttachChannelOptions::default())
                .await
                .unwrap();
        }
    }
    let say = |room_id: &RoomId| {
        let (kit, source) = (kit.clone(), source.channel_id());
        let options = ProcessInboundOptions {
            room_id: Some(room_id.clone()),
            ..ProcessInboundOptions::default()
        };
        async move {
            let message = InboundMessage::new(source, "u", TextContent::new("Bye."));
            kit.process_inbound(message, options).await
        }
    };
    // The cut room's set is delivered, the closing transport not armed yet,
    // and its run blocks in the set's cursor write.
    *store.blocks.lock().unwrap() = Some(cut.clone());
    let held = tokio::spawn(say(&cut));
    store.blocking.notified().await;
    closing.kit.set(kit.downgrade()).ok().unwrap();
    let bye = say(&room).await.unwrap();
    // Its call ends once its run, aborted, takes the abort.
    let ended = tokio::time::timeout(BLOCKED * 2, held).await;
    assert!(ended.is_ok(), "the cut room's call never ended");

    let index = i64::try_from(bye.event.unwrap().index).unwrap();
    let cut_room = store.store.get_room(&cut).await.unwrap().unwrap();
    let cut_index = i64::try_from(cut_room.latest_index.unwrap()).unwrap();
    let cursors = (
        store.store.get_delivered_index(&room).await.unwrap(),
        store.store.get_delivered_index(&cut).await.unwrap(),
    );
    assert_eq!(cursors, (index, cut_index - 1));
}
