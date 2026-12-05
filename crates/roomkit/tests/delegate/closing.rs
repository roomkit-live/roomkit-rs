//! A delegation the kit's close finds inside one of its calls (RFC §23.3
//! RK-23.3-087, §12.10.4).

use std::sync::OnceLock;

use super::*;
use pretty_assertions::assert_eq;

/// A transport whose attach to a room other than `r`, a task's child room,
/// tells `inside`, then waits for `go`, then closes the kit `closer` holds,
/// if any.
#[derive(Clone, Default)]
struct HeldAttach {
    inside: Arc<Notify>,
    go: Arc<Notify>,
    closer: Arc<OnceLock<RoomKit<RoomReadsFail>>>,
}

impl roomkit::Channel for HeldAttach {
    fn channel_id(&self) -> ChannelId {
        channel("sms")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::SMS
    }

    fn handle_inbound(
        &self,
        _message: roomkit::model::InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, roomkit::ChannelError>> + Send {
        ready(Err("no message comes in here".into()))
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, roomkit::ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn on_room_attached(
        &self,
        room_id: RoomId,
        _binding: ChannelBinding,
    ) -> impl Future<Output = Result<(), roomkit::ChannelError>> + Send {
        let held = room_id != room();
        let (inside, go) = (Arc::clone(&self.inside), Arc::clone(&self.go));
        let closer = self.closer.get().cloned();
        async move {
            if held {
                inside.notify_one();
                go.notified().await;
                if let Some(kit) = closer {
                    drop(kit.close().await);
                }
            }
            Ok(())
        }
    }
}

type Heard = Arc<Mutex<Vec<(&'static str, Option<String>)>>>;

/// The task hooks `kit` fires, each with the task's status its event
/// names, if any.
fn task_hooks(kit: &RoomKit<RoomReadsFail>) -> Heard {
    let heard = Heard::default();
    for (trigger, name) in [
        (HookTrigger::OnTaskDelegated, "delegated"),
        (HookTrigger::OnTaskCompleted, "completed"),
    ] {
        let seen = Arc::clone(&heard);
        kit.hook(
            trigger,
            move |event: RoomEvent, _| {
                let status = event.metadata.get("task_status").and_then(|s| s.as_str());
                seen.lock().unwrap().push((name, status.map(str::to_owned)));
                ready(())
            },
            HookOptions {
                execution: HookExecution::Async,
                ..HookOptions::default()
            },
        )
        .unwrap();
    }
    heard
}

/// A kit holding the room `r`, the agent `worker`, and the transport `sms`
/// attached to `r`.
async fn kit_sharing(worker: &Counted, sms: &HeldAttach) -> RoomKit<RoomReadsFail> {
    let kit = RoomKit::new(RoomKitOptions::with_store(RoomReadsFail::default()));
    kit.register_channel(worker.clone()).unwrap();
    kit.register_channel(sms.clone()).unwrap();
    let create = CreateRoomOptions {
        room_id: Some(room()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(create).await.unwrap();
    kit.attach_channel(&room(), &channel("sms"), AttachChannelOptions::default())
        .await
        .unwrap();
    kit
}

/// A delegation sharing `sms`, inline when `wait`.
fn sharing(wait: bool) -> DelegateOptions {
    DelegateOptions {
        wait,
        share_channels: Some(vec![channel("sms")]),
        ..DelegateOptions::default()
    }
}

/// `kit`'s delegation of a task to `worker` with `options`, on a task of
/// its own.
fn spawn_delegation(
    kit: &RoomKit<RoomReadsFail>,
    options: DelegateOptions,
) -> tokio::task::JoinHandle<Result<DelegatedTask, RoomKitError>> {
    let kit = kit.clone();
    tokio::spawn(async move {
        kit.delegate(&room(), &channel("worker"), "Go.", options)
            .await
    })
}

/// The status the task's child room holds, once read.
async fn child_status(kit: &RoomKit<RoomReadsFail>, task: &DelegatedTask) -> Option<String> {
    let child = kit.store().get_room(&task.child_room_id).await.unwrap();
    child.and_then(|room| {
        let status = room.metadata.get("task_status")?.as_str()?.to_owned();
        Some(status)
    })
}

/// The status each child room `kit` stores holds, the room `r` aside.
async fn children(kit: &RoomKit<RoomReadsFail>) -> Vec<Option<String>> {
    let rooms = kit
        .store()
        .store
        .list_rooms(store::ListRoomsOptions::default())
        .await
        .unwrap();
    rooms
        .into_iter()
        .filter(|child| child.id != room())
        .map(|child| {
            let status = child.metadata.get("task_status")?.as_str()?.to_owned();
            Some(status)
        })
        .collect()
}

/// `kit`'s close, on a task of its own, begun when this returns.
async fn closing(
    kit: &RoomKit<RoomReadsFail>,
) -> tokio::task::JoinHandle<Result<(), RoomKitError>> {
    let closing = {
        let kit = kit.clone();
        tokio::spawn(async move { kit.close().await })
    };
    // The close begins on its task's first run.
    tokio::task::yield_now().await;
    closing
}

// Python: tests/test_kit_close_doors.py::test_a_task_announced_as_the_kit_closes_ends_cancelled,
// with the close begun inside the delegation's attach, as the scenario
// tasks/a-task-announced-as-the-kit-s-close-began-ends-cancelled-before-it-runs.
// The close holds a delegation it found in one of its calls, within its
// grace; here the announcement's read of the parent room takes a second
// once that attach returned: the close holds the delegation that long, its
// task announced, then ended cancelled with its ON_TASK_COMPLETED, its
// worker never asked. Before RMK-2223 the close went on as the attach
// returned, and refused both observers.
#[tokio::test(start_paused = true)]
async fn a_delegation_the_close_finds_in_a_call_ends_its_task_within_the_close() {
    for wait in [true, false] {
        let (worker, sms) = (Counted::default(), HeldAttach::default());
        let kit = kit_sharing(&worker, &sms).await;
        let heard = task_hooks(&kit);
        let delegating = spawn_delegation(&kit, sharing(wait));
        tokio::time::timeout(BOUND, sms.inside.notified())
            .await
            .unwrap();
        let closing = closing(&kit).await;
        kit.store().held.store(true, Ordering::SeqCst);
        sms.go.notify_one();
        tokio::time::timeout(BOUND, kit.store().entered.notified())
            .await
            .unwrap();
        let since = tokio::time::Instant::now();
        let reader = kit.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            reader.store().go.notify_one();
        });
        tokio::time::timeout(BOUND, closing)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let took = since.elapsed();
        let task = tokio::time::timeout(BOUND, delegating)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let child_status = child_status(&kit, &task).await;

        assert_eq!(
            (
                wait,
                took,
                heard.lock().unwrap().clone(),
                task.result().map(|result| result.status),
                child_status.as_deref(),
                *worker.asked.lock().unwrap(),
            ),
            (
                wait,
                Duration::from_secs(1),
                vec![
                    ("delegated", None),
                    ("completed", Some("cancelled".to_owned())),
                ],
                Some(TaskStatus::Cancelled),
                Some("cancelled"),
                0,
            )
        );
    }
}

// RFC §12.10.4: a close called from inside the work a close waits for
// spares that work. Here the close is called from the delegation's own
// attach: the transport's hook joins the close under way. The close
// spares the delegation it holds and goes on at once. A hold outside the
// delegation's unit would make the close wait its whole grace for a
// delegation that waits for the close. The delegation then resumes into
// the sealed kit: its next write is refused with the close's error, as
// Python's KitClosedError (RK-12.10.4-033), the scenario
// tasks/a-delegation-whose-shared-channel-s-attach-closes-the-kit-is-refused-with-kit-closed.
// Before RMK-2491 that refusal answered the store's failure.
#[tokio::test(start_paused = true)]
async fn a_close_joined_from_inside_a_delegation_s_call_spares_the_delegation() {
    let (worker, sms) = (Counted::default(), HeldAttach::default());
    let kit = kit_sharing(&worker, &sms).await;
    sms.closer.set(kit.clone()).ok().unwrap();
    let delegating = spawn_delegation(&kit, sharing(false));
    tokio::time::timeout(BOUND, sms.inside.notified())
        .await
        .unwrap();
    let since = tokio::time::Instant::now();
    let closing = closing(&kit).await;
    sms.go.notify_one();
    let ended = tokio::time::timeout(Duration::from_secs(60), closing).await;
    let took = since.elapsed();
    let refused = tokio::time::timeout(BOUND, delegating)
        .await
        .map(|joined| joined.unwrap().err());

    assert_eq!(
        (ended.map(|joined| joined.unwrap().is_ok()), took, refused),
        (Ok(true), Duration::ZERO, Ok(Some(RoomKitError::KitClosed)))
    );
}

// RFC §12.10.4 (RK-12.10.4-033), as Python's _announce_task, whose read of
// the parent room's context a sealed kit refuses (KitClosedError): a
// delegation past its last setup call, here reading the binding of a
// channel it shares that the parent room lacks, is not held by a close
// that begins meanwhile, which ends at once. The announcement it then
// resumes is refused with the close's error, its task never announced:
// no hook fires, the worker is never asked, and its child room is marked
// failed, as a preparation that fails. The scenario
// tasks/a-delegation-resuming-before-its-announcement-once-the-close-sealed-the-kit-is-refused.
// Before RMK-2492 the task was announced past the close, and ended
// cancelled.
#[tokio::test(start_paused = true)]
async fn a_delegation_resuming_before_its_announcement_once_the_kit_closed_is_refused() {
    let (worker, sms) = (Counted::default(), HeldAttach::default());
    sms.go.notify_one();
    let kit = kit_sharing(&worker, &sms).await;
    let heard = task_hooks(&kit);
    kit.store().ghost_held.store(true, Ordering::SeqCst);
    let options = DelegateOptions {
        share_channels: Some(vec![channel("sms"), channel("ghost")]),
        ..DelegateOptions::default()
    };
    let delegating = spawn_delegation(&kit, options);
    tokio::time::timeout(BOUND, kit.store().entered.notified())
        .await
        .unwrap();
    let since = tokio::time::Instant::now();
    let closing = closing(&kit).await;
    tokio::time::timeout(BOUND, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let took = since.elapsed();
    kit.store().go.notify_one();
    let refused = tokio::time::timeout(BOUND, delegating)
        .await
        .unwrap()
        .unwrap()
        .err();
    let rooms = kit
        .store()
        .store
        .list_rooms(store::ListRoomsOptions::default())
        .await
        .unwrap();
    let children: Vec<Option<&str>> = rooms
        .iter()
        .filter(|child| child.id != room())
        .map(|child| child.metadata.get("task_status").and_then(|s| s.as_str()))
        .collect();

    assert_eq!(
        (
            took,
            refused,
            heard.lock().unwrap().clone(),
            children,
            *worker.asked.lock().unwrap(),
        ),
        (
            Duration::ZERO,
            Some(RoomKitError::KitClosed),
            Vec::new(),
            vec![Some("failed")],
            0,
        )
    );
}

// RFC §12.10.4 RK-12.10.4-031, as Python's resource lease around the
// announcement's room context read (_build_context): the store is not
// released while a read the kit started of its own accord is in flight,
// within the close's last unwind. Here a delegation past its last setup
// call, which the close does not hold, is reading its parent room's
// context as the close begins. The read returns half a second into the
// close's last unwind: the close waits for it, and the task, announced as
// the close began, ends cancelled (RK-23.3-087), as Python's does. Or the
// read returns only once the close sealed the kit at its unwind's end,
// the store released under it: the delegation is refused with the close's
// error, its task never announced, its child room marked failed, as
// Python's (RMK-2524). Before RMK-2528 the close returned at once, the
// store released under the read. The observers of a read returned before
// the seal are not read here: Python's fire as its close waits, past its
// cut, where this kit refuses them.
#[tokio::test(start_paused = true)]
async fn the_close_waits_for_an_announcement_s_read_in_flight_within_its_last_unwind() {
    for past_the_seal in [false, true] {
        let (worker, sms) = (Counted::default(), HeldAttach::default());
        sms.go.notify_one();
        let kit = kit_sharing(&worker, &sms).await;
        kit.store().held.store(true, Ordering::SeqCst);
        let delegating = spawn_delegation(&kit, sharing(false));
        tokio::time::timeout(BOUND, kit.store().entered.notified())
            .await
            .unwrap();
        let since = tokio::time::Instant::now();
        let closing = closing(&kit).await;
        if !past_the_seal {
            let reader = kit.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                reader.store().go.notify_one();
            });
        }
        tokio::time::timeout(BOUND, closing)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let took = since.elapsed();
        kit.store().go.notify_one();
        let ended = tokio::time::timeout(BOUND, delegating)
            .await
            .unwrap()
            .unwrap()
            .map(|task| task.result().map(|result| result.status));

        let expected = if past_the_seal {
            (
                Duration::from_secs(1),
                Err(RoomKitError::KitClosed),
                vec![Some("failed".to_owned())],
            )
        } else {
            (
                Duration::from_millis(500),
                Ok(Some(TaskStatus::Cancelled)),
                vec![Some("cancelled".to_owned())],
            )
        };
        assert_eq!(
            (
                past_the_seal,
                (took, ended, children(&kit).await),
                *worker.asked.lock().unwrap()
            ),
            (past_the_seal, expected, 0)
        );
    }
}

// RFC §12.10.4: the close's bound is its grace. The hold of a delegation
// the close found in a call ends at the cut, with the work the cut ends.
// Here the announcement's read of the parent room stalls past the close:
// the hold ends at the close's grace, and the close then waits for the
// read in flight, a store read the kit made of its own accord, until its
// last unwind ran out (RK-12.10.4-031), as Python's: its grace and a
// second. The read returns once the kit is sealed: the delegation is
// refused with the close's error, its task never announced, no observer
// fired, and its child room marked failed (RMK-2524). Before RMK-2223 the
// hold, an unabortable call, held both of the close's unwinds too: 7 s.
#[tokio::test(start_paused = true)]
async fn the_hold_of_a_delegation_found_in_a_call_ends_at_the_close_s_cut() {
    for wait in [true, false] {
        let (worker, sms) = (Counted::default(), HeldAttach::default());
        let kit = kit_sharing(&worker, &sms).await;
        let heard = task_hooks(&kit);
        let delegating = spawn_delegation(&kit, sharing(wait));
        tokio::time::timeout(BOUND, sms.inside.notified())
            .await
            .unwrap();
        let closing = closing(&kit).await;
        let since = tokio::time::Instant::now();
        kit.store().held.store(true, Ordering::SeqCst);
        sms.go.notify_one();
        tokio::time::timeout(BOUND, kit.store().entered.notified())
            .await
            .unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(60), closing)
            .await
            .unwrap()
            .unwrap();
        let took = since.elapsed();
        kit.store().go.notify_one();
        let refused = tokio::time::timeout(BOUND, delegating)
            .await
            .unwrap()
            .unwrap()
            .err();
        let children = children(&kit).await;

        assert_eq!(
            (
                wait,
                closed.is_ok(),
                took,
                heard.lock().unwrap().clone(),
                refused,
                children,
                *worker.asked.lock().unwrap(),
            ),
            (
                wait,
                true,
                RoomKitOptions::default().close_grace + Duration::from_secs(1),
                vec![],
                Some(RoomKitError::KitClosed),
                vec![Some("failed".to_owned())],
                0,
            )
        );
    }
}

// The hold of a delegation the close found in a call ends before the
// task's end runs: a completion callback that joins the close waits for
// nothing the close waits for, on both doors. With the hold dropped once
// the end ran (mutant M2 of RMK-2223's review), the callback's close
// waited for the hold, which waited for the callback, until the cut.
#[tokio::test(start_paused = true)]
async fn a_completion_callback_joining_the_close_waits_for_no_hold() {
    for wait in [true, false] {
        let (worker, sms) = (Counted::default(), HeldAttach::default());
        let kit = kit_sharing(&worker, &sms).await;
        let heard = task_hooks(&kit);
        let joined: Arc<Mutex<Option<Duration>>> = Arc::default();
        let on_complete: roomkit::tasks::OnCompleteCallback = {
            let (kit, joined) = (kit.clone(), Arc::clone(&joined));
            Arc::new(move |_result| {
                let (kit, joined) = (kit.clone(), Arc::clone(&joined));
                Box::pin(async move {
                    let since = tokio::time::Instant::now();
                    drop(kit.close().await);
                    *joined.lock().unwrap() = Some(since.elapsed());
                })
            })
        };
        let options = DelegateOptions {
            on_complete: Some(on_complete),
            ..sharing(wait)
        };
        let delegating = spawn_delegation(&kit, options);
        tokio::time::timeout(BOUND, sms.inside.notified())
            .await
            .unwrap();
        let closing = closing(&kit).await;
        sms.go.notify_one();
        let closed = tokio::time::timeout(Duration::from_secs(60), closing)
            .await
            .unwrap()
            .unwrap();
        let task = tokio::time::timeout(Duration::from_secs(60), delegating)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert_eq!(
            (
                wait,
                closed.is_ok(),
                *joined.lock().unwrap(),
                heard.lock().unwrap().clone(),
                task.result().map(|result| result.status),
            ),
            (
                wait,
                true,
                Some(Duration::ZERO),
                vec![
                    ("delegated", None),
                    ("completed", Some("cancelled".to_owned())),
                ],
                Some(TaskStatus::Cancelled),
            )
        );
    }
}
