//! The virtual clock (roomkit-specs `conformance/README.md`, Setup
//! `virtual_clock` and `clock.advance`): a scenario that sets it runs its
//! kit's circuit breakers and retry delays on a clock only `clock.advance`
//! moves, through the kit's clock seam (`roomkit::testing::set_clock`), as
//! roomkit's runner installs its own on `roomkit._clock`. The runner's own
//! bounds (a call's, a gate's, the idle wait's) stay on tokio's clock.
//!
//! The clock reaches the core's two durations and the delays after which a
//! realtime channel ends a session (RFC §12.2), and only the run's own kit:
//! the kits of `setup.processes` stay on tokio's clock, where roomkit's
//! installed clock is every kit's of the process (no scenario combines the
//! two yet).
//!
//! An advance ends each wait due by its target in the order they fall due,
//! each at its due time. Wait for the sleeper to consume its wakeup before
//! yielding to any work it starts. Another worker can still be preparing its
//! next wait, so use `waiters` or a gate to order later scenario steps.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use roomkit::testing::{Clock, Sleep};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::calls::Called;
use crate::run::{Run, lock};

/// How long `waiters` waits for the waits it names (README,
/// `clock.advance`).
const WAITERS_BOUND: Duration = Duration::from_secs(5);

/// How many times an advance yields to the work a wait it ended resumed.
const RESUMED_ROUNDS: usize = 100;

/// A monotonic clock that moves only when advanced. It starts at tokio's
/// reading; each wait on it is a timer with its due time.
#[derive(Debug)]
pub(crate) struct VirtualClock {
    start: Instant,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// How far the clock moved since its start.
    moved: Duration,
    /// The order the next timer is made in, which breaks a tie of due times.
    made: u64,
    timers: Vec<Timer>,
}

#[derive(Debug)]
struct Timer {
    due: Duration,
    order: u64,
    wake: oneshot::Sender<oneshot::Sender<()>>,
}

impl VirtualClock {
    pub(crate) fn new() -> Self {
        Self {
            start: Instant::now(),
            state: Mutex::default(),
        }
    }

    /// How many waits on the clock have not ended: a wait whose future was
    /// dropped ended.
    fn pending(&self) -> usize {
        lock(&self.state)
            .timers
            .iter()
            .filter(|timer| !timer.wake.is_closed())
            .count()
    }

    /// Moves the clock `by` forward, ending every wait due by then, in the
    /// order they fall due.
    async fn advance(&self, by: Duration, run: Option<&Run>) {
        let target = lock(&self.state).moved + by;
        while let Some(timer) = self.next_due(target) {
            let (ack, consumed) = oneshot::channel();
            if timer.wake.send(ack).is_ok() {
                // A yield on the driver thread need not poll a sleeper on a
                // different worker. Keep its due time visible until it wakes
                // or is cancelled. Only then give it time to rearm.
                if tokio::time::timeout(WAITERS_BOUND, consumed).await.is_err() {
                    if let Some(run) = run {
                        run.problem(format!(
                            "a clock wakeup at {:?} was not consumed",
                            timer.due
                        ));
                    }
                    return;
                }
                resumed().await;
                // A voice worker on another thread may still be preparing the
                // next silence window. Poll it before skipping to the target.
                if let Some(run) = run {
                    crate::voice_recording::poll_inputs(run).await;
                    self.wait_for_goodbyes(run).await;
                }
            }
        }
        resumed().await;
    }

    // A goodbye may have consumed its wakeup but still be checking for
    // new speech. Do not let the caller speak in the next step until that
    // check has finished and the session has ended or armed its next wait.
    async fn wait_for_goodbyes(&self, run: &Run) {
        let waiting = async {
            while crate::realtime_session::pending_goodbyes(run) > self.pending() {
                tokio::task::yield_now().await;
            }
        };
        if tokio::time::timeout(WAITERS_BOUND, waiting).await.is_err() {
            run.problem("a realtime goodbye did not end or schedule its next check".into());
        }
    }

    /// The earliest timer due by `target`, taken off the clock, the clock
    /// set to its due time.
    fn next_due(&self, target: Duration) -> Option<Timer> {
        let mut state = lock(&self.state);
        let Some(position) = state
            .timers
            .iter()
            .enumerate()
            .filter(|(_, timer)| timer.due <= target)
            .min_by_key(|(_, timer)| (timer.due, timer.order))
            .map(|(position, _)| position)
        else {
            // Publish the new time before a concurrent wait can register.
            state.moved = state.moved.max(target);
            return None;
        };
        let timer = state.timers.swap_remove(position);
        state.moved = state.moved.max(timer.due);
        Some(timer)
    }

    fn schedule(&self, deadline: impl FnOnce(Duration) -> Duration) -> Sleep {
        let (wake, woken) = oneshot::channel();
        {
            let mut state = lock(&self.state);
            let due = deadline(state.moved);
            if due <= state.moved {
                return Box::pin(tokio::task::yield_now());
            }
            let order = state.made;
            state.made += 1;
            state.timers.push(Timer { due, order, wake });
        }
        Box::pin(async move {
            // A clock dropped with the run ends no wait: its work stays
            // where it waits, as it does on roomkit's.
            match woken.await {
                Ok(ack) => {
                    let _ = ack.send(());
                }
                Err(_) => std::future::pending::<()>().await,
            }
        })
    }
}

/// Yields to the work a wait that ended resumed, so that it runs to its
/// next wait before the clock moves on.
async fn resumed() {
    for _ in 0..RESUMED_ROUNDS {
        tokio::task::yield_now().await;
    }
}

impl Clock for VirtualClock {
    fn now(&self) -> Instant {
        self.start + lock(&self.state).moved
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.schedule(|now| now + duration)
    }

    fn sleep_until(&self, deadline: Instant) -> Sleep {
        self.schedule(|_| deadline.saturating_duration_since(self.start))
    }
}

#[tokio::test]
async fn a_captured_deadline_can_be_registered_before_or_after_it_passes() {
    use futures_util::FutureExt;

    let clock = VirtualClock::new();
    let deadline = clock.now() + Duration::from_millis(500);
    clock.advance(Duration::from_millis(400), None).await;
    let mut wait = clock.sleep_until(deadline);
    assert!(wait.as_mut().now_or_never().is_none());
    tokio::join!(clock.advance(Duration::from_millis(100), None), wait);
    assert_eq!(clock.now(), deadline);
    tokio::time::timeout(Duration::from_secs(1), clock.sleep_until(deadline))
        .await
        .expect("an elapsed deadline needs no further advance");
}

#[tokio::test]
async fn an_advance_keeps_each_deadline_visible_to_a_delayed_sleeper() {
    let clock = VirtualClock::new();
    let step = Duration::from_millis(50);
    let start = clock.now();
    let first = clock.sleep(step);
    let advance = clock.advance(step * 3, None);
    let sleeper = async {
        // Hold the sleeper past the driver's normal yield budget.
        for _ in 0..=RESUMED_ROUNDS {
            tokio::task::yield_now().await;
        }
        first.await;
        assert_eq!(clock.now(), start + step);
        clock.sleep(step).await;
        assert_eq!(clock.now(), start + step * 2);
    };
    tokio::time::timeout(WAITERS_BOUND, async {
        tokio::join!(biased; advance, sleeper)
    })
    .await
    .expect("both sleeps fall inside one advance");
    assert_eq!(clock.now(), start + step * 3);
}

/// `clock.advance` (README, "Calls"): with `waiters`, first waits until that
/// many waits are pending on the clock; then moves it `ms` forward; null.
pub(crate) async fn advance(run: &Run, spec: &Value) -> Called {
    let Some(clock) = run.clock.as_ref() else {
        run.problem("clock.advance needs setup.virtual_clock".to_owned());
        return Ok(Value::Null);
    };
    let waiters = spec["waiters"]
        .as_u64()
        .and_then(|waiters| usize::try_from(waiters).ok())
        .unwrap_or(0);
    let pended = tokio::time::timeout(WAITERS_BOUND, async {
        while clock.pending() < waiters {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    if pended.is_err() {
        run.problem(format!(
            "{waiters} waits never pended on the clock within {WAITERS_BOUND:?}"
        ));
        return Ok(Value::Null);
    }
    let ms = spec["ms"].as_u64().unwrap_or_default();
    clock.advance(Duration::from_millis(ms), Some(run)).await;
    Ok(Value::Null)
}

/// The clock of a scenario that sets `setup.virtual_clock`, set on `kit`;
/// `None` for one that does not.
pub(crate) fn of(setup: &Value, kit: &crate::Kit) -> Option<Arc<VirtualClock>> {
    if setup["virtual_clock"] != true {
        return None;
    }
    let clock = Arc::new(VirtualClock::new());
    let read: Arc<dyn Clock> = Arc::<VirtualClock>::clone(&clock);
    roomkit::testing::set_clock(kit, read);
    Some(clock)
}
