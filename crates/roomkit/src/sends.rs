//! What guards a transport's sends (RFC §10.2 step 3d, §13.1, §13.2), as
//! the Python implementation's `EventRouter` guards them: the channel's
//! circuit breaker, its binding's rate limit, then its binding's retry
//! policy around `deliver()` (RMK-1048).
//!
//! - The breaker is the channel's, every room's sends sharing it: five
//!   failed sends in a row open it, and its sends are then skipped, failed
//!   `DeliveryFailed`, `circuit_breaker_open`, until 60 seconds later one
//!   probe is let through; a send that succeeds closes it. A send whose
//!   failure declares itself final (`retryable: false`), a missing
//!   recipient's among them, counts neither as a failure nor as a success.
//!   Its opening and its closing are framework events
//!   (`circuit_breaker_opened`, `circuit_breaker_closed`), emitted without
//!   waiting for their handlers.
//! - The rate limit is a bucket of tokens per channel, refilled at the
//!   binding's rate and holding a second of it (one at least): a send
//!   waits for its token.
//! - The retry policy sends again a failure that may be retried: the
//!   error's own word first (`retryable`), then the policy's list of
//!   classes, the error's Python class or a base of it; the delay doubles
//!   from the policy's base, up to its most.
//!
//! The breaker's cooldown and the retries' delays are read on the kit's
//! clock (`crate::clock`), tokio's unless a test set its own.

use std::collections::HashMap;
use std::error::Error;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use roomkit_core::model::{
    ChannelBinding, ChannelId, ChannelOutput, RateLimit, RetryPolicy, RoomContext, RoomEvent,
};
use roomkit_core::ops::FrameworkEvent as CoreEvent;
use roomkit_core::ops::failure_log::{self, Log};
use tokio::time::Instant;

use crate::ClassedError;
use crate::channel::{ChannelError, DynChannel};
use crate::clock::{Clock, TokioClock};
use crate::error::RoomKitError;

/// The failed sends in a row that open a channel's breaker.
const FAILURE_THRESHOLD: u32 = 5;

/// How long an open breaker skips the channel's sends before it lets one
/// probe through.
const RECOVERY: Duration = Duration::from_secs(60);

/// How many seconds of its rate a channel's bucket holds.
const BURST_SECONDS: f64 = 1.0;

/// What a send skipped by an open breaker fails with: Python's code and
/// message.
pub(crate) const CIRCUIT_OPEN: (&str, &str) = ("DeliveryFailed", "circuit_breaker_open");

/// The breakers and the buckets of the kit's transports, by channel, and
/// the clock the breakers and the retries read.
#[derive(Debug)]
pub(crate) struct Sends {
    breakers: Mutex<HashMap<ChannelId, Breaker>>,
    buckets: Mutex<HashMap<ChannelId, Bucket>>,
    clock: Mutex<Arc<dyn Clock>>,
}

impl Default for Sends {
    fn default() -> Self {
        Self {
            breakers: Mutex::default(),
            buckets: Mutex::default(),
            clock: Mutex::new(Arc::new(TokioClock)),
        }
    }
}

/// Why a message past its channel's inbound rate is refused: Python's
/// reason.
pub(crate) const RATE_LIMITED: &str = "rate_limited";

/// The kit's inbound rate limit and its buckets, by channel: Python's
/// `inbound_rate_limit` and the `TokenBucketRateLimiter` that holds it.
#[derive(Debug)]
pub(crate) struct InboundLimit {
    limit: RateLimit,
    buckets: Mutex<HashMap<ChannelId, Bucket>>,
}

impl InboundLimit {
    /// The buckets of `limit`, each full at its channel's first message.
    pub(crate) fn new(limit: RateLimit) -> Self {
        Self {
            limit,
            buckets: Mutex::default(),
        }
    }

    /// Takes a token from `channel_id`'s bucket: whether its message is
    /// within the limit. A limit with no bound refuses nothing.
    pub(crate) fn acquire(&self, channel_id: &ChannelId) -> bool {
        let Some(rate) = rate_per_second(&self.limit) else {
            return true;
        };
        Guard::of(lock(&self.buckets), channel_id).take(rate, Instant::now())
    }
}

/// A send the channel's open breaker skipped: nothing was sent.
#[derive(Debug)]
pub(crate) struct CircuitOpen;

impl Sends {
    /// Sends `event` through `channel` as `binding` guards it, the
    /// breaker's transitions emitted through `emit`: the channel's answer,
    /// or its last failure.
    ///
    /// # Errors
    ///
    /// Returns [`CircuitOpen`] when the channel's breaker skipped the send.
    pub(crate) async fn deliver(
        &self,
        channel: &dyn DynChannel,
        binding: ChannelBinding,
        event: RoomEvent,
        context: RoomContext,
        emit: impl Fn(CoreEvent),
    ) -> Result<Result<ChannelOutput, ChannelError>, CircuitOpen> {
        let channel_id = binding.channel_id.clone();
        let clock = self.clock();
        let Some(admission) = self.breaker(&channel_id).entry().admit(clock.now()) else {
            tracing::warn!(target: "roomkit::delivery", channel_id = %channel_id, "the channel's circuit breaker is open: the send is skipped");
            return Err(CircuitOpen);
        };
        if let Some(limit) = &binding.rate_limit {
            self.wait_for_token(&channel_id, limit).await;
        }
        let policy = binding.retry_policy.clone();
        let answered = match &policy {
            Some(policy) => {
                retrying(policy, &*clock, || {
                    channel.deliver(event.clone(), binding.clone(), context.clone())
                })
                .await
            }
            None => channel.deliver(event, binding, context).await,
        };
        let transition = match &answered {
            Ok(_) => self.breaker(&channel_id).entry().succeeded(),
            Err(error) => {
                log_failed(&channel_id, &**error);
                if declared_retryable(&**error) == Some(false) {
                    self.breaker(&channel_id).entry().release_probe(&admission);
                    None
                } else {
                    self.breaker(&channel_id).entry().failed(clock.now())
                }
            }
        };
        match transition {
            Some(Transition::Opened) => emit(CoreEvent::circuit_breaker_opened(channel_id)),
            Some(Transition::Closed) => emit(CoreEvent::circuit_breaker_closed(channel_id)),
            None => {}
        }
        Ok(answered)
    }

    /// Waits until the channel's bucket holds a token for a send under
    /// `limit`, and takes it.
    async fn wait_for_token(&self, channel_id: &ChannelId, limit: &RateLimit) {
        let Some(rate) = rate_per_second(limit) else {
            return;
        };
        loop {
            if self.bucket(channel_id).take(rate, Instant::now()) {
                return;
            }
            // A rate so small that its wait overflows a `Duration` waits
            // the longest one, as Python's limiter sleeps.
            let wait = Duration::try_from_secs_f64(1.0 / rate).unwrap_or(Duration::MAX);
            tokio::time::sleep(wait).await;
        }
    }

    /// Has the breakers and the retries read `clock` from now on.
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *lock(&self.clock) = clock;
    }

    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&lock(&self.clock))
    }

    fn breaker(&self, channel_id: &ChannelId) -> Guard<'_, Breaker> {
        Guard::of(lock(&self.breakers), channel_id)
    }

    fn bucket(&self, channel_id: &ChannelId) -> Guard<'_, Bucket> {
        Guard::of(lock(&self.buckets), channel_id)
    }
}

/// One channel's entry of a map, held locked.
struct Guard<'a, T> {
    map: MutexGuard<'a, HashMap<ChannelId, T>>,
    channel_id: ChannelId,
}

impl<'a, T: Default> Guard<'a, T> {
    fn of(map: MutexGuard<'a, HashMap<ChannelId, T>>, channel_id: &ChannelId) -> Self {
        Self {
            map,
            channel_id: channel_id.clone(),
        }
    }

    fn entry(&mut self) -> &mut T {
        self.map.entry(self.channel_id.clone()).or_default()
    }
}

impl Guard<'_, Bucket> {
    fn take(&mut self, rate: f64, now: Instant) -> bool {
        self.entry().take(rate, now)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A breaker's transition, which a framework event reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transition {
    Opened,
    Closed,
}

/// A channel's circuit breaker (roomkit's `CircuitBreaker`): closed, open
/// once its failures in a row reach the threshold, half-open, one probe let
/// through, once the recovery passed. A probe that never ended, its send
/// cut by the kit's close, lets another through once the recovery passed
/// again since it went, where Python's breaker would stay open for good.
#[derive(Debug, Default)]
struct Breaker {
    failures: u32,
    opened_at: Option<Instant>,
    probe: Option<Arc<Instant>>,
}

/// Only an attempt admitted during recovery owns a probe it can release.
enum Admission {
    Ordinary,
    Probe(Arc<Instant>),
}

impl Breaker {
    fn admit(&mut self, now: Instant) -> Option<Admission> {
        let Some(opened_at) = self.opened_at else {
            return Some(Admission::Ordinary);
        };
        let recovered = |since: Instant| now.duration_since(since) >= RECOVERY;
        if recovered(opened_at) && self.probe.as_deref().is_none_or(|&at| recovered(at)) {
            let probe = Arc::new(now);
            self.probe = Some(Arc::clone(&probe));
            return Some(Admission::Probe(probe));
        }
        None
    }

    fn release_probe(&mut self, admission: &Admission) {
        if let Admission::Probe(owner) = admission
            && self
                .probe
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(active, owner))
        {
            self.probe = None;
        }
    }

    /// A send succeeded: the breaker closes, which is a transition when it
    /// was open.
    fn succeeded(&mut self) -> Option<Transition> {
        let was_open = self.opened_at.is_some();
        *self = Self::default();
        was_open.then_some(Transition::Closed)
    }

    /// A send failed at `now`: past the threshold the breaker opens again,
    /// a transition when it was closed.
    fn failed(&mut self, now: Instant) -> Option<Transition> {
        self.failures = self.failures.saturating_add(1);
        if self.failures < FAILURE_THRESHOLD {
            return None;
        }
        let was_open = self.opened_at.is_some();
        self.opened_at = Some(now);
        self.probe = None;
        (!was_open).then_some(Transition::Opened)
    }
}

/// A channel's bucket of tokens (roomkit's `TokenBucketRateLimiter`).
#[derive(Debug, Default)]
struct Bucket {
    /// Its tokens and when they were counted; `None` before its first send,
    /// when it is full.
    held: Option<(f64, Instant)>,
}

impl Bucket {
    /// Takes a token at `rate` per second, at `now`, if it holds one.
    fn take(&mut self, rate: f64, now: Instant) -> bool {
        let most = (rate * BURST_SECONDS).max(1.0);
        let (tokens, counted) = self.held.unwrap_or((most, now));
        let tokens = (tokens + now.duration_since(counted).as_secs_f64() * rate).min(most);
        if tokens >= 1.0 {
            self.held = Some((tokens - 1.0, now));
            true
        } else {
            self.held = Some((tokens, now));
            false
        }
    }
}

/// The sends a second `limit` allows, its most precise bound first; `None`
/// for no bound.
fn rate_per_second(limit: &RateLimit) -> Option<f64> {
    let rate = limit
        .max_per_second
        .or(limit.max_per_minute.map(|per_minute| per_minute / 60.0))
        .or(limit.max_per_hour.map(|per_hour| per_hour / 3600.0))?;
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

/// `send`, tried again under `policy` while it fails with an error that may
/// be retried (roomkit's `retry_with_backoff`), each retry waiting its delay
/// on `clock`; its last answer.
async fn retrying<F, Fut>(
    policy: &RetryPolicy,
    clock: &dyn Clock,
    mut send: F,
) -> Result<ChannelOutput, ChannelError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<ChannelOutput, ChannelError>>,
{
    let mut attempt: u32 = 0;
    loop {
        let error = match send().await {
            Ok(output) => return Ok(output),
            Err(error) => error,
        };
        if !retryable(&error, policy) || attempt >= policy.max_retries {
            return Err(error);
        }
        let delay = delay(policy, attempt);
        tracing::warn!(
            target: "roomkit::delivery",
            attempt = attempt + 1,
            of = policy.max_retries + 1,
            delay_seconds = delay.as_secs_f64(),
            "a send failed: it is tried again"
        );
        clock.sleep(delay).await;
        attempt += 1;
    }
}

/// The delay before the try after `attempt`: the base grown by the
/// exponent at each attempt, at most the policy's most.
fn delay(policy: &RetryPolicy, attempt: u32) -> Duration {
    let grown = policy.base_delay_seconds
        * policy
            .exponential_base
            .powi(i32::try_from(attempt).unwrap_or(i32::MAX));
    let seconds = grown.min(policy.max_delay_seconds);
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::ZERO)
}

/// Logs that the send to `channel_id` failed for good with `error`, its
/// retries spent, once, as Python's `log_failure` logs a delivery (RFC
/// §15.2, RMK-2500): a missing recipient as a warning naming the key its
/// binding lacks; any other as the failure log reads the error's record, a
/// provider's error at the level its status calls for with its provider
/// and its status, any other an error.
fn log_failed(channel_id: &ChannelId, error: &(dyn Error + 'static)) {
    if let Some(recipient_key) = crate::raised::missing_recipient(error) {
        tracing::warn!(target: "roomkit::core::delivery", channel_id = %channel_id, recipient_key,
            "Delivery to {channel_id} refused: the binding has no {recipient_key}");
        return;
    }
    let record = crate::raised::record(error, crate::turns::CHANNEL_ERROR);
    let what = format!("Delivery to {channel_id}");
    failure_log::log_failure(Log::Delivery, &record, &what, false);
}

/// What a send's failure says of whether a retry of it may succeed, as
/// Python reads any exception's `retryable` attribute (RFC §13.2): a
/// boolean [`attribute`](crate::raised::attribute), `None` for any other
/// or none. A failure that says `false` says the request was wrong, not
/// that the provider is down: it is not tried again, and the channel's
/// breaker, which every room on the channel shares, counts it neither as
/// a failure nor as a success (§13.1).
fn declared_retryable(error: &(dyn Error + 'static)) -> Option<bool> {
    crate::raised::attribute(error, crate::raised::RETRYABLE)?.as_bool()
}

/// Whether `error` may be tried again under `policy` (RFC §13.2): never
/// the send's own cancel, which Python's retry, catching `Exception`, lets
/// through; the error's own word first, as [`declared_retryable`] reads
/// it; then the policy's list, its class or a base of it, every error
/// retried without one.
fn retryable(error: &ChannelError, policy: &RetryPolicy) -> bool {
    let kit_error = error.downcast_ref::<RoomKitError>();
    if matches!(kit_error, Some(RoomKitError::Cancelled)) {
        return false;
    }
    if let Some(declared) = declared_retryable(&**error) {
        return declared;
    }
    let Some(classes) = &policy.retryable_errors else {
        return true;
    };
    let names = class_names(error, kit_error);
    classes.iter().any(|listed| names.contains(listed))
}

/// The names of `error`'s Python class and of the classes it derives from,
/// as Python's retry reads its type's MRO: those of the class it is raised
/// as ([`remote_class_names`] for one raised across the turn backend,
/// [`local_class_names`] for any other), then `Exception`,
/// `BaseException` and `object`, which every error derives from
/// (RMK-2500).
fn class_names(error: &ChannelError, kit_error: Option<&RoomKitError>) -> Vec<String> {
    let mut names = match kit_error {
        Some(RoomKitError::RemoteTurn { kind, bases, .. }) => remote_class_names(kind, bases),
        _ => local_class_names(error, kit_error),
    };
    names.extend(["Exception", "BaseException", "object"].map(str::to_owned));
    names
}

/// The names of the class `error` is raised as and of the bases Python
/// gives it, below `Exception`: a kit error's class, or the one a
/// [`ClassedError`] names, then the bases Python gives a class it knows
/// (`TimeoutError` derives from `OSError`, a kit error's class from
/// `RoomKitError`). A kit error of a class Python does not know derives
/// from `RoomKitError`, but for a built-in group and for the error a kit
/// error holds, which Python raises itself: a realtime failure's cause,
/// the record of what a part of the kit raised (RMK-2500). An error of no
/// class reads as `ChannelError`.
fn local_class_names(error: &ChannelError, kit_error: Option<&RoomKitError>) -> Vec<String> {
    let class = match (kit_error, error.downcast_ref::<ClassedError>()) {
        (Some(kit), _) => kit.class_name(),
        (None, Some(classed)) => classed.class().to_owned(),
        (None, None) => "ChannelError".to_owned(),
    };
    let bases = crate::turns::wire::python_bases(&class);
    let derives_from_roomkit = kit_error.is_some_and(|kit| {
        !matches!(
            kit,
            RoomKitError::ExceptionGroup { .. }
                | RoomKitError::Realtime(_)
                | RoomKitError::Lock(_)
                | RoomKitError::Router(_)
                | RoomKitError::Identity(_)
                | RoomKitError::Channel { .. }
        )
    });
    let mut names = vec![class];
    match bases {
        Some(bases) => names.extend(bases.into_iter().map(str::to_owned)),
        None if derives_from_roomkit => names.push("RoomKitError".to_owned()),
        None => {}
    }
    names
}

/// The names of the classes of the `RemoteTurnError` Python's codec
/// rebuilds an error raised across the turn backend as, of the class
/// `kind` deriving from `bases` (RMK-2500): `RemoteTurnError`, which
/// derives from `RoomKitError`, then the nearest of its classes Python
/// rebuilds and that class's bases. Not `kind`'s own name, a class Python
/// does not load, unless it rebuilds it.
fn remote_class_names(kind: &str, bases: &[String]) -> Vec<String> {
    let mut names = vec!["RemoteTurnError".to_owned(), "RoomKitError".to_owned()];
    if let Some(ancestor) = crate::raised::nearest_rebuilt(kind, bases) {
        let name = ancestor.rsplit_once(':').map_or(ancestor, |(_, name)| name);
        let bases = crate::turns::wire::python_bases(name).unwrap_or_default();
        names.push(name.to_owned());
        names.extend(bases.into_iter().map(str::to_owned));
    }
    names
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    /// A rate so small that its wait overflows a `Duration` waits all the
    /// same, as Python's limiter sleeps
    /// (`tasks/probes/step5-review/py_tiny_rate.out`).
    #[tokio::test]
    async fn a_tiny_rate_s_wait_waits() {
        let sends = Sends::default();
        let channel_id = ChannelId::new("c").unwrap();
        let limit = RateLimit {
            max_per_hour: Some(1e-16),
            ..RateLimit::default()
        };
        sends.wait_for_token(&channel_id, &limit).await;
        let second = sends.wait_for_token(&channel_id, &limit);
        let waited = tokio::time::timeout(Duration::from_millis(10), second).await;
        assert!(waited.is_err());
    }

    /// The breaker's states (roomkit's `CircuitBreaker`): open at the fifth
    /// failure in a row, one probe through once the recovery passed; a
    /// probe that never ended lets another through a recovery later, so a
    /// send the kit's close cut cannot leave the channel closed for good.
    #[test]
    fn an_open_breaker_lets_one_probe_through_per_recovery() {
        let start = Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        let mut breaker = Breaker::default();
        let opened: Vec<Option<Transition>> = (0..5).map(|_| breaker.failed(at(0))).collect();
        let allowed = [
            breaker.admit(at(59)).is_some(),
            breaker.admit(at(60)).is_some(),
            breaker.admit(at(61)).is_some(),
            breaker.admit(at(119)).is_some(),
            breaker.admit(at(120)).is_some(),
        ];
        assert_eq!(
            (
                opened.last().copied().flatten(),
                allowed,
                breaker.succeeded()
            ),
            (
                Some(Transition::Opened),
                [false, true, false, false, true],
                Some(Transition::Closed)
            )
        );
    }

    #[test]
    fn a_late_refusal_can_only_release_its_own_probe() {
        let mut breaker = Breaker::default();
        let start = Instant::now();
        let ordinary = breaker.admit(start).unwrap();
        for _ in 0..FAILURE_THRESHOLD {
            breaker.failed(start);
        }
        let expired = breaker.admit(start + RECOVERY).unwrap();
        let now = start + 2 * RECOVERY;
        let active = breaker.admit(now).unwrap();

        for stale in [&ordinary, &expired] {
            breaker.release_probe(stale);
            assert!(breaker.admit(now).is_none());
        }
        breaker.release_probe(&active);
        assert_eq!(breaker.failures, FAILURE_THRESHOLD);
        assert_eq!(breaker.opened_at, Some(start));
        assert!(breaker.admit(now).is_some());
        assert_eq!(breaker.succeeded(), Some(Transition::Closed));
    }
}
