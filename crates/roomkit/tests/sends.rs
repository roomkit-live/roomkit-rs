//! What guards a transport's sends (RFC §10.2 step 3d, §13.1, §13.2,
//! RMK-1048), as the Python implementation's `EventRouter` guards them
//! (probed in `tasks/probes/RMK-1048/py_send_guards.py` on roomkit
//! 38ef0625): its binding's retry policy, its binding's rate limit and the
//! channel's circuit breaker.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

#[path = "support/warnings.rs"]
mod warnings;

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, DeliveryResult,
    DeliveryResultStatus, ErrorRecord, InboundMessage, Metadata, ProviderResult, RateLimit,
    RetryPolicy, RoomContext, RoomEvent, RoomId, TextContent,
};
use roomkit::testing::{Clock, RecordingTransport, RecordingTransportOptions, Sleep, set_clock};
use roomkit::turns::ErrorClasses;
use roomkit::turns::wire::ErrorRecord as WireError;
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions, FrameworkEvent,
    ProcessInboundOptions, RealtimeFailure, RoomKit, RoomKitError, RoomKitOptions,
};
use serde_json::{Value, json};
use tokio::time::Instant;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn room_id() -> RoomId {
    RoomId::new("r").unwrap()
}

/// How a send of [`Flaky`] fails.
#[derive(Clone, Copy)]
enum Failure {
    /// A plain error, `flaky`: a boxed error, of no Python class.
    Plain,
    /// A provider's refusal, `E42`, that declares whether it may be
    /// retried, or says nothing of it.
    Refused(Option<bool>),
    /// A refusal the channel issues before contacting its provider.
    NoRecipient,
    /// A provider answer carrying the same code as a pre-send refusal.
    ProviderNoRecipient,
    /// Five provider failures followed by a refusal before the recovery send.
    MissingOnProbe,
    /// Five provider failures followed by a provider's final refusal before
    /// the recovery send.
    RefusedOnProbe,
    /// The send's own cancel, Python's `CancelledError`.
    Cancelled,
    /// An error raised as Python's built-in `TimeoutError`, which derives
    /// from `OSError`, `timed out`.
    ClassedTimeout,
    /// The kit's own timeout, Python's `TimeoutError` too.
    KitTimeout,
    /// An error of the integrator's own class, `CarrierError`, `rejected`,
    /// that declares among its attributes whether it may be retried, or
    /// says nothing of it, as Python's exception carries `retryable`.
    Classed(Option<bool>),
    /// The same error carrying a `retryable` that is no boolean, this
    /// JSON: it says nothing of whether it may be retried, as Python reads
    /// only a boolean `retryable` (RMK-2461).
    ClassedSaying(&'static str),
    /// The `CarrierError` of [`Failure::Classed`], raised as the kit's
    /// realtime failure: Python raises the `CarrierError` itself (RMK-2489).
    RealtimeClassed(Option<bool>),
    /// A `CarrierError` raised across the turn backend, of a class this side
    /// does not rebuild: Python's `RemoteTurnError`, carrying the
    /// `retryable` its record declares, or none (RMK-2489).
    Remote(Option<bool>),
    /// A missing recipient raised under the integrator's own class,
    /// `CarrierError`, declaring nothing of its own: Python's subclass of
    /// `NoRecipientError`, which inherits its `retryable` (RMK-2489) and
    /// its `code`, and keeps its provider's answer (RMK-2496).
    ClassedNoRecipient,
    /// A `CarrierError`, `rejected`, that a channel, the room's lock, the
    /// router or the identity resolver raised, which the kit's error holds
    /// as its record, declaring whether it may be retried or nothing of it:
    /// Python propagates the `CarrierError` itself (RMK-2489).
    Recorded(Holder, Option<bool>),
    /// The error this function builds.
    Raises(fn() -> ChannelError),
}

/// The kit's error that holds the record of what another raised.
type Holder = fn(ErrorRecord) -> RoomKitError;

/// The kit's error holding the record of what each of a channel, the
/// room's lock, the router and the identity resolver raised.
fn holders() -> [Holder; 4] {
    [
        channel_failure,
        RoomKitError::Lock,
        RoomKitError::Router,
        RoomKitError::Identity,
    ]
}

/// The kit's error holding the record of what the channel `ws` raised.
fn channel_failure(error: ErrorRecord) -> RoomKitError {
    RoomKitError::Channel {
        channel_id: channel("ws"),
        error,
    }
}

/// A `CarrierError`, `rejected`, held by `hold`, its record carrying the
/// `retryable` it declares when it is given.
fn recorded(hold: Holder, retryable: Option<bool>) -> RoomKitError {
    let mut record = ErrorRecord::new("CarrierError", "rejected");
    if let Some(retryable) = retryable {
        record
            .attributes
            .insert("retryable".to_owned(), json!(retryable));
    }
    hold(record)
}

/// The message a delivery failing as `failure` reads.
fn message_of(failure: Failure) -> String {
    if let Failure::Recorded(hold, _) = failure {
        return recorded(hold, None).to_string();
    }
    if matches!(failure, Failure::ClassedNoRecipient) {
        "no_recipient".to_owned()
    } else {
        "rejected".to_owned()
    }
}

/// A transport whose first `failures` sends fail as `failure`, noting when
/// each send was made.
#[derive(Clone)]
struct Flaky {
    failures: usize,
    failure: Failure,
    sent_at: Arc<Mutex<Vec<Instant>>>,
}

impl Flaky {
    fn new(failures: usize, failure: Failure) -> Self {
        Self {
            failures,
            failure,
            sent_at: Arc::default(),
        }
    }

    fn sends(&self) -> usize {
        self.sent_at.lock().unwrap().len()
    }

    /// The time between two sends, in milliseconds.
    fn gaps(&self) -> Vec<u128> {
        let sent_at = self.sent_at.lock().unwrap();
        sent_at
            .iter()
            .zip(sent_at.iter().skip(1))
            .map(|(earlier, later)| later.duration_since(*earlier).as_millis())
            .collect()
    }
}

impl Channel for Flaky {
    fn channel_id(&self) -> ChannelId {
        channel("ws")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::WEBSOCKET
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Transport
    }

    fn recipient_key(&self) -> Option<String> {
        None
    }

    fn on_event(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        let mut sent_at = self.sent_at.lock().unwrap();
        sent_at.push(Instant::now());
        let answer = if sent_at.len() > self.failures {
            Ok(ChannelOutput::empty())
        } else {
            Err(match self.failure {
                Failure::MissingOnProbe | Failure::RefusedOnProbe
                    if sent_at.len() < self.failures =>
                {
                    "provider busy".into()
                }
                Failure::MissingOnProbe | Failure::NoRecipient => {
                    RoomKitError::no_recipient("ws", "customer").into()
                }
                Failure::ProviderNoRecipient => RoomKitError::ProviderDelivery {
                    result: missing_recipient_result(),
                }
                .into(),
                Failure::Plain => "flaky".into(),
                Failure::Cancelled => RoomKitError::Cancelled.into(),
                Failure::ClassedTimeout => {
                    ClassedError::new("TimeoutError", std::io::Error::other("timed out")).into()
                }
                Failure::KitTimeout => RoomKitError::Timeout.into(),
                Failure::Refused(declared) => refused(declared).into(),
                Failure::Classed(declared) => classed(declared.map(Value::from)).into(),
                Failure::ClassedSaying(said) => {
                    classed(Some(serde_json::from_str(said).unwrap())).into()
                }
                Failure::RefusedOnProbe => refused(Some(false)).into(),
                Failure::RealtimeClassed(declared) => {
                    RoomKitError::Realtime(RealtimeFailure::new(classed(declared.map(Value::from))))
                        .into()
                }
                Failure::Remote(declared) => remote(declared).into(),
                Failure::ClassedNoRecipient => {
                    ClassedError::new("CarrierError", RoomKitError::no_recipient("ws", "customer"))
                        .into()
                }
                Failure::Recorded(hold, declared) => recorded(hold, declared).into(),
                Failure::Raises(raise) => raise(),
            })
        };
        ready(answer)
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(Ok(roomkit::default_inbound_event(self, &message, &context)))
    }
}

/// A provider's refusal, `E42`, `rejected`, declaring `retryable` when it
/// is given.
fn refused(retryable: Option<bool>) -> RoomKitError {
    let mut metadata = serde_json::from_value::<Metadata>(json!({ "code": "E42" })).unwrap();
    if let Some(retryable) = retryable {
        metadata.insert("retryable".to_owned(), json!(retryable));
    }
    RoomKitError::ProviderDelivery {
        result: ProviderResult {
            error: Some("rejected".to_owned()),
            metadata,
            ..ProviderResult::new(false)
        },
    }
}

/// A `CarrierError`, `rejected`, raised across the turn backend by a host
/// whose class this side does not rebuild, its record carrying the
/// `retryable` it declares when it is given.
fn remote(retryable: Option<bool>) -> RoomKitError {
    let mut record = WireError::new("carrier:CarrierError", "rejected");
    if let Some(retryable) = retryable {
        record
            .attributes
            .insert("retryable".to_owned(), json!(retryable));
    }
    ErrorClasses::default().rebuild(&record)
}

/// An error of the integrator's own class, `CarrierError`, `rejected`,
/// carrying the `retryable` it declares when it is given.
fn classed(retryable: Option<Value>) -> ClassedError {
    let mut attributes = Metadata::new();
    if let Some(retryable) = retryable {
        attributes.insert("retryable".to_owned(), retryable);
    }
    ClassedError::new("CarrierError", std::io::Error::other("rejected")).with_attributes(attributes)
}

/// What a delivery to `ws` read: its status, and its error's code, message
/// and retryability.
type Read = (DeliveryResultStatus, Option<(String, String, bool)>);

/// Sends `messages` messages to a room where `ws` is bound as `options`
/// says; what each delivery to it read, and the framework events of its
/// breaker, in order. Between two messages, `pause` passes.
async fn sent(
    ws: &Flaky,
    messages: usize,
    pause: Duration,
    options: AttachChannelOptions,
) -> (Vec<Read>, Vec<(String, Metadata)>) {
    let (deliveries, events) = send_results(ws, messages, |_| pause, options).await;
    let read = deliveries
        .into_iter()
        .map(|delivery| {
            (
                delivery.status,
                delivery
                    .error
                    .map(|error| (error.code, error.message, error.retryable)),
            )
        })
        .collect();
    (read, events)
}

async fn send_results(
    ws: &Flaky,
    messages: usize,
    pause: impl Fn(usize) -> Duration,
    options: AttachChannelOptions,
) -> (Vec<DeliveryResult>, Vec<(String, Metadata)>) {
    send_results_on(None, ws, messages, pause, options).await
}

/// [`send_results`] on a kit whose breakers and retries read `clock`, when
/// one is given.
async fn send_results_on(
    clock: Option<Arc<dyn Clock>>,
    ws: &Flaky,
    messages: usize,
    pause: impl Fn(usize) -> Duration,
    options: AttachChannelOptions,
) -> (Vec<DeliveryResult>, Vec<(String, Metadata)>) {
    let kit = RoomKit::new(RoomKitOptions::default());
    if let Some(clock) = clock {
        set_clock(&kit, clock);
    }
    let breaker_events: Arc<Mutex<Vec<(String, Metadata)>>> = Arc::default();
    for name in ["circuit_breaker_opened", "circuit_breaker_closed"] {
        let noting = Arc::clone(&breaker_events);
        kit.on(name, move |event: FrameworkEvent| {
            noting
                .lock()
                .unwrap()
                .push((event.r#type.clone(), event.data.clone()));
            async {}
        })
        .unwrap();
    }
    let sms = RecordingTransport::new(
        channel("sms"),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(sms).unwrap();
    kit.register_channel(ws.clone()).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room_id()),
        ..Default::default()
    })
    .await
    .unwrap();
    kit.attach_channel(&room_id(), &channel("sms"), AttachChannelOptions::default())
        .await
        .unwrap();
    kit.attach_channel(&room_id(), &channel("ws"), options)
        .await
        .unwrap();
    let mut read = Vec::new();
    for n in 0..messages {
        if n > 0 {
            tokio::time::sleep(pause(n)).await;
        }
        let text = TextContent::new(format!("m{n}"));
        let message = InboundMessage::new(channel("sms"), "+15550001", text);
        let routed = ProcessInboundOptions {
            room_id: Some(room_id()),
            ..Default::default()
        };
        let result = kit.process_inbound(message, routed).await.unwrap();
        let delivery = result
            .delivery_results
            .get(&channel("ws"))
            .cloned()
            .unwrap();
        read.push(delivery);
    }
    kit.close().await.unwrap();
    let events = breaker_events.lock().unwrap().clone();
    (read, events)
}

/// A clock the test sets (Python's `tests/media_clock.py` `SetClock`): it
/// reads what the test moved it to, and each wait on it is recorded and
/// ends at once.
#[derive(Debug)]
struct SetClock {
    start: Instant,
    moved: Mutex<Duration>,
    slept: Mutex<Vec<Duration>>,
}

impl SetClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            start: Instant::now(),
            moved: Mutex::default(),
            slept: Mutex::default(),
        })
    }

    fn advance(&self, by: Duration) {
        *self.moved.lock().unwrap() += by;
    }
}

impl Clock for SetClock {
    fn now(&self) -> Instant {
        self.start + *self.moved.lock().unwrap()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.slept.lock().unwrap().push(duration);
        Box::pin(ready(()))
    }
}

fn retrying(policy: RetryPolicy) -> AttachChannelOptions {
    AttachChannelOptions {
        retry_policy: Some(policy),
        ..Default::default()
    }
}

fn policy(max_retries: u32, retryable_errors: Option<&[&str]>) -> RetryPolicy {
    RetryPolicy {
        max_retries,
        base_delay_seconds: 0.01,
        retryable_errors: retryable_errors
            .map(|names| names.iter().map(|n| (*n).to_owned()).collect()),
        ..RetryPolicy::default()
    }
}

fn sent_ok() -> Read {
    (DeliveryResultStatus::Sent, None)
}

fn failed(code: &str, message: &str, retryable: bool) -> Read {
    (
        DeliveryResultStatus::Failed,
        Some((code.to_owned(), message.to_owned(), retryable)),
    )
}

/// RFC §13.2: a send that fails is tried again within the policy's
/// retries, an error that says it may not be retried sent once, the
/// policy's list matching the error's class or a base of it; a send's own
/// cancel is never tried again, as Python's retry catches no
/// `CancelledError` (`tasks/probes/step5-review/py_agent_errors.out`: one
/// send, `CancelledError`, retryable), its message the kit error's words
/// as every kit error's, where Python's `str()` of it is empty; the delay
/// grows by the exponent from the base, up to the most.
#[tokio::test(start_paused = true)]
async fn a_failed_send_is_tried_again_as_its_binding_s_policy_says() {
    let cases = [
        (
            Flaky::new(1, Failure::Plain),
            policy(1, None),
            (2, sent_ok()),
        ),
        (
            Flaky::new(3, Failure::Plain),
            policy(2, None),
            (3, failed("ChannelError", "flaky", true)),
        ),
        (
            Flaky::new(3, Failure::Refused(Some(false))),
            policy(2, None),
            (1, failed("E42", "rejected", false)),
        ),
        // An error of the integrator's own class is believed as a
        // provider's refusal is, whatever the policy's list (RMK-2461).
        (
            Flaky::new(3, Failure::Classed(Some(false))),
            policy(2, None),
            (1, failed("CarrierError", "rejected", false)),
        ),
        (
            Flaky::new(1, Failure::Classed(Some(true))),
            policy(1, Some(&["ValueError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::Classed(None)),
            policy(1, Some(&["ValueError"])),
            (1, failed("CarrierError", "rejected", true)),
        ),
        // A `retryable` that is no boolean says nothing: the policy's
        // list decides, as Python's `isinstance(declared, bool)` does.
        (
            Flaky::new(1, Failure::ClassedSaying("\"false\"")),
            policy(1, Some(&["CarrierError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::ClassedSaying("\"true\"")),
            policy(1, Some(&["ValueError"])),
            (1, failed("CarrierError", "rejected", true)),
        ),
        (
            Flaky::new(3, Failure::Plain),
            policy(2, Some(&["TimeoutError"])),
            (1, failed("ChannelError", "flaky", true)),
        ),
        (
            Flaky::new(1, Failure::Plain),
            policy(2, Some(&["Exception"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(3, Failure::Cancelled),
            policy(2, Some(&["BaseException"])),
            (
                1,
                failed("CancelledError", &RoomKitError::Cancelled.to_string(), true),
            ),
        ),
        // Python's class chain: a TimeoutError derives from OSError, not
        // from RoomKitError, whether a channel raised it or the kit.
        (
            Flaky::new(1, Failure::ClassedTimeout),
            policy(1, Some(&["TimeoutError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::ClassedTimeout),
            policy(1, Some(&["OSError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::ClassedTimeout),
            policy(1, Some(&["RoomKitError", "ValueError"])),
            (1, failed("TimeoutError", "timed out", true)),
        ),
        (
            Flaky::new(1, Failure::KitTimeout),
            policy(1, Some(&["OSError"])),
            (2, sent_ok()),
        ),
    ];
    for (ws, policy, (sends, read)) in cases {
        let (reads, _) = sent(&ws, 1, Duration::ZERO, retrying(policy)).await;
        assert_eq!((ws.sends(), reads), (sends, vec![read]));
    }
    let ws = Flaky::new(3, Failure::Plain);
    let grown = RetryPolicy {
        max_retries: 3,
        base_delay_seconds: 0.02,
        exponential_base: 2.0,
        max_delay_seconds: 0.03,
        ..RetryPolicy::default()
    };
    let (reads, _) = sent(&ws, 1, Duration::ZERO, retrying(grown)).await;
    assert_eq!((ws.gaps(), reads), (vec![20, 30, 30], vec![sent_ok()]));
}

/// RFC §13.2: the `retryable` a send's error declares is read through what
/// holds the error, as its class is (RMK-2489): a realtime failure's
/// cause, a record from across the turn backend, the record of what a
/// channel, the room's lock, the router or the identity resolver raised,
/// and a missing recipient under the integrator's class, which declares
/// none of its own, as Python's subclass of `NoRecipientError` inherits
/// its `false`. A closed kit's `true` and `kit_closed` are inherited the
/// same, under the integrator's class or by a record whose class derives
/// from `KitClosedError` and declares nothing (RMK-2496). The delivery
/// result says it too.
#[tokio::test(start_paused = true)]
async fn an_error_s_word_is_read_through_what_holds_it() {
    let cases = [
        (
            Flaky::new(3, Failure::RealtimeClassed(Some(false))),
            policy(2, None),
            (1, failed("CarrierError", "rejected", false)),
        ),
        (
            Flaky::new(1, Failure::RealtimeClassed(Some(true))),
            policy(1, Some(&["ValueError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(3, Failure::Remote(Some(false))),
            policy(2, None),
            (1, failed("CarrierError", "rejected", false)),
        ),
        (
            Flaky::new(1, Failure::Remote(Some(true))),
            policy(1, Some(&["ValueError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::Remote(None)),
            policy(1, Some(&["ValueError"])),
            (1, failed("CarrierError", "rejected", true)),
        ),
        (
            Flaky::new(3, Failure::ClassedNoRecipient),
            policy(2, None),
            (1, failed("no_recipient", "no_recipient", false)),
        ),
        (
            Flaky::new(3, Failure::Raises(remote_kit_closed)),
            policy(1, Some(&["ValueError"])),
            (2, failed("kit_closed", "rejected", true)),
        ),
        (
            Flaky::new(3, Failure::Raises(classed_kit_closed)),
            policy(1, Some(&["ValueError"])),
            (2, failed("kit_closed", "the kit is closed", true)),
        ),
        (
            Flaky::new(1, Failure::Recorded(channel_failure, Some(true))),
            policy(1, Some(&["ValueError"])),
            (2, sent_ok()),
        ),
        (
            Flaky::new(1, Failure::Recorded(channel_failure, None)),
            policy(1, Some(&["ValueError"])),
            (
                1,
                failed("CarrierError", "channel ws failed: rejected", true),
            ),
        ),
    ];
    let held = holders().map(|hold| {
        let failure = Failure::Recorded(hold, Some(false));
        let read = failed("CarrierError", &message_of(failure), false);
        (Flaky::new(3, failure), policy(2, None), (1, read))
    });
    for (ws, policy, (sends, read)) in cases.into_iter().chain(held) {
        let (reads, _) = sent(&ws, 1, Duration::ZERO, retrying(policy)).await;
        assert_eq!((ws.sends(), reads), (sends, vec![read]));
    }
}

/// A `CarrierError`, `rejected`, raised across the turn backend by a class
/// deriving from `KitClosedError`, its record declaring nothing.
fn remote_kit_closed() -> ChannelError {
    let mut record = WireError::new("carrier:CarrierError", "rejected");
    record.bases = vec![
        "roomkit.core.exceptions:KitClosedError".to_owned(),
        "roomkit.core.exceptions:RoomKitError".to_owned(),
    ];
    ErrorClasses::default().rebuild(&record).into()
}

/// A closed kit raised under the integrator's own class, `CarrierError`,
/// declaring nothing of its own.
fn classed_kit_closed() -> ChannelError {
    ClassedError::new("CarrierError", RoomKitError::KitClosed).into()
}

/// RFC §5.13: a failed send's delivery result reads what the error it
/// raised declares through what holds it, as Python's reads the exception
/// (RMK-2496): the `code` and `retryable` a realtime failure's cause, a
/// record from across the turn backend or the record a channel's failure
/// holds carries, or a class over a kit error overrides; and the provider's
/// refusal a kit error held under the
/// integrator's class or in a realtime failure carries, its message id
/// and its answer kept. Probed on Python's main in RMK-2496.
#[tokio::test(start_paused = true)]
async fn a_delivery_result_reads_what_the_held_error_declares() {
    type Expected = ((&'static str, &'static str, bool), Option<ProviderResult>);
    let cases: [(fn() -> ChannelError, Expected); 10] = [
        (
            || classed_over(RoomKitError::no_recipient("ws", "customer"), json!({})),
            (
                ("no_recipient", "no_recipient", false),
                Some(missing_recipient_result()),
            ),
        ),
        (
            || {
                let overridden = json!({"retryable": true});
                classed_over(RoomKitError::no_recipient("ws", "customer"), overridden)
            },
            (
                ("no_recipient", "no_recipient", true),
                Some(missing_recipient_result()),
            ),
        ),
        (
            || {
                classed_over(
                    RoomKitError::no_recipient("ws", "customer"),
                    json!({"code": "E77"}),
                )
            },
            (
                ("E77", "no_recipient", false),
                Some(missing_recipient_result()),
            ),
        ),
        (
            || classed_over(refusal_of_m1(), json!({})),
            (
                ("E42", "rejected", false),
                refusal_of_m1().provider_result().cloned(),
            ),
        ),
        (
            || RoomKitError::Realtime(RealtimeFailure::new(refusal_of_m1())).into(),
            (
                ("E42", "rejected", false),
                refusal_of_m1().provider_result().cloned(),
            ),
        ),
        (
            || {
                let declared = json!({"code": "E42", "retryable": false});
                let cause = ClassedError::new("CarrierError", std::io::Error::other("rejected"))
                    .with_attributes(serde_json::from_value(declared).unwrap());
                RoomKitError::Realtime(RealtimeFailure::new(cause)).into()
            },
            (("E42", "rejected", false), None),
        ),
        (remote_e42, (("E42", "rejected", false), None)),
        (
            channel_record_e42,
            (("E42", "channel ws failed: rejected", false), None),
        ),
        (
            || {
                ErrorClasses::default()
                    .rebuild(&foreign_missing_recipient())
                    .into()
            },
            (("no_recipient", "no_recipient", false), None),
        ),
        (
            || remote(None).into(),
            (("CarrierError", "rejected", true), None),
        ),
    ];
    for (index, (raise, ((code, message, retryable), answer))) in cases.into_iter().enumerate() {
        let ws = Flaky::new(1, Failure::Raises(raise));
        let (results, _) =
            send_results(&ws, 1, |_| Duration::ZERO, AttachChannelOptions::default()).await;
        let result = &results[0];
        let error = result.error.as_ref().unwrap();
        assert_eq!(
            (
                (&*error.code, &*error.message, error.retryable),
                result.provider_message_id.as_deref(),
                result.provider_result.as_ref(),
            ),
            (
                (code, message, retryable),
                answer
                    .as_ref()
                    .and_then(|answer| answer.provider_message_id.as_deref()),
                answer.as_ref(),
            ),
            "case {index}"
        );
    }
}

/// The `CarrierError` declaring `E42`, final, whose record the kit's error
/// holds as the room lock's, the router's or the identity resolver's
/// failure, raised by the send: the delivery reads the code and the
/// `retryable` the record declares, as Python reads them off the
/// `CarrierError` it propagates, and the holder's message.
#[tokio::test(start_paused = true)]
async fn a_lock_router_or_identity_record_reads_the_code_it_declares() {
    let cases: [(fn() -> ChannelError, &str); 3] = [
        (
            || RoomKitError::Lock(record_e42()).into(),
            "the room lock failed: rejected",
        ),
        (
            || RoomKitError::Router(record_e42()).into(),
            "the router failed: rejected",
        ),
        (
            || RoomKitError::Identity(record_e42()).into(),
            "the identity resolver failed: rejected",
        ),
    ];
    for (index, (raise, message)) in cases.into_iter().enumerate() {
        let ws = Flaky::new(1, Failure::Raises(raise));
        let (results, _) =
            send_results(&ws, 1, |_| Duration::ZERO, AttachChannelOptions::default()).await;
        let error = results[0].error.as_ref().unwrap();
        assert_eq!(
            (&*error.code, &*error.message, error.retryable),
            ("E42", message, false),
            "case {index}"
        );
    }
}

/// The record of a `CarrierError`, `rejected`, declaring the code `E42`
/// and `retryable` `false`.
fn record_e42() -> ErrorRecord {
    let mut record = ErrorRecord::new("CarrierError", "rejected");
    record.attributes = serde_json::from_value(declaring_e42()).unwrap();
    record
}

/// A `CarrierError`, `rejected`, declaring the code `E42` and `retryable`
/// `false`, raised across the turn backend by a class this side does not
/// rebuild.
fn remote_e42() -> ChannelError {
    let mut record = WireError::new("carrier:CarrierError", "rejected");
    record.attributes = serde_json::from_value(declaring_e42()).unwrap();
    ErrorClasses::default().rebuild(&record).into()
}

/// The same `CarrierError` raised by the channel `ws`, the kit's error
/// holding its record: Python propagates the `CarrierError` itself.
fn channel_record_e42() -> ChannelError {
    channel_failure(record_e42()).into()
}

/// What an error declaring the code `E42`, final, carries.
fn declaring_e42() -> Value {
    json!({"code": "E42", "retryable": false})
}

/// A missing recipient's or a provider's refusal raised under the
/// integrator's own class, `CarrierError`, carrying `attributes`, as
/// Python's subclass carries the instance attributes set on it.
fn classed_over(refusal: RoomKitError, attributes: Value) -> ChannelError {
    ClassedError::new("CarrierError", refusal)
        .with_attributes(serde_json::from_value(attributes).unwrap())
        .into()
}

/// A provider's final refusal, `E42`, `rejected`, of the message `m-1`.
fn refusal_of_m1() -> RoomKitError {
    let Some(result) = refused(Some(false)).provider_result().cloned() else {
        unreachable!("a provider's refusal carries its answer");
    };
    RoomKitError::ProviderDelivery {
        result: ProviderResult {
            provider_message_id: Some("m-1".to_owned()),
            ..result
        },
    }
}

/// The record a host's own subclass of `NoRecipientError` crosses the turn
/// backend as, as Python's codec writes it: its attributes JSON carries,
/// its provider's answer, no JSON, left on the host.
fn foreign_missing_recipient() -> WireError {
    let mut record = WireError::new("carrier:CarrierNoRecipient", "no_recipient");
    record.args = vec![json!("no_recipient")];
    record.bases = vec![
        "roomkit.core.exceptions:NoRecipientError".to_owned(),
        "roomkit.core.exceptions:ProviderDeliveryError".to_owned(),
        "roomkit.core.exceptions:RoomKitError".to_owned(),
    ];
    record.attributes = serde_json::from_value(json!({
        "code": "no_recipient", "retryable": false, "channel_id": "ws", "recipient_key": "customer"
    }))
    .unwrap();
    record
}

/// RFC §13.1: five failed sends in a row open the channel's breaker, which
/// skips the sends after them, failed `DeliveryFailed`,
/// `circuit_breaker_open`; past its recovery a probe that succeeds closes
/// it. Each transition is a framework event.
#[tokio::test(start_paused = true)]
async fn five_failed_sends_open_the_channel_s_breaker() {
    let ws = Flaky::new(5, Failure::Plain);
    let (reads, events) = sent(&ws, 7, Duration::ZERO, AttachChannelOptions::default()).await;
    let mut expected = vec![failed("ChannelError", "flaky", true); 5];
    expected.extend(vec![
        failed("DeliveryFailed", "circuit_breaker_open", true);
        2
    ]);
    let opened =
        serde_json::from_value::<Metadata>(json!({ "channel_id": "ws", "state": "open" })).unwrap();
    assert_eq!(
        (ws.sends(), reads, events),
        (
            5,
            expected,
            vec![("circuit_breaker_opened".to_owned(), opened.clone())]
        )
    );
    let ws = Flaky::new(5, Failure::Plain);
    let (reads, events) = sent(
        &ws,
        6,
        Duration::from_secs(61),
        AttachChannelOptions::default(),
    )
    .await;
    let closed =
        serde_json::from_value::<Metadata>(json!({ "channel_id": "ws", "state": "closed" }))
            .unwrap();
    assert_eq!(
        (ws.sends(), reads.last().cloned(), events),
        (
            6,
            Some(sent_ok()),
            vec![
                ("circuit_breaker_opened".to_owned(), opened),
                ("circuit_breaker_closed".to_owned(), closed)
            ]
        )
    );
}

/// RFC §13.1: a refusal its provider declares final (`retryable` false, a
/// wrong number) says nothing of the provider, and the breaker is shared
/// by every room on the channel: five of them leave it closed. Five that
/// may be retried, a 5xx, or that declare nothing, open it (RMK-2413). An
/// error of the integrator's own class declaring it is read the same, and
/// one whose `retryable` is no boolean, `"false"`, declares nothing
/// (RMK-2461). It is read through what holds the error: a realtime
/// failure, a record from across the turn backend, the record of what a
/// channel, the room's lock, the router or the identity resolver raised,
/// and a missing recipient under the integrator's class, which declares
/// its own (RMK-2489).
#[tokio::test(start_paused = true)]
async fn only_a_refusal_that_may_be_retried_counts() {
    let cases = [Some(false), Some(true), None]
        .into_iter()
        .flat_map(|declared| {
            [
                (Failure::Refused(declared), "E42", declared),
                (Failure::Classed(declared), "CarrierError", declared),
                (Failure::RealtimeClassed(declared), "CarrierError", declared),
                (Failure::Remote(declared), "CarrierError", declared),
            ]
        })
        .chain([
            (Failure::ClassedSaying("\"false\""), "CarrierError", None),
            (Failure::ClassedNoRecipient, "no_recipient", Some(false)),
            (
                Failure::Recorded(channel_failure, Some(true)),
                "CarrierError",
                Some(true),
            ),
            (
                Failure::Recorded(channel_failure, None),
                "CarrierError",
                None,
            ),
        ])
        .chain(holders().map(|hold| {
            let failure = Failure::Recorded(hold, Some(false));
            (failure, "CarrierError", Some(false))
        }));
    for (failure, code, declared) in cases {
        let message = message_of(failure);
        let ws = Flaky::new(5, failure);
        let (reads, events) = sent(&ws, 6, Duration::ZERO, AttachChannelOptions::default()).await;
        let opens = declared != Some(false);
        let mut expected = vec![failed(code, &message, opens); 5];
        expected.push(if opens {
            failed("DeliveryFailed", "circuit_breaker_open", true)
        } else {
            sent_ok()
        });
        assert_eq!(
            (ws.sends(), reads, events.len()),
            (if opens { 5 } else { 6 }, expected, usize::from(opens)),
            "{code}: {message}, declared {declared:?}"
        );
    }
}

/// RFC §13.1: the breaker's cooldown is read on the kit's clock, which a
/// test sets: on a runtime whose own clock runs, one second short of the
/// 60 seconds the breaker still skips the send, and once they passed it
/// lets the probe through.
#[tokio::test]
async fn the_breaker_s_cooldown_is_read_on_the_kit_s_clock() {
    let clock = SetClock::new();
    let ws = Flaky::new(5, Failure::Plain);
    let moving = Arc::clone(&clock);
    let shared: Arc<dyn Clock> = clock;
    let (reads, _) = send_results_on(
        Some(shared),
        &ws,
        7,
        move |n| {
            match n {
                5 => moving.advance(Duration::from_secs(59)),
                6 => moving.advance(Duration::from_secs(1)),
                _ => {}
            }
            Duration::ZERO
        },
        AttachChannelOptions::default(),
    )
    .await;
    let statuses: Vec<DeliveryResultStatus> = reads.iter().map(|read| read.status).collect();
    let open = reads[5].error.as_ref().map(|error| error.message.clone());
    assert_eq!(
        (ws.sends(), &statuses[5..], open),
        (
            6,
            &[DeliveryResultStatus::Failed, DeliveryResultStatus::Sent][..],
            Some("circuit_breaker_open".to_owned())
        )
    );
}

/// RFC §13.2: each retry waits its delay, `min(base * exponential_base ^
/// attempt, max)`, on the kit's clock, which a test sets: 1, 2, then 3
/// seconds, none of them waited for on the runtime's own clock.
#[tokio::test]
async fn a_retry_waits_its_delay_on_the_kit_s_clock() {
    let clock = SetClock::new();
    let ws = Flaky::new(3, Failure::Plain);
    let grown = RetryPolicy {
        max_retries: 3,
        base_delay_seconds: 1.0,
        exponential_base: 2.0,
        max_delay_seconds: 3.0,
        ..RetryPolicy::default()
    };
    let shared: Arc<dyn Clock> = Arc::<SetClock>::clone(&clock);
    let (reads, _) =
        send_results_on(Some(shared), &ws, 1, |_| Duration::ZERO, retrying(grown)).await;
    let slept = clock.slept.lock().unwrap().clone();
    assert_eq!(
        (ws.sends(), reads[0].status, slept),
        (
            4,
            DeliveryResultStatus::Sent,
            [1, 2, 3].map(Duration::from_secs).to_vec()
        )
    );
}

/// RFC §10.2 step 3d: a send waits for its token in the channel's bucket,
/// which holds a second of the binding's rate: at 20 a second three sends
/// go at once, at one a second each waits a second.
#[tokio::test(start_paused = true)]
async fn a_send_waits_for_its_token_under_its_binding_s_rate_limit() {
    let mut gaps = Vec::new();
    for per_second in [20.0, 1.0] {
        let ws = Flaky::new(0, Failure::Plain);
        let options = AttachChannelOptions {
            rate_limit: Some(RateLimit {
                max_per_second: Some(per_second),
                ..RateLimit::default()
            }),
            ..Default::default()
        };
        let (reads, _) = sent(&ws, 3, Duration::ZERO, options).await;
        assert_eq!(reads, vec![sent_ok(); 3]);
        gaps.push(ws.gaps());
    }
    assert_eq!(gaps, [vec![0, 0], vec![1000, 1000]]);
}

fn missing_recipient_result() -> ProviderResult {
    ProviderResult {
        error: Some("no_recipient".into()),
        metadata: serde_json::from_value(json!({"code":"no_recipient","retryable":false,"channel_id":"ws","recipient_key":"customer"})).unwrap(),
        ..ProviderResult::new(false)
    }
}

/// A missing recipient, refused before the send or by the provider, is
/// final: it is not retried and counts for no breaker (RFC §13.1,
/// RMK-2413); only the refusal before the send says which key the binding
/// lacks, whatever holds it: the integrator's class, or a record from
/// across the turn backend of a class deriving from `NoRecipientError`,
/// as Python's failure log reads any of its instances (RMK-2496). A record
/// carries no provider's answer.
#[tokio::test(start_paused = true)]
async fn an_application_refusal_and_a_provider_answer_spare_the_breaker() {
    let refused = RoomKitError::no_recipient("ws", "customer");
    assert!(
        matches!(&refused, RoomKitError::NoRecipient {channel_id, recipient_key, ..}
        if channel_id == "ws" && recipient_key == "customer")
    );
    assert_eq!(refused.to_string(), "no_recipient");
    assert_eq!(refused.code().as_deref(), Some("no_recipient"));
    assert_eq!(refused.retryable(), Some(false));
    assert_eq!(refused.provider_result(), Some(&missing_recipient_result()));

    let remote: fn() -> ChannelError = || {
        ErrorClasses::default()
            .rebuild(&foreign_missing_recipient())
            .into()
    };
    let answered = Some(missing_recipient_result());
    for (failure, warned, answer) in [
        (Failure::NoRecipient, 6, &answered),
        (Failure::ProviderNoRecipient, 0, &answered),
        (Failure::ClassedNoRecipient, 6, &answered),
        (Failure::Raises(remote), 6, &None),
    ] {
        let (captured, _capture) = warnings::Warnings::capture();
        let app = Flaky::new(6, failure);
        let (deliveries, events) =
            send_results(&app, 7, |_| Duration::ZERO, retrying(policy(3, None))).await;
        assert_eq!((app.sends(), events.len()), (7, 0));
        let refused = captured.containing("Delivery to ws refused: the binding has no customer");
        assert_eq!(refused.len(), warned);
        assert!(refused.iter().all(|line| line.starts_with("WARN")));

        for failed in &deliveries[..6] {
            let error = failed.error.as_ref().unwrap();
            assert_eq!(
                (&*error.code, &*error.message, error.retryable),
                ("no_recipient", "no_recipient", false)
            );
            assert_eq!(failed.provider_result.as_ref(), answer.as_ref());
        }
        assert_eq!(deliveries[6].status, DeliveryResultStatus::Sent);
    }
}

/// A refusal declared final, met by the half-open breaker's probe, gives
/// the probe back: the next delivery is the probe (RFC §13.1, RMK-2413).
#[tokio::test(start_paused = true)]
async fn a_final_refusal_releases_the_probe_for_the_next_send() {
    for (failure, answer) in [
        (Failure::MissingOnProbe, missing_recipient_result()),
        (
            Failure::RefusedOnProbe,
            refused(Some(false)).provider_result().unwrap().clone(),
        ),
    ] {
        let app = Flaky::new(6, failure);
        let (results, events) = send_results(
            &app,
            7,
            |n| {
                if n == 5 {
                    Duration::from_secs(60)
                } else {
                    Duration::ZERO
                }
            },
            AttachChannelOptions::default(),
        )
        .await;
        assert_eq!(results[5].provider_result.as_ref(), Some(&answer));
        assert_eq!(results[6].status, DeliveryResultStatus::Sent);
        assert_eq!(app.sends(), 7);
        let transitions: Vec<_> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            transitions,
            ["circuit_breaker_opened", "circuit_breaker_closed"]
        );
    }
}
