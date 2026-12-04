//! A transport whose send hands the event to another kit (RFC §5.13,
//! §13.1, §13.2, §15.2): what the other kit's channel, its parse or its
//! attach, router, identity resolver or room lock raised is what the send
//! failed with, as the Python implementation propagates the exception
//! itself, where Rust holds its record in the kit's error
//! (`RoomKitError::Channel`, `Router`, `Identity`, `Lock`). The delivery reads its code, message and
//! `retryable`, its provider's answer and its missing recipient through
//! the record, retries and logs it as Python does (RMK-2500, probed on
//! Python's main 809f8281a).

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

#[path = "support/warnings.rs"]
mod warnings;

use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use pretty_assertions::assert_eq;
use roomkit::identity::{IdentityFuture, IdentityResolver};
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, ErrorRecord,
    InboundMessage, Metadata, ProviderResult, RetryPolicy, RoomContext, RoomEvent, RoomId,
    TextContent,
};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ClassedError, CreateRoomOptions,
    InMemoryLockManager, InboundRoomRouter, ProcessInboundOptions, RoomKit, RoomKitError,
    RoomKitOptions, RoomLock, RoomLockManager, RouteOptions, RouterFuture,
};
use serde_json::json;

fn channel(id: &str) -> ChannelId {
    ChannelId::new(id).unwrap()
}

fn inner_room() -> RoomId {
    RoomId::new("inner").unwrap()
}

/// Where in the other kit the error is raised.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Part {
    /// Its channel's `handle_inbound`.
    Channel,
    /// Its router, the message naming no room.
    Router,
    /// Its identity resolver.
    Identity,
    /// Its lock manager, taking the room's lock.
    Lock,
    /// Its channel `att`'s attach to the room.
    Attach,
}

/// An error of the integrator's own class, `CarrierError`, `rejected`,
/// declaring the code `E42` and nothing of whether it may be retried.
fn classed_e42() -> ChannelError {
    ClassedError::new("CarrierError", std::io::Error::other("rejected"))
        .with_attributes(serde_json::from_value(json!({"code": "E42"})).unwrap())
        .into()
}

/// The kit's missing recipient, of the channel `src`, which lacks a
/// `phone_number`.
fn missing() -> RoomKitError {
    RoomKitError::no_recipient("src", "phone_number")
}

/// The same missing recipient under the integrator's own class: Python's
/// subclass of `NoRecipientError`.
fn classed_missing() -> ChannelError {
    ClassedError::new("CarrierNoRecipient", missing()).into()
}

/// A provider's final refusal, `E42`, `rejected`, of the message `m-1`.
fn refusal() -> RoomKitError {
    let metadata =
        serde_json::from_value::<Metadata>(json!({"code": "E42", "retryable": false})).unwrap();
    RoomKitError::ProviderDelivery {
        result: ProviderResult {
            error: Some("rejected".to_owned()),
            provider_message_id: Some("m-1".to_owned()),
            metadata,
            ..ProviderResult::new(false)
        },
    }
}

/// What a part raises: a channel's error, a lock manager's kit error, or
/// the integrator's `CarrierError`, `rejected`, declaring these attributes
/// (JSON), the record of it for a lock manager.
#[derive(Clone, Copy)]
enum Raised {
    Boxed(fn() -> ChannelError),
    Kit(fn() -> RoomKitError),
    Declares(&'static str),
}

impl Raised {
    fn boxed(self) -> ChannelError {
        match self {
            Self::Boxed(raise) => raise(),
            Self::Kit(raise) => raise().into(),
            Self::Declares(declared) => {
                ClassedError::new("CarrierError", std::io::Error::other("rejected"))
                    .with_attributes(serde_json::from_str(declared).unwrap())
                    .into()
            }
        }
    }

    fn kit(self) -> RoomKitError {
        match self {
            Self::Kit(raise) => raise(),
            Self::Declares(declared) => {
                let mut record = ErrorRecord::new("CarrierError", "rejected");
                record.attributes = serde_json::from_str(declared).unwrap();
                RoomKitError::Lock(record)
            }
            Self::Boxed(_) => unreachable!("a lock manager raises a kit error only"),
        }
    }
}

/// The other kit's channel, `src`, whose parse raises when told to.
#[derive(Clone)]
struct Source(Option<Raised>);

impl Channel for Source {
    fn channel_id(&self) -> ChannelId {
        channel("src")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::SMS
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
        ready(Ok(ChannelOutput::empty()))
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(match self.0 {
            Some(raised) => Err(raised.boxed()),
            None => Ok(roomkit::default_inbound_event(self, &message, &context)),
        })
    }
}

/// The other kit's channel `att`, whose attach to a room raises.
#[derive(Clone)]
struct Attaching(Raised);

impl Channel for Attaching {
    fn channel_id(&self) -> ChannelId {
        channel("att")
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::SMS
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
        ready(Ok(ChannelOutput::empty()))
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(Ok(roomkit::default_inbound_event(self, &message, &context)))
    }

    fn on_room_attached(
        &self,
        _room_id: RoomId,
        _binding: ChannelBinding,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send {
        ready(Err(self.0.boxed()))
    }
}

/// The transport `out`, whose send hands the event to the other kit as a
/// message from `src`, its lock manager armed while it does, or attaches
/// the other kit's channel `att` to its room.
#[derive(Clone)]
struct Relay {
    other: RoomKit,
    part: Part,
    sends: Arc<AtomicUsize>,
    armed: Arc<AtomicBool>,
}

impl Channel for Relay {
    fn channel_id(&self) -> ChannelId {
        channel("out")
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
        let relay = self.clone();
        async move {
            relay.sends.fetch_add(1, Ordering::SeqCst);
            if relay.part == Part::Attach {
                let attach = AttachChannelOptions::default();
                let attached = relay
                    .other
                    .attach_channel(&inner_room(), &channel("att"), attach)
                    .await;
                return attached.map(|_| ChannelOutput::empty()).map_err(Into::into);
            }
            relay.armed.store(true, Ordering::SeqCst);
            let message = InboundMessage::new(channel("src"), "u2", TextContent::new("relayed"));
            let options = ProcessInboundOptions {
                room_id: (relay.part != Part::Router).then(inner_room),
                ..ProcessInboundOptions::default()
            };
            let handed = relay.other.process_inbound(message, options).await;
            relay.armed.store(false, Ordering::SeqCst);
            handed.map(|_| ChannelOutput::empty()).map_err(Into::into)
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

struct FailingRouter(Raised);

impl InboundRoomRouter for FailingRouter {
    fn route<'a>(
        &'a self,
        _channel_id: &'a ChannelId,
        _channel_type: &'a ChannelType,
        _options: RouteOptions,
    ) -> RouterFuture<'a> {
        Box::pin(ready(Err(self.0.boxed())))
    }
}

struct FailingResolver(Raised);

impl IdentityResolver for FailingResolver {
    fn resolve<'a>(
        &'a self,
        _message: &'a InboundMessage,
        _context: &'a RoomContext,
    ) -> IdentityFuture<'a> {
        Box::pin(ready(Err(self.0.boxed())))
    }
}

/// The in-memory lock manager, raising while armed.
struct FailingLocks {
    locks: InMemoryLockManager,
    armed: Arc<AtomicBool>,
    raised: Raised,
}

impl RoomLockManager for FailingLocks {
    fn locked<'a>(
        &'a self,
        room_id: &'a RoomId,
    ) -> Pin<Box<dyn Future<Output = Result<Box<dyn RoomLock>, RoomKitError>> + Send + 'a>> {
        let armed = self.armed.load(Ordering::SeqCst);
        Box::pin(async move {
            if armed {
                return Err(self.raised.kit());
            }
            self.locks.locked(room_id).await
        })
    }
}

/// The other kit, whose `part` raises `raised`, its room `inner` binding
/// `src`.
async fn other_kit(part: Part, raised: Raised, armed: &Arc<AtomicBool>) -> RoomKit {
    let mut options = RoomKitOptions::default();
    match part {
        Part::Router => options.inbound_router = Some(Arc::new(FailingRouter(raised))),
        Part::Identity => options.identity_resolver = Some(Arc::new(FailingResolver(raised))),
        Part::Lock => {
            options.lock_manager = Some(Arc::new(FailingLocks {
                locks: InMemoryLockManager::default(),
                armed: Arc::clone(armed),
                raised,
            }));
        }
        Part::Channel | Part::Attach => {}
    }
    let other = RoomKit::new(options);
    let parse = (part == Part::Channel).then_some(raised);
    other.register_channel(Source(parse)).unwrap();
    if part == Part::Attach {
        other.register_channel(Attaching(raised)).unwrap();
    }
    let room = CreateRoomOptions {
        room_id: Some(inner_room()),
        ..CreateRoomOptions::default()
    };
    other.create_room(room).await.unwrap();
    let attach = AttachChannelOptions::default();
    other
        .attach_channel(&inner_room(), &channel("src"), attach)
        .await
        .unwrap();
    other
}

/// What the delivery to `out` read: its sends, its error's code, message
/// and retryability, its provider's message id and answer, and the lines
/// it logged, each its level and its message.
type Read = (
    usize,
    (String, String, bool),
    Option<String>,
    Option<ProviderResult>,
    Vec<(String, bool)>,
);

/// Delivers one message to `out`, whose send hands it to a kit whose
/// `part` raises `raised`, its binding retrying once what derives from a
/// class `listed` names, or any error; what it read, the line `logged`
/// expected among those it logged.
async fn relayed(part: Part, raised: Raised, logged: &str, listed: Option<&[&str]>) -> Read {
    let armed = Arc::new(AtomicBool::new(false));
    let other = other_kit(part, raised, &armed).await;
    let relay = Relay {
        other: other.clone(),
        part,
        sends: Arc::default(),
        armed,
    };
    let kit = RoomKit::new(RoomKitOptions::default());
    let sms = RecordingTransport::new(
        channel("in"),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    );
    kit.register_channel(sms).unwrap();
    kit.register_channel(relay.clone()).unwrap();
    let room_id = RoomId::new("outer").unwrap();
    let room = CreateRoomOptions {
        room_id: Some(room_id.clone()),
        ..CreateRoomOptions::default()
    };
    kit.create_room(room).await.unwrap();
    let attach = AttachChannelOptions::default();
    kit.attach_channel(&room_id, &channel("in"), attach)
        .await
        .unwrap();
    let policy = RetryPolicy {
        max_retries: 1,
        base_delay_seconds: 0.001,
        retryable_errors: listed.map(|names| names.iter().map(|&name| name.to_owned()).collect()),
        ..RetryPolicy::default()
    };
    let retrying = AttachChannelOptions {
        retry_policy: Some(policy),
        ..AttachChannelOptions::default()
    };
    kit.attach_channel(&room_id, &channel("out"), retrying)
        .await
        .unwrap();

    let (captured, capture) = warnings::Warnings::capture();
    let message = InboundMessage::new(channel("in"), "u1", TextContent::new("hi"));
    let options = ProcessInboundOptions {
        room_id: Some(room_id),
        ..ProcessInboundOptions::default()
    };
    let result = kit.process_inbound(message, options).await.unwrap();
    drop(capture);
    kit.close().await.unwrap();
    other.close().await.unwrap();

    let delivery = result
        .delivery_results
        .get(&channel("out"))
        .cloned()
        .unwrap();
    let error = delivery.error.unwrap();
    let lines = captured
        .containing("Delivery to out")
        .into_iter()
        .map(|line| {
            let level = line.split(' ').next().unwrap_or_default().to_owned();
            (level, line.contains(&format!("message={logged} ")))
        })
        .collect();
    (
        relay.sends.load(Ordering::SeqCst),
        (error.code, error.message, error.retryable),
        delivery.provider_message_id,
        delivery.provider_result,
        lines,
    )
}

/// Each part of the other kit raising an error of the integrator's own
/// class declaring a code, a missing recipient, bare or under the
/// integrator's class, and a provider's final refusal: the delivery reads
/// each as Python reads the error it propagates. A lock manager raises a
/// kit error only.
#[tokio::test]
async fn a_send_into_another_kit_fails_with_what_its_part_raised() {
    let refused = refusal().provider_result().cloned();
    let failed = "Delivery to out failed";
    let refused_line = "Delivery to out refused: the binding has no phone_number";
    let carrier: Read = (
        2,
        ("E42".into(), "rejected".into(), true),
        None,
        None,
        vec![("ERROR".into(), true)],
    );
    let no_recipient: Read = (
        1,
        ("no_recipient".into(), "no_recipient".into(), false),
        None,
        missing().provider_result().cloned(),
        vec![("WARN".into(), true)],
    );
    let provider: Read = (
        1,
        ("E42".into(), "rejected".into(), false),
        Some("m-1".into()),
        refused,
        vec![("ERROR".into(), true)],
    );
    let raised = [
        (Raised::Boxed(classed_e42), failed, &carrier),
        (Raised::Kit(missing), refused_line, &no_recipient),
        (Raised::Boxed(classed_missing), refused_line, &no_recipient),
        (Raised::Kit(refusal), failed, &provider),
    ];
    for part in [Part::Channel, Part::Router, Part::Identity, Part::Lock] {
        for (index, (raise, logged, expected)) in raised.iter().enumerate() {
            if part == Part::Lock && matches!(raise, Raised::Boxed(_)) {
                continue;
            }
            let read = relayed(part, *raise, logged, None).await;
            assert_eq!(&read, *expected, "{part:?}, case {index}");
        }
    }
}

/// Each part of the other kit, its channel's attach among them, raising
/// the integrator's `CarrierError`, `rejected`, declaring a code and a
/// `retryable`, or nothing, under a binding retrying once what derives
/// from `ValueError`: the delivery reads the code and the `retryable` the
/// error declares, and its own message, as Python reads them off the error
/// it propagates, for every part (RMK-2500). Only a boolean `retryable`
/// says whether to retry: `0` and `"no"` say nothing, and read retryable,
/// as Python reads them (RMK-2489).
#[tokio::test]
async fn a_send_into_another_kit_reads_what_the_raised_error_declares() {
    // What the error declares; the code, the retryable and the sends read.
    let declarations: [(&str, &str, bool, usize); 6] = [
        (r#"{"code": "E42", "retryable": false}"#, "E42", false, 1),
        ("{}", "CarrierError", true, 1),
        (r#"{"retryable": true}"#, "CarrierError", true, 2),
        (r#"{"retryable": "no"}"#, "CarrierError", true, 1),
        (r#"{"retryable": 0}"#, "CarrierError", true, 1),
        (r#"{"code": 42}"#, "42", true, 1),
    ];
    let failed = "Delivery to out failed";
    let parts = [
        Part::Channel,
        Part::Router,
        Part::Identity,
        Part::Lock,
        Part::Attach,
    ];
    for part in parts {
        for (declared, code, retryable, sends) in declarations {
            let raised = Raised::Declares(declared);
            let (sent, read, ..) = relayed(part, raised, failed, Some(&["ValueError"])).await;
            assert_eq!(
                (sent, read),
                (sends, (code.to_owned(), "rejected".to_owned(), retryable)),
                "{part:?}, {declared}"
            );
        }
    }
}
