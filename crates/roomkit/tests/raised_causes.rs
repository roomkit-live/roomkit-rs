//! Python: `roomkit.turns._error_codec.error_record` keeps an exception's
//! `__cause__` chain: what a caller reads of a failing router, identity
//! resolver, channel parse and room lock, each raising an error with a cause
//! behind it (RMK-2552), from the review probe of RMK-2552.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::error::Error;
use std::fmt;
use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use roomkit::identity::{IdentityFuture, IdentityResolver};
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, InboundMessage,
    RoomContext, RoomEvent, RoomId, TextContent,
};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, CreateRoomOptions, InMemoryLockManager,
    InboundRoomRouter, ProcessInboundOptions, RoomKit, RoomKitError, RoomKitOptions, RoomLock,
    RoomLockManager, RouteOptions, RouterFuture, StoreError,
};

#[derive(Debug)]
struct Met {
    words: &'static str,
    cause: std::io::Error,
}

impl fmt::Display for Met {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.words)
    }
}

impl Error for Met {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

fn met(words: &'static str, cause: &'static str) -> Met {
    Met {
        words,
        cause: std::io::Error::other(cause),
    }
}

struct DownRouter;

impl InboundRoomRouter for DownRouter {
    fn route<'a>(
        &'a self,
        _channel_id: &'a ChannelId,
        _channel_type: &'a ChannelType,
        _options: RouteOptions,
    ) -> RouterFuture<'a> {
        Box::pin(ready(Err(met("route down", "dns failed").into())))
    }
}

struct DownResolver;

impl IdentityResolver for DownResolver {
    fn resolve<'a>(
        &'a self,
        _message: &'a InboundMessage,
        _context: &'a RoomContext,
    ) -> IdentityFuture<'a> {
        Box::pin(async { Err(met("resolver down", "ldap refused").into()) })
    }
}

type Answer<'a, T> = Pin<Box<dyn Future<Output = Result<T, RoomKitError>> + Send + 'a>>;

struct DownLocks(InMemoryLockManager, AtomicBool, fn() -> RoomKitError);

impl RoomLockManager for DownLocks {
    fn locked<'a>(&'a self, room_id: &'a RoomId) -> Answer<'a, Box<dyn RoomLock>> {
        if self.1.load(Ordering::SeqCst) {
            return Box::pin(ready(Err((self.2)())));
        }
        self.0.locked(room_id)
    }
}

#[derive(Clone)]
struct DownParse;

impl Channel for DownParse {
    fn channel_id(&self) -> ChannelId {
        ChannelId::new("sms").unwrap()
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
        _message: InboundMessage,
        _context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(Err(met("parse down", "bad json").into()))
    }
}

fn message() -> InboundMessage {
    InboundMessage::new(
        ChannelId::new("sms").unwrap(),
        "+15551234567",
        TextContent::new("hi"),
    )
}

async fn prepared(kit: &RoomKit, sms: bool) {
    if sms {
        let transport = RecordingTransport::new(
            ChannelId::new("sms").unwrap(),
            ChannelType::SMS,
            RecordingTransportOptions::default(),
        );
        kit.register_channel(transport).unwrap();
    } else {
        kit.register_channel(DownParse).unwrap();
    }
    let room = RoomId::new("r1").unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room.clone()),
        ..CreateRoomOptions::default()
    })
    .await
    .unwrap();
    kit.attach_channel(
        &room,
        &ChannelId::new("sms").unwrap(),
        AttachChannelOptions::default(),
    )
    .await
    .unwrap();
}

async fn send(kit: &RoomKit, routed: bool) -> RoomKitError {
    let options = ProcessInboundOptions {
        room_id: (!routed).then(|| RoomId::new("r1").unwrap()),
        ..ProcessInboundOptions::default()
    };
    kit.process_inbound(message(), options).await.unwrap_err()
}

/// The words a caller reads of `error`, and the causes its record keeps.
fn read(error: &RoomKitError) -> (String, Vec<String>) {
    let causes = if let RoomKitError::Lock(record)
    | RoomKitError::Router(record)
    | RoomKitError::Identity(record)
    | RoomKitError::Channel { error: record, .. } = error
    {
        record
            .causes
            .iter()
            .map(|cause| cause.message.clone())
            .collect()
    } else {
        vec![format!("not a failure the kit records: {error:?}")]
    };
    (error.to_string(), causes)
}

/// The words and causes a caller reads of `failing`, the lock failure it
/// raises.
async fn a_lock_failing_with(failing: fn() -> RoomKitError) -> (String, Vec<String>) {
    let locks = Arc::new(DownLocks(
        InMemoryLockManager::default(),
        AtomicBool::new(false),
        failing,
    ));
    let manager: Arc<dyn RoomLockManager> = Arc::<DownLocks>::clone(&locks);
    let kit = RoomKit::new(RoomKitOptions {
        lock_manager: Some(manager),
        ..RoomKitOptions::default()
    });
    prepared(&kit, true).await;
    locks.1.store(true, Ordering::SeqCst);
    let read = read(&send(&kit, false).await);
    locks.1.store(false, Ordering::SeqCst);
    kit.close().await.unwrap();
    read
}

/// RMK-2552: a router's, an identity resolver's, a channel's or a room
/// lock's failure reads in the words of the error it met, and its record
/// keeps that error's own causes, nearest first, as Python's
/// `error_record` keeps the `__cause__` chain (`['dns failed']`): never the
/// error's words again. They were dropped.
#[tokio::test]
async fn a_failure_the_kit_records_keeps_the_causes_of_what_it_met() {
    let kit = RoomKit::new(RoomKitOptions {
        inbound_router: Some(Arc::new(DownRouter)),
        ..RoomKitOptions::default()
    });
    prepared(&kit, true).await;
    let router = read(&send(&kit, true).await);
    kit.close().await.unwrap();

    let kit = RoomKit::new(RoomKitOptions {
        identity_resolver: Some(Arc::new(DownResolver)),
        ..RoomKitOptions::default()
    });
    prepared(&kit, true).await;
    let resolver = read(&send(&kit, false).await);
    kit.close().await.unwrap();

    let kit = RoomKit::new(RoomKitOptions::default());
    prepared(&kit, false).await;
    let channel = read(&send(&kit, false).await);
    kit.close().await.unwrap();

    let lock = a_lock_failing_with(|| RoomKitError::Runtime("lock down".to_owned())).await;
    let lock_chained = a_lock_failing_with(|| {
        RoomKitError::from(StoreError::unavailable(met("lock down", "redis refused")))
    })
    .await;

    let words = |said: &str, causes: &[&str]| {
        (
            said.to_owned(),
            causes
                .iter()
                .map(|cause| (*cause).to_owned())
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        [router, resolver, channel, lock, lock_chained],
        [
            words("route down", &["dns failed"]),
            words("resolver down", &["ldap refused"]),
            words("parse down", &["bad json"]),
            words("lock down", &[]),
            words("lock down", &["redis refused"]),
        ]
    );
}
