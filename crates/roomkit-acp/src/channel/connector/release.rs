//! Release a session the channel will not keep, including interrupted setup.

use crate::connection::AcpConnection;
use crate::error::AcpError;
use agent_client_protocol_schema::v1::CloseSessionRequest;
use roomkit::model::RoomId;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;

/// A session not retained by the channel is released even if setup is cancelled.
pub(in crate::channel) struct Unset<C: AcpConnection> {
    pub(in crate::channel) connection: Arc<C>,
    pub(in crate::channel) session: Option<String>,
    pub(in crate::channel) closes: bool,
    /// Where the release of a session a room's opening set up is kept, and
    /// the room: the room's next opening waits for it, so that its next
    /// session opens once the agent answered this one's close (Python's
    /// `_open_room_session` and `_release_room_session`).
    pub(in crate::channel) room: Option<(Arc<Releases>, RoomId)>,
}

impl<C: AcpConnection> Unset<C> {
    pub(in crate::channel) async fn release(&mut self) {
        if self.room.is_some() {
            // An opening's release runs in a task of its own, kept as its
            // room's: a cancel dropping this wait never ends the close, and
            // the room's next opening waits for it.
            if let Some(ended) = self.spawn_release() {
                Releases::ended(ended).await;
            }
            return;
        }
        if let Some(session) = self.session.take() {
            // Once explicit release starts, dropping its future must not
            // issue a second close for the same remote session.
            release(&*self.connection, &session, self.closes).await;
        }
    }

    /// Close the session in a spawned task, kept as its room's release when
    /// an opening set it up: what tells when it ended. None without a
    /// session, a runtime or a room.
    fn spawn_release(&mut self) -> Option<watch::Receiver<()>> {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let session = self.session.take()?;
        let connection = Arc::clone(&self.connection);
        let closes = self.closes;
        let releasing = async move { release(&*connection, &session, closes).await };
        let Some((releases, room)) = self.room.take() else {
            drop(runtime.spawn(releasing));
            return None;
        };
        Some(releases.start(&runtime, room, releasing))
    }
}

impl<C: AcpConnection> Drop for Unset<C> {
    fn drop(&mut self) {
        drop(self.spawn_release());
    }
}

/// The release under way of each room's last session whose setup failed or
/// was cut: Python's `_releases`. The room's next opening waits for it, no
/// cancel of a turn ends it, and the channel's close stops them all.
#[derive(Default)]
pub(in crate::channel) struct Releases(Mutex<Kept>);

#[derive(Default)]
struct Kept {
    by_room: HashMap<RoomId, Release>,
    /// The channel closed: a release is no longer started.
    stopped: bool,
}

struct Release {
    /// Its sender, never sent on, goes with the task, ended or aborted.
    ended: watch::Receiver<()>,
    task: tokio::task::AbortHandle,
}

impl Releases {
    /// Wait until the room's release under way, if any, has ended.
    pub(in crate::channel) async fn wait(&self, room: &RoomId) {
        let ended = self.lock().by_room.get(room).map(|kept| kept.ended.clone());
        if let Some(ended) = ended {
            Self::ended(ended).await;
        }
    }

    /// Stop every release under way, and start no other: the channel closes,
    /// and no close it was waiting for outlives it (Python's `_teardown`).
    pub(in crate::channel) fn stop(&self) {
        let mut kept = self.lock();
        kept.stopped = true;
        for (_, release) in kept.by_room.drain() {
            release.task.abort();
        }
    }

    /// Run `releasing` as the room's release, in place of any earlier one.
    fn start(
        self: Arc<Self>,
        runtime: &tokio::runtime::Handle,
        room: RoomId,
        releasing: impl Future<Output = ()> + Send + 'static,
    ) -> watch::Receiver<()> {
        let (sender, ended) = watch::channel(());
        // Held while the task is spawned and kept: it cannot end and forget
        // itself before it is kept.
        let mut kept = self.lock();
        if kept.stopped {
            return ended;
        }
        let mine = ended.clone();
        let releases = Arc::clone(&self);
        let key = room.clone();
        let task = runtime.spawn(async move {
            releasing.await;
            drop(sender);
            releases.forget(&key, &mine);
        });
        kept.by_room.insert(
            room,
            Release {
                ended: ended.clone(),
                task: task.abort_handle(),
            },
        );
        ended
    }

    /// Forget the room's release once it ended, unless another replaced it
    /// (Python's `_forget_release`).
    fn forget(&self, room: &RoomId, ended: &watch::Receiver<()>) {
        let mut kept = self.lock();
        if kept
            .by_room
            .get(room)
            .is_some_and(|current| current.ended.same_channel(ended))
        {
            kept.by_room.remove(room);
        }
    }

    /// Wait until the release that `ended` belongs to has ended.
    async fn ended(mut ended: watch::Receiver<()>) {
        // Nothing is sent: `changed` returns once the sender is dropped.
        while ended.changed().await.is_ok() {}
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

async fn release<C: AcpConnection>(connection: &C, session: &str, closes: bool) {
    if !closes {
        tracing::warn!(
            session,
            "ACP session stays open: agent does not announce session/close"
        );
        return;
    }
    if let Err(error) = connection
        .close_session(CloseSessionRequest::new(session.to_owned()))
        .await
    {
        if matches!(error, AcpError::ConnectionClosed) {
            tracing::debug!(session, %error, "ACP session close: agent gone");
        } else {
            tracing::warn!(session, %error, "ACP session close refused");
        }
    }
}
