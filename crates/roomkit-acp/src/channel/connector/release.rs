//! Release a session the channel will not keep, including interrupted setup.

use crate::connection::AcpConnection;
use crate::error::AcpError;
use agent_client_protocol_schema::v1::CloseSessionRequest;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

/// A session not retained by the channel is released even if setup is cancelled.
pub(in crate::channel) struct Unset<C: AcpConnection> {
    pub(in crate::channel) connection: Arc<C>,
    pub(in crate::channel) session: Option<String>,
    pub(in crate::channel) closes: bool,
    /// The room's opening lock, held by the opening that set this session
    /// up: kept until its release is over, so that the room's next session
    /// opens once the agent answered this one's close (Python's
    /// `_open_room_session` and `_release_room_session`).
    pub(in crate::channel) opening: Option<OwnedMutexGuard<()>>,
}

impl<C: AcpConnection> Unset<C> {
    pub(in crate::channel) async fn release(&mut self) {
        if self.opening.is_some() {
            // An opening's release runs in a task of its own, which keeps the
            // opening guard: a cancel dropping this wait never ends the close,
            // and the room's next opening waits for it.
            if let Some(releasing) = self.spawn_release() {
                // The task ends with the close; its panic is reported there.
                releasing.await.ok();
            }
            return;
        }
        if let Some(session) = self.session.take() {
            // Once explicit release starts, dropping its future must not
            // issue a second close for the same remote session.
            release(&*self.connection, &session, self.closes).await;
        }
    }

    /// Close the session in a spawned task, which lets the opening guard go
    /// once the close is over. None without a session or a runtime.
    fn spawn_release(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let session = self.session.take()?;
        let connection = Arc::clone(&self.connection);
        let closes = self.closes;
        let opening = self.opening.take();
        Some(runtime.spawn(async move {
            release(&*connection, &session, closes).await;
            drop(opening);
        }))
    }
}

impl<C: AcpConnection> Drop for Unset<C> {
    fn drop(&mut self) {
        drop(self.spawn_release());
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
