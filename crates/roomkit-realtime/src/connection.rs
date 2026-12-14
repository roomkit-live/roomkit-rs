//! Application transport handles supplied immediately or during a deferred join (§12.4).
use roomkit::ChannelError;
use roomkit::voice::VoiceConnection;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

/// The connection passed to `start_session`. A deferred connection lets the
/// transport handshake overlap the model handshake. Both complete before publication.
pub enum SessionConnection {
    /// Transport handle already available to the application.
    Ready(VoiceConnection),
    /// The application will supply its transport handle asynchronously.
    Deferred(Pin<Box<dyn Future<Output = Result<VoiceConnection, ChannelError>> + Send>>),
}
impl<T: Send + Sync + 'static> From<Arc<T>> for SessionConnection {
    fn from(connection: Arc<T>) -> Self {
        Self::Ready(connection)
    }
}
impl From<VoiceConnection> for SessionConnection {
    fn from(connection: VoiceConnection) -> Self {
        Self::Ready(connection)
    }
}
impl fmt::Debug for SessionConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ready(_) => "Ready(..)",
            Self::Deferred(_) => "Deferred(..)",
        })
    }
}

// JoinOptions is cloneable, but only one join may take a handshake future.
// Keep that detail here so the base kit only carries the opaque transport.
struct Pending(Mutex<Option<SessionConnection>>);

impl From<SessionConnection> for VoiceConnection {
    fn from(connection: SessionConnection) -> Self {
        match connection {
            SessionConnection::Ready(handle) => handle,
            deferred @ SessionConnection::Deferred(_) => {
                Arc::new(Pending(Mutex::new(Some(deferred))))
            }
        }
    }
}

impl SessionConnection {
    pub(crate) fn from_join(connection: Option<VoiceConnection>) -> Result<Self, ChannelError> {
        let connection = connection.unwrap_or_else(|| Arc::new(()));
        if let Some(pending) = connection.downcast_ref::<Pending>() {
            return crate::mock::lock(&pending.0)
                .take()
                .ok_or_else(|| "Deferred voice connection already claimed".into());
        }
        Ok(Self::Ready(connection))
    }
}
