//! Application transport handles supplied immediately or during a deferred join (§12.4).
use roomkit::ChannelError;
use roomkit::voice::VoiceConnection;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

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
