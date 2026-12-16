//! Defaulted arguments of the WebSocket channel and its kit helpers.
use super::StreamSendFn;
use std::time::Duration;

/// Maximum time allowed for a single callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WebSocketChannelOptions {
    /// Five seconds per socket by default.
    pub send_timeout: Duration,
}

impl Default for WebSocketChannelOptions {
    fn default() -> Self {
        Self {
            send_timeout: Duration::from_secs(5),
        }
    }
}

macro_rules! registration_options {
    ($($name:ident),+) => {$(
        /// Optional streaming callback and organization for a registration.
        #[derive(Clone,Default)]
        pub struct $name {
            /// Also receive the start, text deltas and outcome of each stream.
            pub stream_send_fn:Option<StreamSendFn>,
            /// Require the registration to belong to this organization (§17.2).
            pub organization_id:Option<String>,
        }
        impl std::fmt::Debug for $name {
            fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{
                f.debug_struct(stringify!($name))
                 .field("stream_send_fn",&self.stream_send_fn.is_some())
                 .field("organization_id",&self.organization_id)
                 .finish()
            }
        }
    )+};
}
registration_options!(RegisterConnectionOptions, ConnectWebsocketOptions);
