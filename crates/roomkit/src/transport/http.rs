//! The webhook channel (RFC §6.3, the Webhook row): Python's `HTTPChannel`
//! factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};
use roomkit_core::rules::addresses::{Addressing, ChannelAddressing, ChannelAddressingOptions};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The binding metadata key a webhook channel's recipient is written under:
/// Python's `HTTPChannel` addressing.
const RECIPIENT_ID: &str = "recipient_id";

/// The keywords of [`http_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HttpChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A webhook transport channel (RFC §6.3, the Webhook row): Python's
/// `HTTPChannel(channel_id, *, provider=None)`. Its type is webhook, its
/// media text and rich, with no length limit and none of the key features.
/// Its provider posts to the URL it is configured with, so a binding need
/// not name a recipient: the one it holds under `recipient_id`, as written,
/// is forwarded, and a binding that holds none still delivers, the provider
/// handed an empty recipient. That recipient names no conversation, so the
/// channel's [`recipient_key`](crate::Channel::recipient_key) is `None`, as
/// Python's.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::http::MockHttpProvider;
/// use roomkit::{Channel, HttpChannelOptions, TransportProvider, http_channel};
///
/// let channel = http_channel(
///     ChannelId::new("hook")?,
///     HttpChannelOptions {
///         provider: Some(TransportProvider::http(MockHttpProvider::new())),
///     },
/// );
/// let forwarded = channel.addressing().recipient_key.as_deref();
/// assert_eq!(forwarded, Some("recipient_id"));
/// assert_eq!(channel.recipient_key(), None);
/// assert_eq!(channel.provider_name().as_deref(), Some("MockHTTPProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn http_channel(channel_id: ChannelId, options: HttpChannelOptions) -> TransportChannel {
    let addressing = ChannelAddressing::new(
        Addressing::AsWritten,
        ChannelAddressingOptions {
            recipient_key: Some(RECIPIENT_ID.to_owned()),
            ..ChannelAddressingOptions::default()
        },
    );
    TransportChannel::new(
        channel_id,
        ChannelType::WEBHOOK,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(http_capabilities()),
            addressing: Some(addressing),
            requires_recipient: false,
            ..TransportChannelOptions::default()
        },
    )
}

/// What a webhook channel supports (RFC §6.3): Python's
/// `HTTP_CAPABILITIES`, text and rich alone.
fn http_capabilities() -> ChannelCapabilities {
    ChannelCapabilities {
        media_types: BTreeSet::from([ChannelMediaType::Text, ChannelMediaType::Rich]),
        ..ChannelCapabilities::default()
    }
}
