//! The Buzz channel: Python's `BuzzChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};
use roomkit_core::rules::addresses::{Addressing, ChannelAddressing, ChannelAddressingOptions};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The longest text a Buzz channel declares: Python's
/// `BUZZ_CAPABILITIES.max_length`.
// The relay's 65,536-byte limit divided by UTF-8's 4 bytes per code point at most.
const BUZZ_MAX_LENGTH: u64 = 16_384;

/// The metadata key a Buzz channel reads its Buzz channel under, both a
/// binding's recipient and an inbound message's chat: Python's
/// `BuzzChannel` addressing.
const BUZZ_CHANNEL_ID: &str = "buzz_channel_id";

/// The keywords of [`buzz_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BuzzChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A Buzz (Nostr relay) transport channel: Python's `BuzzChannel(channel_id,
/// *, provider=None)`. Its type is buzz, its media text, at most 16,384
/// characters, threading and reactions supported. It is addressed by chat
/// (RFC §5.7): a message is the Buzz channel's it was posted in, read under
/// `buzz_channel_id`, whoever wrote it; its recipient is a binding's
/// `buzz_channel_id`, the relay channel's UUID, and each delivery hands its
/// provider the event and that Buzz channel.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::buzz::MockBuzzProvider;
/// use roomkit::{BuzzChannelOptions, Channel, TransportProvider, buzz_channel};
///
/// let channel = buzz_channel(
///     ChannelId::new("buzz")?,
///     BuzzChannelOptions {
///         provider: Some(TransportProvider::buzz(MockBuzzProvider::new())),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("buzz_channel_id"));
/// assert_eq!(channel.addressing().chat_key.as_deref(), Some("buzz_channel_id"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockBuzzProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn buzz_channel(channel_id: ChannelId, options: BuzzChannelOptions) -> TransportChannel {
    let addressing = ChannelAddressing::new(
        Addressing::Chat,
        ChannelAddressingOptions {
            recipient_key: Some(BUZZ_CHANNEL_ID.to_owned()),
            chat_key: Some(BUZZ_CHANNEL_ID.to_owned()),
            replies_to_sender: false,
        },
    );
    TransportChannel::new(
        channel_id,
        ChannelType::BUZZ,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(buzz_capabilities()),
            addressing: Some(addressing),
            ..TransportChannelOptions::default()
        },
    )
}

/// What a Buzz channel supports: Python's `BUZZ_CAPABILITIES`.
fn buzz_capabilities() -> ChannelCapabilities {
    ChannelCapabilities {
        media_types: BTreeSet::from([ChannelMediaType::Text]),
        max_length: Some(BUZZ_MAX_LENGTH),
        supports_threading: true,
        supports_reactions: true,
        ..ChannelCapabilities::default()
    }
}
