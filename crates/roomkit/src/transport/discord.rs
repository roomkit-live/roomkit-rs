//! The Discord channel: Python's `DiscordChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};
use roomkit_core::rules::addresses::{Addressing, ChannelAddressing, ChannelAddressingOptions};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The longest text a Discord channel declares, the platform's limit:
/// Python's `DISCORD_CAPABILITIES.max_length`.
const DISCORD_MAX_LENGTH: u64 = 2_000;

/// The binding metadata key a Discord channel's recipient is written under:
/// Python's `DiscordChannel` addressing.
const DISCORD_CHANNEL_ID: &str = "discord_channel_id";

/// The inbound metadata key a Discord message carries its Discord channel
/// under: Python's `DiscordChannel` addressing.
const CHANNEL_ID: &str = "channel_id";

/// The keywords of [`discord_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DiscordChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A Discord transport channel: Python's `DiscordChannel(channel_id, *,
/// provider=None)`. Its type is discord, its media text, rich and media, at
/// most 2,000 characters, threading, reactions, rich text and media
/// supported. It is addressed by chat (RFC §5.7): a message is the Discord
/// channel's it was posted in, read under `channel_id`, whoever wrote it;
/// its recipient is a binding's `discord_channel_id`, and each delivery
/// hands its provider the event and that Discord channel.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::discord::MockDiscordProvider;
/// use roomkit::{Channel, DiscordChannelOptions, TransportProvider, discord_channel};
///
/// let channel = discord_channel(
///     ChannelId::new("discord")?,
///     DiscordChannelOptions {
///         provider: Some(TransportProvider::discord(MockDiscordProvider::new())),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("discord_channel_id"));
/// assert_eq!(channel.addressing().chat_key.as_deref(), Some("channel_id"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockDiscordProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn discord_channel(channel_id: ChannelId, options: DiscordChannelOptions) -> TransportChannel {
    let addressing = ChannelAddressing::new(
        Addressing::Chat,
        ChannelAddressingOptions {
            recipient_key: Some(DISCORD_CHANNEL_ID.to_owned()),
            chat_key: Some(CHANNEL_ID.to_owned()),
            replies_to_sender: false,
        },
    );
    TransportChannel::new(
        channel_id,
        ChannelType::DISCORD,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(discord_capabilities()),
            addressing: Some(addressing),
            ..TransportChannelOptions::default()
        },
    )
}

/// What a Discord channel supports: Python's `DISCORD_CAPABILITIES`.
fn discord_capabilities() -> ChannelCapabilities {
    ChannelCapabilities {
        media_types: BTreeSet::from([
            ChannelMediaType::Text,
            ChannelMediaType::Rich,
            ChannelMediaType::Media,
        ]),
        max_length: Some(DISCORD_MAX_LENGTH),
        supports_threading: true,
        supports_reactions: true,
        supports_rich_text: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
