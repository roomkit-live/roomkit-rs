//! The Telegram channel (RFC Appendix A.13): Python's `TelegramChannel`
//! factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The longest text a Telegram channel declares (Appendix A.13, the
/// platform's limit): Python's `TELEGRAM_CAPABILITIES.max_length`.
const TELEGRAM_MAX_LENGTH: u64 = 4096;

/// The longest caption a Telegram channel declares (the Bot API takes a
/// caption of 0 to 1024 characters): Python's
/// `TELEGRAM_CAPABILITIES.caption_max_length`.
const TELEGRAM_CAPTION_MAX_LENGTH: u64 = 1024;

/// The keywords of [`telegram_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TelegramChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A Telegram transport channel (Appendix A.13): Python's
/// `TelegramChannel(channel_id, *, provider=None)`. Its type is telegram,
/// its media text, rich, media, audio, video and location, at most 4096
/// characters, a caption at most 1024, buttons (inline keyboards), rich
/// text, typing, edits, deletes, reactions and media supported. Its
/// recipient is a binding's `telegram_chat_id`; each delivery hands its
/// provider the event and that chat, written as a string.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::telegram::MockTelegramProvider;
/// use roomkit::{Channel, TelegramChannelOptions, TransportProvider, telegram_channel};
///
/// let channel = telegram_channel(
///     ChannelId::new("telegram")?,
///     TelegramChannelOptions {
///         provider: Some(TransportProvider::telegram(MockTelegramProvider::new())),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("telegram_chat_id"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockTelegramProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn telegram_channel(
    channel_id: ChannelId,
    options: TelegramChannelOptions,
) -> TransportChannel {
    TransportChannel::new(
        channel_id,
        ChannelType::TELEGRAM,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(telegram_capabilities()),
            ..TransportChannelOptions::default()
        },
    )
}

/// What a Telegram channel supports (Appendix A.13): Python's
/// `TELEGRAM_CAPABILITIES`.
fn telegram_capabilities() -> ChannelCapabilities {
    let media = [
        ChannelMediaType::Text,
        ChannelMediaType::Rich,
        ChannelMediaType::Media,
        ChannelMediaType::Audio,
        ChannelMediaType::Video,
        ChannelMediaType::Location,
    ];
    ChannelCapabilities {
        media_types: BTreeSet::from(media),
        max_length: Some(TELEGRAM_MAX_LENGTH),
        caption_max_length: Some(TELEGRAM_CAPTION_MAX_LENGTH),
        supports_buttons: true,
        supports_rich_text: true,
        supports_typing: true,
        supports_edit: true,
        supports_delete: true,
        supports_reactions: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
