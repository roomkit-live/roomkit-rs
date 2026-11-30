//! The Messenger channel (RFC Appendix A.5): Python's `MessengerChannel`
//! factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The longest text a Messenger channel declares (Appendix A.5, the
/// platform's limit): Python's `MESSENGER_CAPABILITIES.max_length`.
const MESSENGER_MAX_LENGTH: u64 = 2000;

/// The most buttons a Messenger message holds: Python's
/// `MESSENGER_CAPABILITIES.max_buttons`.
const MESSENGER_MAX_BUTTONS: u32 = 3;

/// The keywords of [`messenger_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MessengerChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A Messenger transport channel (Appendix A.5): Python's
/// `MessengerChannel(channel_id, *, provider=None)`. Its type is messenger,
/// its media text, rich, media and template, at most 2000 characters, read
/// receipts, deletion, buttons (at most three), quick replies and media
/// supported. Its recipient is a binding's `facebook_user_id`; each
/// delivery hands its provider the event and that recipient.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::messenger::MockMessengerProvider;
/// use roomkit::{Channel, MessengerChannelOptions, TransportProvider, messenger_channel};
///
/// let channel = messenger_channel(
///     ChannelId::new("messenger")?,
///     MessengerChannelOptions {
///         provider: Some(TransportProvider::messenger(MockMessengerProvider::new())),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("facebook_user_id"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockMessengerProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn messenger_channel(
    channel_id: ChannelId,
    options: MessengerChannelOptions,
) -> TransportChannel {
    TransportChannel::new(
        channel_id,
        ChannelType::MESSENGER,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(messenger_capabilities()),
            ..TransportChannelOptions::default()
        },
    )
}

/// What a Messenger channel supports (Appendix A.5): Python's
/// `MESSENGER_CAPABILITIES`.
fn messenger_capabilities() -> ChannelCapabilities {
    let media = [
        ChannelMediaType::Text,
        ChannelMediaType::Rich,
        ChannelMediaType::Media,
        ChannelMediaType::Template,
    ];
    ChannelCapabilities {
        media_types: BTreeSet::from(media),
        max_length: Some(MESSENGER_MAX_LENGTH),
        supports_read_receipts: true,
        supports_delete: true,
        supports_buttons: true,
        max_buttons: Some(MESSENGER_MAX_BUTTONS),
        supports_quick_replies: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
