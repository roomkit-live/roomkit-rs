//! The Teams channel (RFC Appendix A.6): Python's `TeamsChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};

use super::{TransportChannel, TransportChannelOptions, TransportProvider, with_provider_changes};

/// The longest text a Teams channel declares (Appendix A.6, the platform's
/// limit): Python's `TEAMS_CAPABILITIES.max_length`. Teams measures a
/// message in UTF-16 and refuses one past its budget (80 KB recommended,
/// `413 MessageSizeTooBig`), while `max_length` counts code points (RFC
/// §6.6): at four bytes a code point at most, any text cut to 20,000 fits.
const TEAMS_MAX_LENGTH: u64 = 20_000;

/// The keywords of [`teams_channel`]: Python's `provider=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TeamsChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
}

/// A Teams transport channel (Appendix A.6): Python's
/// `TeamsChannel(channel_id, *, provider=None)`. Its type is teams, its
/// media text and rich, at most 20,000 characters, threading, reactions,
/// read receipts and rich text supported, and edits and deletes by Teams'
/// activity ids when its provider changes a message so
/// ([`changes_by_provider_message_id`](crate::providers::teams::TeamsProvider::changes_by_provider_message_id),
/// RFC §6.6). Its recipient is a binding's `teams_conversation_id`; each
/// delivery hands its provider the event and that conversation.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::teams::MockTeamsProvider;
/// use roomkit::{Channel, TeamsChannelOptions, TransportProvider, teams_channel};
///
/// let channel = teams_channel(
///     ChannelId::new("teams")?,
///     TeamsChannelOptions {
///         provider: Some(TransportProvider::teams(MockTeamsProvider::new())),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("teams_conversation_id"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockTeamsProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn teams_channel(channel_id: ChannelId, options: TeamsChannelOptions) -> TransportChannel {
    TransportChannel::new(
        channel_id,
        ChannelType::TEAMS,
        TransportChannelOptions {
            capabilities: Some(with_provider_changes(
                teams_capabilities(),
                options.provider.as_ref(),
            )),
            provider: options.provider,
            ..TransportChannelOptions::default()
        },
    )
}

/// What a Teams channel supports (Appendix A.6): Python's
/// `TEAMS_CAPABILITIES`.
fn teams_capabilities() -> ChannelCapabilities {
    ChannelCapabilities {
        media_types: BTreeSet::from([ChannelMediaType::Text, ChannelMediaType::Rich]),
        max_length: Some(TEAMS_MAX_LENGTH),
        supports_threading: true,
        supports_reactions: true,
        supports_read_receipts: true,
        supports_rich_text: true,
        ..ChannelCapabilities::default()
    }
}
