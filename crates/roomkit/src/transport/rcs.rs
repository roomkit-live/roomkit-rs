//! The RCS channel (RFC Appendix A.7): Python's `RCSChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{
    ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType, Metadata,
};
use serde_json::Value;

use super::{TransportChannel, TransportChannelOptions, TransportProvider};
use crate::CountryCode;

/// The longest text an RCS channel declares (Appendix A.7, the platform's
/// limit): Python's `RCS_CAPABILITIES.max_length`.
const RCS_MAX_LENGTH: u64 = 8000;

/// The keywords of [`rcs_channel`]: Python's `provider=None`,
/// `fallback=True` and `default_country_code=None`.
#[derive(Clone, Debug, PartialEq)]
pub struct RcsChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
    /// Whether each send may fall back to SMS where the number cannot take
    /// RCS: on by default.
    pub fallback: bool,
    /// The country code a number written without one takes; without it,
    /// such a number is kept as written.
    pub default_country_code: Option<CountryCode>,
}

impl Default for RcsChannelOptions {
    fn default() -> Self {
        Self {
            provider: None,
            fallback: true,
            default_country_code: None,
        }
    }
}

/// An RCS transport channel (Appendix A.7): Python's `RCSChannel(
/// channel_id, *, provider=None, fallback=True,
/// default_country_code=None)`. Its type is rcs, its media text, rich and
/// media, at most 8000 characters, read receipts, typing, rich text,
/// buttons, quick replies, cards and media supported. Its addresses are
/// phone numbers, and its recipient is a binding's `phone_number`. Each
/// delivery hands its provider the event, the recipient as the binding
/// writes it and the channel's fallback setting.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::rcs::MockRcsProvider;
/// use roomkit::{Channel, RcsChannelOptions, TransportProvider, rcs_channel};
///
/// let channel = rcs_channel(
///     ChannelId::new("rcs")?,
///     RcsChannelOptions {
///         provider: Some(TransportProvider::rcs(MockRcsProvider::default())),
///         fallback: false,
///         ..RcsChannelOptions::default()
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("phone_number"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockRCSProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn rcs_channel(channel_id: ChannelId, options: RcsChannelOptions) -> TransportChannel {
    let defaults = Metadata::from_iter([("fallback".to_owned(), Value::from(options.fallback))]);
    TransportChannel::new(
        channel_id,
        ChannelType::RCS,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(rcs_capabilities()),
            country_code: options.default_country_code,
            defaults: Some(defaults),
            ..TransportChannelOptions::default()
        },
    )
}

/// What an RCS channel supports (Appendix A.7): Python's
/// `RCS_CAPABILITIES`.
fn rcs_capabilities() -> ChannelCapabilities {
    let media = [
        ChannelMediaType::Text,
        ChannelMediaType::Rich,
        ChannelMediaType::Media,
    ];
    ChannelCapabilities {
        media_types: BTreeSet::from(media),
        max_length: Some(RCS_MAX_LENGTH),
        supports_read_receipts: true,
        supports_typing: true,
        supports_rich_text: true,
        supports_buttons: true,
        supports_quick_replies: true,
        supports_cards: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
