//! The email channel (RFC Appendix A.2): Python's `EmailChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{
    ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType, Metadata,
};
use serde_json::Value;

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// The keywords of [`email_channel`]: Python's `provider=None` and
/// `from_address=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EmailChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
    /// The sender every send names; without it, the sender a binding's
    /// metadata holds under `from_`, else none.
    pub from_address: Option<String>,
}

/// An email transport channel (Appendix A.2): Python's `EmailChannel(
/// channel_id, *, provider=None, from_address=None)`. Its type is email,
/// its media text, rich and media, with no length limit, threading, rich
/// text and media supported. Its addresses are compared and stored in lower
/// case, without a display name (`Alice <Alice@X.com>` is `alice@x.com`),
/// and its recipient is a binding's `email_address`. Each delivery hands
/// its provider the event, the recipient as the binding writes it, the
/// sender (`from_address`, else the binding's `from_`) and the subject the
/// binding holds under `subject`.
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::email::MockEmailProvider;
/// use roomkit::{Channel, EmailChannelOptions, TransportProvider, email_channel};
///
/// let mock = MockEmailProvider::new();
/// let channel = email_channel(
///     ChannelId::new("email")?,
///     EmailChannelOptions {
///         provider: Some(TransportProvider::email(mock.clone())),
///         from_address: Some("desk@example.com".to_owned()),
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("email_address"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockEmailProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn email_channel(channel_id: ChannelId, options: EmailChannelOptions) -> TransportChannel {
    let from_address = options.from_address.map_or(Value::Null, Value::from);
    let defaults = Metadata::from_iter([
        ("from_".to_owned(), from_address),
        ("subject".to_owned(), Value::Null),
    ]);
    TransportChannel::new(
        channel_id,
        ChannelType::EMAIL,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(email_capabilities()),
            defaults: Some(defaults),
            ..TransportChannelOptions::default()
        },
    )
}

/// What an email channel supports (Appendix A.2): Python's
/// `EMAIL_CAPABILITIES`.
fn email_capabilities() -> ChannelCapabilities {
    let media = [
        ChannelMediaType::Text,
        ChannelMediaType::Rich,
        ChannelMediaType::Media,
    ];
    ChannelCapabilities {
        media_types: BTreeSet::from(media),
        supports_threading: true,
        supports_rich_text: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
