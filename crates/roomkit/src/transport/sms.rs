//! The SMS channel (RFC Appendix A.1): Python's `SMSChannel` factory.

use std::collections::BTreeSet;

use roomkit_core::model::{
    ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType, Metadata,
};
use serde_json::Value;

use super::{TransportChannel, TransportChannelOptions, TransportProvider};
use crate::CountryCode;

/// The longest text an SMS channel declares (Appendix A.1, the platform's
/// limit): Python's `SMS_CAPABILITIES.max_length`.
const SMS_MAX_LENGTH: u64 = 1600;

/// The keywords of [`sms_channel`]: Python's `provider=None`,
/// `from_number=None` and `default_country_code=None`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SmsChannelOptions {
    /// The provider the channel hands each event it delivers: none by
    /// default, a channel that delivers nothing.
    pub provider: Option<TransportProvider>,
    /// The number every send names as its sender; without it, the sender a
    /// binding's metadata holds under `from_`, else none (the provider's
    /// own).
    pub from_number: Option<String>,
    /// The country code a number written without one takes; without it,
    /// such a number is kept as written.
    pub default_country_code: Option<CountryCode>,
}

/// An SMS transport channel (Appendix A.1): Python's `SMSChannel(
/// channel_id, *, provider=None, from_number=None,
/// default_country_code=None)`. Its type is sms, its media text and media,
/// at most 1600 characters, read receipts and media
/// (`image/jpeg`, `image/png`, `image/gif`) supported. Its addresses are
/// phone numbers, and its recipient is a binding's `phone_number`; a
/// message received with media is an MMS. Each delivery hands its provider
/// the event, the recipient as the binding writes it and the sender
/// (`from_number`, else the binding's `from_`).
///
/// ```
/// use roomkit::model::ChannelId;
/// use roomkit::providers::sms::MockSmsProvider;
/// use roomkit::{Channel, SmsChannelOptions, TransportProvider, sms_channel};
///
/// let mock = MockSmsProvider::new();
/// let channel = sms_channel(
///     ChannelId::new("sms")?,
///     SmsChannelOptions {
///         provider: Some(TransportProvider::sms(mock.clone())),
///         from_number: Some("+15550000001".to_owned()),
///         ..SmsChannelOptions::default()
///     },
/// );
/// assert_eq!(channel.recipient_key().as_deref(), Some("phone_number"));
/// assert_eq!(channel.provider_name().as_deref(), Some("MockSMSProvider"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub fn sms_channel(channel_id: ChannelId, options: SmsChannelOptions) -> TransportChannel {
    let from_number = options.from_number.map_or(Value::Null, Value::from);
    let defaults = Metadata::from_iter([("from_".to_owned(), from_number)]);
    TransportChannel::new(
        channel_id,
        ChannelType::SMS,
        TransportChannelOptions {
            provider: options.provider,
            capabilities: Some(sms_capabilities()),
            country_code: options.default_country_code,
            defaults: Some(defaults),
            ..TransportChannelOptions::default()
        },
    )
}

/// What an SMS channel supports (Appendix A.1): Python's
/// `SMS_CAPABILITIES`.
fn sms_capabilities() -> ChannelCapabilities {
    let media = [ChannelMediaType::Text, ChannelMediaType::Media];
    let images = ["image/jpeg", "image/png", "image/gif"];
    ChannelCapabilities {
        media_types: BTreeSet::from(media),
        max_length: Some(SMS_MAX_LENGTH),
        supports_read_receipts: true,
        supports_media: true,
        supported_media_types: images.map(str::to_owned).to_vec(),
        ..ChannelCapabilities::default()
    }
}
