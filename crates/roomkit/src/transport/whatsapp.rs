//! WhatsApp Business and Personal channel factories (RFC Appendix A.3 and A.4).

use roomkit_core::model::{ChannelCapabilities, ChannelId, ChannelMediaType, ChannelType};

use super::{TransportChannel, TransportChannelOptions, TransportProvider, with_provider_changes};
use crate::CountryCode;

/// Keywords for the WhatsApp Business channel.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WhatsappChannelOptions {
    /// Delivery provider. Without one the channel sends nothing.
    pub provider: Option<TransportProvider>,
    /// Country code for local phone numbers.
    pub default_country_code: Option<CountryCode>,
}

/// Keywords for the WhatsApp Personal channel.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WhatsappPersonalChannelOptions {
    /// Delivery provider. Without one the channel sends nothing.
    pub provider: Option<TransportProvider>,
    /// Country code for local phone numbers.
    pub default_country_code: Option<CountryCode>,
}

/// Creates a WhatsApp Business channel with templates, buttons and quick replies.
/// Text messages allow 4,096 characters and media captions allow 1,024.
#[must_use]
pub fn whatsapp_channel(
    channel_id: ChannelId,
    options: WhatsappChannelOptions,
) -> TransportChannel {
    let mut capabilities = shared_capabilities();
    capabilities.media_types.insert(ChannelMediaType::Template);
    capabilities.caption_max_length = Some(1024);
    capabilities.supports_templates = true;
    capabilities.supports_rich_text = true;
    capabilities.supports_buttons = true;
    capabilities.max_buttons = Some(3);
    capabilities.supports_quick_replies = true;
    TransportChannel::new(
        channel_id,
        ChannelType::WHATSAPP,
        TransportChannelOptions {
            capabilities: Some(capabilities),
            provider: options.provider,
            country_code: options.default_country_code,
            ..TransportChannelOptions::default()
        },
    )
}

/// Creates a WhatsApp Personal channel. Private chats use the sender's number.
/// Text messages allow 4,096 characters. Groups keep their JID. Only providers addressing changes by message id
/// enable native edits and deletes.
#[must_use]
pub fn whatsapp_personal_channel(
    channel_id: ChannelId,
    options: WhatsappPersonalChannelOptions,
) -> TransportChannel {
    let mut capabilities = shared_capabilities();
    capabilities
        .media_types
        .extend([ChannelMediaType::Audio, ChannelMediaType::Video]);
    capabilities.supports_audio = true;
    capabilities.supported_audio_formats = vec!["audio/ogg".into(), "audio/mp4".into()];
    capabilities.supports_video = true;
    capabilities.supported_video_formats = vec!["video/mp4".into()];
    capabilities.supports_typing = true;
    TransportChannel::new(
        channel_id,
        ChannelType::WHATSAPP_PERSONAL,
        TransportChannelOptions {
            capabilities: Some(with_provider_changes(
                capabilities,
                options.provider.as_ref(),
            )),
            provider: options.provider,
            country_code: options.default_country_code,
            ..TransportChannelOptions::default()
        },
    )
}

fn shared_capabilities() -> ChannelCapabilities {
    ChannelCapabilities {
        media_types: [
            ChannelMediaType::Text,
            ChannelMediaType::Rich,
            ChannelMediaType::Media,
            ChannelMediaType::Location,
        ]
        .into(),
        max_length: Some(4096),
        supports_read_receipts: true,
        supports_reactions: true,
        supports_media: true,
        ..ChannelCapabilities::default()
    }
}
