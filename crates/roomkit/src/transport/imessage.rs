//! Chat-addressed iMessage transport (RFC Appendix A.19).

use roomkit_core::model::{ChannelId, ChannelType};
use roomkit_core::rules::addresses::{Addressing, ChannelAddressing, ChannelAddressingOptions};

use super::{TransportChannel, TransportChannelOptions, TransportProvider};

/// Options for [`imessage_channel`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ImessageChannelOptions {
    /// The provider to send through. Without one the channel receives only.
    pub provider: Option<TransportProvider>,
}

/// Create a text transport for iMessage. The inbound `chat_id` becomes the
/// binding's `imessage_chat_id`. Replies stay in that chat, even when the
/// author also participates in another conversation (RFC §5.7, A.19).
#[must_use]
pub fn imessage_channel(
    channel_id: ChannelId,
    options: ImessageChannelOptions,
) -> TransportChannel {
    let addressing = ChannelAddressing::new(
        Addressing::Chat,
        ChannelAddressingOptions {
            recipient_key: Some("imessage_chat_id".to_owned()),
            chat_key: Some("chat_id".to_owned()),
            replies_to_sender: false,
        },
    );
    TransportChannel::new(
        channel_id,
        ChannelType::IMESSAGE,
        TransportChannelOptions {
            provider: options.provider,
            addressing: Some(addressing),
            ..TransportChannelOptions::default()
        },
    )
}
