//! What the channel a message arrives on answers of it (RFC §5.7, §10.4):
//! the address naming its conversation and where a reply to it goes, which
//! Python's framework asks the channel's `conversation_address` and
//! `reply_metadata` methods. The driver asks the channel as the message
//! enters; the core routes and records the sender by the answers.

use std::collections::BTreeMap;

use crate::model::InboundMessage;
use crate::ops::ChannelConfig;
use crate::rules::addresses::SYSTEM_SENDER;
use crate::rules::routing::{self, Sender};

/// What the channel a message arrives on answers of it, as the message
/// enters (RFC §5.7, §10.4): the core routes the message by its
/// conversation and records the sender with its reply metadata (RFC §10.1
/// step 2). A message entered without them is answered by its channel's
/// declaration: its chat under its chat key, else its sender on a channel
/// that replies to its senders, under its recipient key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageAnswers {
    /// The address naming the message's conversation, Python's
    /// `conversation_address(message)`: its sender's, or on a chat channel
    /// the chat it was posted in; empty for a message with no address.
    pub conversation: String,
    /// The binding metadata that makes the room reply where the message
    /// came from, Python's `reply_metadata(message)`: the sender's address
    /// or the chat under the channel's recipient key, none on a channel
    /// with no addressee of its own.
    pub reply_metadata: BTreeMap<String, String>,
    /// The depth of the turn the call runs within (RFC §8.3), which the
    /// message's event takes at least, whatever depth its parse set: 0
    /// outside a turn.
    pub chain_floor: u32,
    /// The key the delivery path publishes the message under, in the
    /// framework's publication namespace (RFC §22.1): the one such key the
    /// pipeline admits on it, a key in that namespace being dropped from
    /// any other message; `None` for every message but a publication.
    pub publication: Option<String>,
    /// What the runtime wrote, when the delivery path publishes the
    /// runtime's own text (a background result handed back, `handback`):
    /// the message's event carries it as its runtime record once what the
    /// caller's metadata brought was removed (RFC §6.4); `None` for every
    /// other message. Python's `DeliveryItem.runtime_record`, which the
    /// delivery path sets.
    pub runtime_record: Option<String>,
    /// Whether the framework wrote the message itself (a `deliver`: RFC
    /// §10.4), which the delivery path says of its own message and nothing
    /// says of any other. The identity step leaves such a message alone
    /// (RFC §11.6); it never reads the sender `system` for it, which any
    /// caller can write. Python's `is_framework_message`.
    pub framework_own: bool,
    /// Whether the message is the record of a report a delivery injects
    /// into a realtime session (RFC §22.1, Report delivery), which the
    /// delivery path says of its own message alone: it needs no address,
    /// the session being the agent told (RFC §10.1.2 rule 3). Python's
    /// `is_injection_record`.
    pub report_record: bool,
}

impl MessageAnswers {
    /// What `channel` answers of `message` by its declaration: the chat
    /// read under its chat key, else the sender's address on a channel
    /// whose replies go to its senders (`routing_address`), written under
    /// its recipient key as where replies go.
    pub(crate) fn declared(channel: &ChannelConfig, message: &InboundMessage) -> Self {
        let address = routing::routing_address(
            channel.addressing,
            &message.sender_id,
            &message.metadata,
            channel.chat_key.as_deref(),
        );
        let reply_metadata = address
            .iter()
            .zip(&channel.recipient_key)
            .map(|(address, key)| (key.clone(), address.clone()))
            .collect();
        Self {
            conversation: address.unwrap_or_default(),
            reply_metadata,
            chain_floor: 0,
            publication: None,
            runtime_record: None,
            framework_own: false,
            report_record: false,
        }
    }

    /// The sender of `message` as routing names them (RFC §10.4): the
    /// conversation as their address, none for a blank one and for the
    /// framework's own sender `system`, which names no correspondent.
    pub(crate) fn sender(self, message: &InboundMessage) -> Sender {
        let named = message.sender_id != SYSTEM_SENDER && !self.conversation.trim().is_empty();
        Sender {
            address: named.then_some(self.conversation),
            identity_id: None,
            reply_metadata: self.reply_metadata,
        }
    }
}
