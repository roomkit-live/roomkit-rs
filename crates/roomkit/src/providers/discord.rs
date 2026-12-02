//! The Discord provider interface: Python's `roomkit.providers.discord`, its
//! `DiscordProvider` and its public mock.
//!
//! A provider sends a room's event to a Discord channel, named by its
//! snowflake, and answers with the [`ProviderResult`] of its vendor (RFC
//! §5.13); it may add a reaction to a message. Reading Discord's messages is
//! no member of the interface: a gateway beside it, the vendor's, reads them
//! and hands them to the kit. The Discord channel
//! ([`discord_channel`](crate::discord_channel)) hands the provider each
//! event it delivers, through a [`TransportProvider`](crate::TransportProvider).
//! The vendors' providers live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{ProviderResult, RoomEvent};

/// The name [`MockDiscordProvider`] goes by: Python's, the name of its
/// class.
const MOCK_NAME: &str = "MockDiscordProvider";

/// A Discord provider: Python's `DiscordProvider`. Its [`send`](Self::send)
/// delivers an event; its [`send_reaction`](Self::send_reaction) adds a
/// reaction to a message, which a provider that does not leaves refused.
pub trait DiscordProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to the Discord channel `to`, its snowflake written as
    /// a string: what the vendor answered, a refusal among them, as a
    /// [`ProviderResult`].
    ///
    /// # Errors
    ///
    /// What the provider raised in place of a result, as Python's `send`
    /// may raise.
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a;

    /// Adds the reaction `emoji` (a Unicode emoji, or a custom one written
    /// `name:id`) to the message `message_id` of the Discord channel
    /// `channel_id`: Python's `send_reaction(channel_id, message_id,
    /// emoji)`.
    ///
    /// # Errors
    ///
    /// By default the provider adds no reaction, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn send_reaction<'a>(
        &'a self,
        channel_id: &'a str,
        message_id: &'a str,
        emoji: &'a str,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send + 'a {
        let _ = (channel_id, message_id, emoji);
        ready(Err(not_implemented(format!(
            "{} does not support reactions",
            self.name()
        ))))
    }

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockDiscordProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// A reaction a [`MockDiscordProvider`] recorded: Python's `reactions`
/// entries, `{"channel_id", "message_id", "emoji"}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentReaction {
    /// The Discord channel of the message.
    pub channel_id: String,
    /// The message reacted to.
    pub message_id: String,
    /// The reaction.
    pub emoji: String,
}

/// The public mock of the interface: Python's `MockDiscordProvider`, whose
/// name it goes by. It records each send ([`sent`](Self::sent)), accepted
/// under a fresh id, and each reaction ([`reactions`](Self::reactions)).
/// Its clones share what it recorded, so that a test keeps one while a
/// channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockDiscordProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
    reactions: Arc<Mutex<Vec<SentReaction>>>,
}

impl MockDiscordProvider {
    /// A mock that recorded nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every send recorded, in order: Python's `sent`.
    #[must_use]
    pub fn sent(&self) -> Vec<SentMessage> {
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Every reaction recorded, in order: Python's `reactions`.
    #[must_use]
    pub fn reactions(&self) -> Vec<SentReaction> {
        self.reactions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl DiscordProvider for MockDiscordProvider {
    fn name(&self) -> &str {
        MOCK_NAME
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let sent = SentMessage {
            event: event.clone(),
            to: to.to_owned(),
        };
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(sent);
        let result = ProviderResult {
            provider_message_id: Some(uuid::Uuid::new_v4().simple().to_string()),
            ..ProviderResult::new(true)
        };
        ready(Ok(result))
    }

    fn send_reaction<'a>(
        &'a self,
        channel_id: &'a str,
        message_id: &'a str,
        emoji: &'a str,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send + 'a {
        let reaction = SentReaction {
            channel_id: channel_id.to_owned(),
            message_id: message_id.to_owned(),
            emoji: emoji.to_owned(),
        };
        self.reactions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(reaction);
        ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use crate::model::{ChannelId, ChannelType, EventSource, RoomId, TextContent};

    use super::*;

    fn event() -> RoomEvent {
        let source = EventSource::new(ChannelId::new("ws").unwrap(), ChannelType::WEBSOCKET);
        RoomEvent::new(
            RoomId::new("room-1").unwrap(),
            source,
            TextContent::new("Hi"),
        )
    }

    // Python: MockDiscordProvider records {event, to} and answers with a
    // fresh id; its name is its class's.
    #[tokio::test]
    async fn the_mock_records_each_send_under_a_fresh_id() {
        let mock = MockDiscordProvider::new();
        let first = mock.send(&event(), "1250000000000000001").await.unwrap();
        let second = mock.send(&event(), "1250000000000000002").await.unwrap();
        assert!(first.success);
        assert_ne!(first.provider_message_id, second.provider_message_id);
        let to: Vec<String> = mock.sent().into_iter().map(|sent| sent.to).collect();
        assert_eq!(to, ["1250000000000000001", "1250000000000000002"]);
        assert_eq!(mock.name(), "MockDiscordProvider");
    }

    // Python: MockDiscordProvider records {channel_id, message_id, emoji}.
    #[tokio::test]
    async fn the_mock_records_each_reaction() {
        let mock = MockDiscordProvider::new();
        mock.send_reaction("999", "123", "🔥").await.unwrap();
        let recorded = SentReaction {
            channel_id: "999".to_owned(),
            message_id: "123".to_owned(),
            emoji: "🔥".to_owned(),
        };
        assert_eq!(mock.reactions(), [recorded]);
        assert_eq!(mock.sent(), []);
    }

    /// A provider that sends and adds no reaction.
    struct Plain;

    impl DiscordProvider for Plain {
        fn send<'a>(
            &'a self,
            _event: &'a RoomEvent,
            _to: &'a str,
        ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
            ready(Ok(ProviderResult::new(true)))
        }
    }

    // Python: DiscordProvider.send_reaction raises NotImplementedError in
    // its own words, f"{self.name} does not support reactions".
    #[tokio::test]
    async fn a_provider_adds_no_reaction_by_default() {
        let refused = Plain.send_reaction("999", "123", "🔥").await.unwrap_err();
        assert_eq!(refused.to_string(), "Plain does not support reactions");
        let class = refused.downcast_ref::<crate::ClassedError>().unwrap();
        assert_eq!(class.class(), "NotImplementedError");
    }
}
