//! The Buzz provider interface: Python's `roomkit.providers.buzz`, its
//! `BuzzRelayProvider` and its public mock.
//!
//! Buzz is a chat over a Nostr relay. A provider sends a room's event to a
//! Buzz channel, named by the relay channel's UUID, and answers with the
//! [`ProviderResult`] of its vendor (RFC §5.13); it may add a reaction to a
//! relay event and retract one of its own. Reading Buzz's messages is no
//! member of the interface: a relay source beside it, the vendor's, reads
//! them and hands them to the kit. The Buzz channel
//! ([`buzz_channel`](crate::buzz_channel)) hands the provider each event it
//! delivers, through a [`TransportProvider`](crate::TransportProvider). The
//! vendors' providers live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{ProviderResult, RoomEvent};

/// The name [`MockBuzzProvider`] goes by: Python's, the name of its class.
const MOCK_NAME: &str = "MockBuzzProvider";

/// What [`MockBuzzProvider`] records for a reaction added: Python's
/// `"add"`.
const ADD: &str = "add";

/// What [`MockBuzzProvider`] records for a reaction retracted: Python's
/// `"remove"`.
const REMOVE: &str = "remove";

/// A Buzz relay provider: Python's `BuzzRelayProvider`. Its
/// [`send`](Self::send) delivers an event; its
/// [`send_reaction`](Self::send_reaction) and
/// [`remove_reaction`](Self::remove_reaction) add a reaction to a relay
/// event and retract one of its own, which a provider that does not leaves
/// refused.
pub trait BuzzRelayProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to the Buzz channel `to`, the relay channel's UUID:
    /// what the vendor answered, a refusal among them, as a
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

    /// Adds the reaction `emoji` (a Unicode emoji) to the relay event
    /// `target_event_id`, its Nostr id in hex: Python's
    /// `send_reaction(target_event_id, emoji)`. A result that succeeds names
    /// the reaction's own event as its `provider_message_id`, the id
    /// [`remove_reaction`](Self::remove_reaction) retracts.
    ///
    /// # Errors
    ///
    /// By default the provider adds no reaction, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn send_reaction<'a>(
        &'a self,
        target_event_id: &'a str,
        emoji: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let _ = (target_event_id, emoji);
        ready(Err(not_implemented(format!(
            "{} does not support reactions",
            self.name()
        ))))
    }

    /// Retracts one of the provider's own reactions, the relay event
    /// `reaction_event_id` a successful
    /// [`send_reaction`](Self::send_reaction) named, not the event reacted
    /// to: Python's `remove_reaction(reaction_event_id)`.
    ///
    /// # Errors
    ///
    /// By default the provider retracts no reaction, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn remove_reaction<'a>(
        &'a self,
        reaction_event_id: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let _ = reaction_event_id;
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

/// A send a [`MockBuzzProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// A reaction a [`MockBuzzProvider`] recorded: Python's `reactions`
/// entries, `{"action", "target", "emoji"}` for a reaction added and
/// `{"action", "target"}` for one retracted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentReaction {
    /// `"add"` for a reaction added, `"remove"` for one retracted.
    pub action: String,
    /// The relay event reacted to, or the reaction retracted.
    pub target: String,
    /// The reaction added; none for one retracted.
    pub emoji: Option<String>,
}

/// The public mock of the interface: Python's `MockBuzzProvider`, whose
/// name it goes by. It records each send ([`sent`](Self::sent)) and each
/// reaction added or retracted ([`reactions`](Self::reactions)), each
/// accepted under a fresh id. Its clones share what it recorded, so that a
/// test keeps one while a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockBuzzProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
    reactions: Arc<Mutex<Vec<SentReaction>>>,
}

impl MockBuzzProvider {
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

    /// Records `reaction` and accepts it under a fresh id.
    fn react(&self, reaction: SentReaction) -> ProviderResult {
        self.reactions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(reaction);
        accepted()
    }
}

/// A result that succeeds under a fresh id, as Python's mock answers:
/// `uuid4().hex`.
fn accepted() -> ProviderResult {
    ProviderResult {
        provider_message_id: Some(uuid::Uuid::new_v4().simple().to_string()),
        ..ProviderResult::new(true)
    }
}

impl BuzzRelayProvider for MockBuzzProvider {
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
        ready(Ok(accepted()))
    }

    fn send_reaction<'a>(
        &'a self,
        target_event_id: &'a str,
        emoji: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let reaction = SentReaction {
            action: ADD.to_owned(),
            target: target_event_id.to_owned(),
            emoji: Some(emoji.to_owned()),
        };
        ready(Ok(self.react(reaction)))
    }

    fn remove_reaction<'a>(
        &'a self,
        reaction_event_id: &'a str,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let reaction = SentReaction {
            action: REMOVE.to_owned(),
            target: reaction_event_id.to_owned(),
            emoji: None,
        };
        ready(Ok(self.react(reaction)))
    }
}

#[cfg(test)]
mod tests {
    use crate::model::{ChannelId, ChannelType, EventSource, RoomId, TextContent};

    use super::*;

    /// A Buzz channel's UUID.
    const GENERAL: &str = "e0fc39d0-495e-5d89-bd7a-42080c4eddf8";

    /// A relay event's id, 64 hex digits.
    const NOTE: &str = "aa63027b16d2c9522d9cb6751670f07c81fa39a6d2b4039e1ea3045f15078747";

    fn event() -> RoomEvent {
        let source = EventSource::new(ChannelId::new("ws").unwrap(), ChannelType::WEBSOCKET);
        RoomEvent::new(
            RoomId::new("room-1").unwrap(),
            source,
            TextContent::new("Hi"),
        )
    }

    // Python: MockBuzzProvider records {event, to} and answers with a fresh
    // id; its name is its class's.
    #[tokio::test]
    async fn the_mock_records_each_send_under_a_fresh_id() {
        let mock = MockBuzzProvider::new();
        let other = "9a337619-83eb-5a8d-9aff-354bc492f6f7";
        let first = mock.send(&event(), GENERAL).await.unwrap();
        let second = mock.send(&event(), other).await.unwrap();
        assert!(first.success);
        assert_ne!(first.provider_message_id, second.provider_message_id);
        let to: Vec<String> = mock.sent().into_iter().map(|sent| sent.to).collect();
        assert_eq!(to, [GENERAL, other]);
        assert_eq!(mock.name(), "MockBuzzProvider");
    }

    // Python: MockBuzzProvider records {action: "add", target, emoji} and
    // {action: "remove", target}, each accepted under a fresh id.
    #[tokio::test]
    async fn the_mock_records_each_reaction_added_and_retracted() {
        let mock = MockBuzzProvider::new();
        let added = mock.send_reaction(NOTE, "🔥").await.unwrap();
        let reaction = added.provider_message_id.clone().unwrap();
        let removed = mock.remove_reaction(&reaction).await.unwrap();
        assert!(added.success && removed.success);
        assert_ne!(added.provider_message_id, removed.provider_message_id);
        let recorded = [
            SentReaction {
                action: "add".to_owned(),
                target: NOTE.to_owned(),
                emoji: Some("🔥".to_owned()),
            },
            SentReaction {
                action: "remove".to_owned(),
                target: reaction,
                emoji: None,
            },
        ];
        assert_eq!(mock.reactions(), recorded);
        assert_eq!(mock.sent(), []);
    }

    /// A provider that sends and reacts to nothing.
    struct Plain;

    impl BuzzRelayProvider for Plain {
        fn send<'a>(
            &'a self,
            _event: &'a RoomEvent,
            _to: &'a str,
        ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
            ready(Ok(ProviderResult::new(true)))
        }
    }

    // Python: BuzzRelayProvider.send_reaction and remove_reaction raise
    // NotImplementedError in their own words, f"{self.name} does not
    // support reactions".
    #[tokio::test]
    async fn a_provider_adds_and_retracts_no_reaction_by_default() {
        let added = Plain.send_reaction(NOTE, "🔥").await.unwrap_err();
        let removed = Plain.remove_reaction(NOTE).await.unwrap_err();
        for refused in [added, removed] {
            assert_eq!(refused.to_string(), "Plain does not support reactions");
            let class = refused.downcast_ref::<crate::ClassedError>().unwrap();
            assert_eq!(class.class(), "NotImplementedError");
        }
    }
}
