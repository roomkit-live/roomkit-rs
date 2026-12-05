//! The Telegram provider interface (RFC Appendix A.13): Python's
//! `roomkit.providers.telegram`, its `TelegramProvider` and its public
//! mock.
//!
//! A provider sends a room's event to a Telegram chat and answers with the
//! [`ProviderResult`] of its vendor (RFC §5.13); it may check that a
//! webhook came from its vendor. Reading a webhook is no member of the interface:
//! it is a function beside it, the vendor's (`parse_telegram_webhook`). The
//! Telegram channel ([`telegram_channel`](crate::telegram_channel)) hands
//! the provider each event it delivers, through a
//! [`TransportProvider`](crate::TransportProvider). The vendors' providers
//! live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{ProviderResult, RoomEvent};

/// The name [`MockTelegramProvider`] goes by: Python's, the name of its
/// class.
const MOCK_NAME: &str = "MockTelegramProvider";

/// A Telegram provider (RFC Appendix A.13): Python's `TelegramProvider`.
/// Its [`send`](Self::send) delivers an event; its
/// [`verify_signature`](Self::verify_signature) checks that a webhook came
/// from its vendor, which a provider that does not leaves refused.
pub trait TelegramProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to the Telegram chat `to`: what the vendor answered,
    /// a refusal among them, as a [`ProviderResult`].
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

    /// Whether [`send`](Self::send) edits and deletes a message it sent, by
    /// the ids Telegram gave it (RFC §6.6, Appendix A.13): an edit or a
    /// delete naming them in `target_provider_message_ids`. The Telegram
    /// channel then declares edits and deletes on its bindings; without
    /// it, a change reaches the chat as its text form. Python's
    /// `changes_by_provider_message_id`, false by default.
    fn changes_by_provider_message_id(&self) -> bool {
        false
    }

    /// Whether a webhook came from the vendor, as `signature` (the
    /// request's `X-Telegram-Bot-Api-Secret-Token`) says of `payload`, its
    /// raw body: Python's `verify_signature(payload, signature)`.
    ///
    /// # Errors
    ///
    /// By default the provider checks no signature, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn verify_signature(&self, payload: &[u8], signature: &str) -> Result<bool, ChannelError> {
        let _ = (payload, signature);
        Err(not_implemented(format!(
            "{} does not support webhook signature verification",
            self.name()
        )))
    }

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockTelegramProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// The public mock of the interface: Python's `MockTelegramProvider`,
/// whose name it goes by. It records each send ([`sent`](Self::sent)) and
/// accepts it under a fresh id. Its clones share what it recorded, so that
/// a test keeps one while a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockTelegramProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
}

impl MockTelegramProvider {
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
}

impl TelegramProvider for MockTelegramProvider {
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

    // Python: MockTelegramProvider records {event, to} and answers with a
    // fresh id; its name is its class's.
    #[tokio::test]
    async fn the_mock_records_each_send_under_a_fresh_id() {
        let mock = MockTelegramProvider::new();
        let first = mock.send(&event(), "-100777").await.unwrap();
        let second = mock.send(&event(), "42").await.unwrap();
        assert!(first.success);
        assert_ne!(first.provider_message_id, second.provider_message_id);
        let to: Vec<String> = mock.sent().into_iter().map(|sent| sent.to).collect();
        assert_eq!(to, ["-100777", "42"]);
        assert_eq!(mock.name(), "MockTelegramProvider");
    }

    // Python: TelegramProvider.verify_signature raises NotImplementedError
    // in its own words.
    #[test]
    fn a_provider_checks_no_signature_by_default() {
        let refused = MockTelegramProvider::new()
            .verify_signature(b"{}", "secret")
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "MockTelegramProvider does not support webhook signature verification"
        );
        let class = refused.downcast_ref::<crate::ClassedError>().unwrap();
        assert_eq!(class.class(), "NotImplementedError");
    }
}
