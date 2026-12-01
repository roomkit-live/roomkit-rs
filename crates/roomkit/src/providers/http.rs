//! The webhook provider interface (RFC §6.3, the Webhook row): Python's
//! `roomkit.providers.http`, its `HTTPProvider` and its public mock.
//!
//! A provider delivers a room's event to a webhook, an HTTP endpoint it is
//! configured with, and answers with the [`ProviderResult`] of the request
//! (RFC §5.13). Reading an inbound webhook is no member of the interface: it
//! is a function beside it (`parse_http_webhook`). The webhook channel
//! ([`http_channel`](crate::http_channel)) hands the provider each event it
//! delivers, through a [`TransportProvider`](crate::TransportProvider). The
//! providers themselves live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use crate::channel::ChannelError;
use crate::model::{ProviderResult, RoomEvent};

/// The name [`MockHttpProvider`] goes by: Python's, the name of its class.
const MOCK_NAME: &str = "MockHTTPProvider";

/// A webhook provider: Python's `HTTPProvider`. Its [`send`](Self::send)
/// delivers an event.
pub trait HttpProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` for the recipient `to`, the one a binding names under
    /// `recipient_id`, empty where it names none: the provider posts to the
    /// URL it is configured with. What the endpoint answered, a refusal
    /// among them, as a [`ProviderResult`].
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

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockHttpProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// The public mock of the interface: Python's `MockHTTPProvider`, whose
/// name it goes by. It records each send ([`sent`](Self::sent)) and accepts
/// it under a fresh id. Its clones share what it recorded, so that a test
/// keeps one while a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockHttpProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
}

impl MockHttpProvider {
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

impl HttpProvider for MockHttpProvider {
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

    // Python: MockHTTPProvider records {event, to} and answers with a fresh
    // id; its name is its class's.
    #[tokio::test]
    async fn the_mock_records_each_send_under_a_fresh_id() {
        let mock = MockHttpProvider::new();
        let first = mock.send(&event(), "user-1").await.unwrap();
        let second = mock.send(&event(), "").await.unwrap();
        assert!(first.success);
        assert_ne!(first.provider_message_id, second.provider_message_id);
        let to: Vec<String> = mock.sent().into_iter().map(|sent| sent.to).collect();
        assert_eq!(to, ["user-1", ""]);
        assert_eq!(mock.name(), "MockHTTPProvider");
    }
}
