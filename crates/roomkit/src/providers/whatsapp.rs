//! WhatsApp delivery for Business and Personal channels (Appendix A.3 and A.4).
//! Applications supply their own network implementations.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{InboundMessage, Metadata, ProviderResult, RoomEvent};

/// The name [`MockWhatsAppProvider`] goes by: Python's, the name of its
/// class.
const MOCK_NAME: &str = "MockWhatsAppProvider";

/// Parameters for a named WhatsApp template.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SendTemplateOptions {
    /// Named substitutions for the template, if supplied.
    pub params: Option<Metadata>,
}

/// Delivery contract shared by both WhatsApp channels.
pub trait WhatsAppProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to the WhatsApp chat `to`: what the vendor answered,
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
    /// the ids WhatsApp gave it (RFC §6.6): an edit or a
    /// delete naming them in `target_provider_message_ids`. The Personal
    /// channel then declares edits and deletes on its bindings.
    /// Otherwise the chat receives a text version. Python's
    /// `changes_by_provider_message_id`, false by default.
    fn changes_by_provider_message_id(&self) -> bool {
        false
    }

    /// Parses an inbound webhook.
    ///
    /// # Errors
    ///
    /// Reports an invalid payload or an unsupported operation.
    fn parse_webhook<'a>(
        &'a self,
        payload: &'a Metadata,
    ) -> impl Future<Output = Result<InboundMessage, ChannelError>> + Send + 'a {
        let _ = payload;
        ready(Err(not_implemented(String::new())))
    }

    /// Sends a named template to a WhatsApp address.
    ///
    /// # Errors
    ///
    /// Reports provider errors or an unsupported operation.
    fn send_template<'a>(
        &'a self,
        to: &'a str,
        template_name: &'a str,
        options: SendTemplateOptions,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let _ = (to, template_name);
        drop(options);
        ready(Err(not_implemented(String::new())))
    }

    /// Reacts to the sender's message. An empty emoji removes the reaction.
    ///
    /// # Errors
    ///
    /// Reports provider errors or an unsupported operation.
    fn send_reaction<'a>(
        &'a self,
        chat: &'a str,
        sender: &'a str,
        message_id: &'a str,
        emoji: &'a str,
    ) -> impl Future<Output = Result<(), ChannelError>> + Send + 'a {
        let _ = (chat, sender, message_id, emoji);
        ready(Err(not_implemented(String::new())))
    }

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockWhatsAppProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// The public mock of the interface: Python's `MockWhatsAppProvider`,
/// whose name it goes by. It records each send ([`sent`](Self::sent)) and
/// accepts it under a fresh id. Its clones share what it recorded, so that
/// a test keeps one while a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockWhatsAppProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
}

impl MockWhatsAppProvider {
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

impl WhatsAppProvider for MockWhatsAppProvider {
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

    // Python: MockWhatsAppProvider records {event, to} and answers with a
    // fresh id; its name is its class's.
    #[tokio::test]
    async fn the_mock_records_each_send_under_a_fresh_id() {
        let mock = MockWhatsAppProvider::new();
        let first = mock.send(&event(), "-100777").await.unwrap();
        let second = mock.send(&event(), "42").await.unwrap();
        assert!(first.success);
        assert_ne!(first.provider_message_id, second.provider_message_id);
        let to: Vec<String> = mock.sent().into_iter().map(|sent| sent.to).collect();
        assert_eq!(to, ["-100777", "42"]);
        assert_eq!(mock.name(), "MockWhatsAppProvider");
    }

    #[tokio::test]
    async fn optional_operations_report_not_implemented() {
        let mock = MockWhatsAppProvider::new();
        let errors = [
            mock.parse_webhook(&Metadata::new()).await.unwrap_err(),
            mock.send_template("chat", "welcome", SendTemplateOptions::default())
                .await
                .unwrap_err(),
            mock.send_reaction("chat", "sender", "id", "")
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(
                error.downcast_ref::<crate::ClassedError>().unwrap().class(),
                "NotImplementedError"
            );
        }
        assert_eq!(mock.sent(), Vec::new());
        mock.close().await;
    }
}
