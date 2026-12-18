//! iMessage delivery to provider-scoped chat IDs (RFC Appendix A.19).
//! The author of an inbound message remains distinct from that chat.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{ProviderResult, RoomEvent};

/// The name [`MockIMessageProvider`] goes by: Python's, the name of its
/// class.
const MOCK_NAME: &str = "MockIMessageProvider";

/// An iMessage provider (RFC Appendix A.19): Python's `IMessageProvider`.
/// Its [`send`](Self::send) delivers an event; its
/// [`verify_signature`](Self::verify_signature) checks that its vendor
/// signed a webhook, which a provider that does not leaves refused.
pub trait IMessageProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to the iMessage chat `to`: what the vendor answered,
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

    /// Whether the vendor signed `payload`, a webhook's raw body, as
    /// `signature` says: Python's
    /// `verify_signature(payload, signature)`.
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

/// A send a [`MockIMessageProvider`] recorded: Python's `sent` entries,
/// `{"event", "to"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct SentMessage {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
}

/// The public mock of the interface: Python's `MockIMessageProvider`,
/// whose name it goes by. It records each send ([`sent`](Self::sent)) and
/// accepts it under a fresh id. Its clones share what it recorded, so that
/// a test keeps one while a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockIMessageProvider {
    sent: Arc<Mutex<Vec<SentMessage>>>,
}

impl MockIMessageProvider {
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

impl IMessageProvider for MockIMessageProvider {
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
