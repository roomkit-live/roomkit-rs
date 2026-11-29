//! The email provider interface (RFC Appendix A.2): Python's
//! `roomkit.providers.email`, its `EmailProvider` and its public mock.
//!
//! A provider sends a room's event to a recipient, from a sender and under
//! a subject when the channel names them, and answers with the
//! [`ProviderResult`] of its vendor (RFC §5.13). The email channel
//! ([`email_channel`](crate::email_channel)) hands it each event it
//! delivers, through a [`TransportProvider`](crate::TransportProvider).
//! The vendors' providers live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use roomkit_core::model::{InboundMessage, Metadata, ProviderResult, RoomEvent};

use crate::channel::ChannelError;

/// The keywords of [`EmailProvider::send`]: Python's `from_=None` and
/// `subject=None`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SendOptions {
    /// The sender: the provider's own when `None` or empty, as Python's
    /// providers read `from_ or ...`.
    pub from_: Option<String>,
    /// The subject: an empty one when `None`.
    pub subject: Option<String>,
}

/// An email provider (RFC Appendix A.2): Python's `EmailProvider`. Its
/// [`send`](Self::send) delivers an event; its
/// [`parse_inbound`](Self::parse_inbound) reads a vendor's payload of an
/// email received, which a provider that receives none leaves refused.
pub trait EmailProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// Sends `event` to `to`, from and under what `options` name: what the
    /// vendor answered, a refusal among them, as a [`ProviderResult`].
    ///
    /// # Errors
    ///
    /// What the provider raised in place of a result, as Python's `send`
    /// may raise.
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        options: SendOptions,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a;

    /// The message a vendor's payload of an email received says: Python's
    /// `parse_inbound(payload)`.
    ///
    /// # Errors
    ///
    /// By default the provider reads no payload, as Python's base class
    /// raises `NotImplementedError`.
    fn parse_inbound(
        &self,
        payload: Metadata,
    ) -> impl Future<Output = Result<InboundMessage, ChannelError>> + Send {
        drop(payload);
        ready(Err(ChannelError::from(format!(
            "{} reads no inbound email",
            self.name()
        ))))
    }

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockEmailProvider`] recorded: Python's `sent` entries, `{"event",
/// "to", "from", "subject"}`, a sender or a subject the channel passed none
/// for written as the empty string.
#[derive(Clone, Debug, PartialEq)]
pub struct SentEmail {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
    /// The sender, empty when none was passed.
    pub from: String,
    /// The subject, empty when none was passed.
    pub subject: String,
}

/// The public mock of the interface: Python's `MockEmailProvider`. It
/// records each send ([`sent`](Self::sent)) and accepts it under a fresh
/// id. Its clones share what it recorded, so that a test keeps one while
/// a channel holds the other.
#[derive(Clone, Debug, Default)]
pub struct MockEmailProvider {
    sent: Arc<Mutex<Vec<SentEmail>>>,
}

impl MockEmailProvider {
    /// A mock that recorded nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every send recorded, in order: Python's `sent`.
    #[must_use]
    pub fn sent(&self) -> Vec<SentEmail> {
        self.sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl EmailProvider for MockEmailProvider {
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        options: SendOptions,
    ) -> impl Future<Output = Result<ProviderResult, ChannelError>> + Send + 'a {
        let sent = SentEmail {
            event: event.clone(),
            to: to.to_owned(),
            from: options.from_.unwrap_or_default(),
            subject: options.subject.unwrap_or_default(),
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
