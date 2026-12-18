//! What a transport channel hands the events it delivers to: Python's
//! `TransportChannel(provider=...)`, which takes any object with a `send`
//! and calls it with the channel's defaults as keywords.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use roomkit_core::model::{Metadata, ProviderResult, RoomEvent};
use serde_json::Value;

use crate::channel::{BoxFuture, ChannelError};
use crate::providers::buzz::BuzzRelayProvider;
use crate::providers::discord::DiscordProvider;
use crate::providers::email::{self, EmailProvider};
use crate::providers::http::HttpProvider;
use crate::providers::imessage::IMessageProvider;
use crate::providers::messenger::MessengerProvider;
use crate::providers::rcs::{self, RcsProvider};
use crate::providers::sms::{self, SmsProvider};
use crate::providers::teams::TeamsProvider;
use crate::providers::telegram::TelegramProvider;
use crate::providers::whatsapp::WhatsAppProvider;

/// The provider of a transport channel (RFC §6.7, Appendix A): a provider
/// of one kind's interface, which the channel hands each event it delivers,
/// with the recipient its binding holds and its defaults as the keywords of
/// the kind's send. Python's `provider` is any object with a
/// `send(event, to=..., **defaults)`; in Rust the handle is built from a
/// provider of a kind, which reads those keywords as its send's options.
/// Its clones share the provider.
#[derive(Clone)]
pub struct TransportProvider(Arc<dyn Sends>);

impl TransportProvider {
    /// An email provider (Appendix A.2): the keywords `from_` and `subject`
    /// are its send's [`SendOptions`](email::SendOptions), a `null` or
    /// absent one `None`.
    pub fn email(provider: impl EmailProvider) -> Self {
        Self(Arc::new(Email(provider)))
    }

    /// An SMS provider (Appendix A.1): the keyword `from_` is its send's
    /// [`SendOptions`](sms::SendOptions), a `null` or absent one `None`.
    pub fn sms(provider: impl SmsProvider) -> Self {
        Self(Arc::new(Sms(provider)))
    }

    /// An RCS provider (Appendix A.7): the keyword `fallback` is its send's
    /// [`SendOptions`](rcs::SendOptions), read as Python's provider reads
    /// it, `if fallback:`, and on when absent. The delivery's result is the
    /// [`ProviderResult`] part of what the provider answers, its
    /// `channel_used` and `fallback` read on the provider's own result
    /// (HITL ecd2e2ab).
    pub fn rcs(provider: impl RcsProvider) -> Self {
        Self(Arc::new(Rcs(provider)))
    }

    /// An iMessage provider (RFC Appendix A.19). The recipient is the chat ID.
    pub fn imessage(provider: impl IMessageProvider) -> Self {
        Self(Arc::new(IMessage(provider)))
    }

    /// A Messenger provider (Appendix A.5): its send takes no keyword, so
    /// any keyword fails the delivery, as Python's `TypeError` refuses it.
    pub fn messenger(provider: impl MessengerProvider) -> Self {
        Self(Arc::new(Messenger(provider)))
    }

    /// A Telegram provider (Appendix A.13): its send takes no keyword, so
    /// any keyword fails the delivery, as Python's `TypeError` refuses it.
    pub fn telegram(provider: impl TelegramProvider) -> Self {
        Self(Arc::new(Telegram(provider)))
    }

    /// A WhatsApp provider (Appendix A.3): its send takes no keyword, so
    /// any keyword fails the delivery, as Python's `TypeError` refuses it.
    pub fn whatsapp(provider: impl WhatsAppProvider) -> Self {
        Self(Arc::new(WhatsApp(provider)))
    }

    /// A Teams provider (Appendix A.6): its send takes no keyword, so any
    /// keyword fails the delivery, as Python's `TypeError` refuses it.
    pub fn teams(provider: impl TeamsProvider) -> Self {
        Self(Arc::new(Teams(provider)))
    }

    /// A webhook provider (RFC §6.3): its send takes no keyword, so any
    /// keyword fails the delivery, as Python's `TypeError` refuses it.
    pub fn http(provider: impl HttpProvider) -> Self {
        Self(Arc::new(Http(provider)))
    }

    /// A Discord provider: its send takes no keyword, so any keyword fails
    /// the delivery, as Python's `TypeError` refuses it.
    pub fn discord(provider: impl DiscordProvider) -> Self {
        Self(Arc::new(Discord(provider)))
    }

    /// A Buzz relay provider: its send takes no keyword, so any keyword
    /// fails the delivery, as Python's `TypeError` refuses it.
    pub fn buzz(provider: impl BuzzRelayProvider) -> Self {
        Self(Arc::new(Buzz(provider)))
    }

    /// The provider's name: Python's `provider.name`.
    #[must_use]
    pub fn name(&self) -> String {
        self.0.name()
    }

    /// Whether the provider changes a message by the platform's id, as its
    /// kind's interface says (RFC §6.6): its channel then declares edits
    /// and deletes.
    pub(crate) fn changes_by_provider_message_id(&self) -> bool {
        self.0.changes_by_provider_message_id()
    }

    /// Sends `event` to `to` with `keywords`, the channel's defaults as
    /// they are read for this delivery.
    pub(crate) fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        self.0.send(event, to, keywords)
    }

    /// Releases what the provider holds.
    pub(crate) fn close(&self) -> BoxFuture<'_, ()> {
        self.0.close()
    }
}

impl fmt::Debug for TransportProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TransportProvider")
            .field(&self.0.name())
            .finish()
    }
}

impl PartialEq for TransportProvider {
    /// The same provider: one handle and its clones.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// A provider of some kind, its send taking keywords.
trait Sends: Send + Sync {
    fn name(&self) -> String;

    /// A kind whose interface has no such member changes no message by the
    /// platform's id.
    fn changes_by_provider_message_id(&self) -> bool {
        false
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>>;

    fn close(&self) -> BoxFuture<'_, ()>;
}

/// An email provider behind the handle.
struct Email<P>(P);

impl<P: EmailProvider> Sends for Email<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            let options = email_options(self.0.name(), keywords)?;
            self.0.send(event, to, options).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// An SMS provider behind the handle.
struct Sms<P>(P);

impl<P: SmsProvider> Sends for Sms<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            let mut read = options_of(self.0.name(), keywords, &["from_"])?;
            let options = sms::SendOptions {
                from_: read.remove("from_").flatten(),
            };
            self.0.send(event, to, options).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// An RCS provider behind the handle.
struct Rcs<P>(P);

impl<P: RcsProvider> Sends for Rcs<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &["fallback"])?;
            // Absent, the send's own default; present, Python's truth of it.
            let fallback = keywords.get("fallback").is_none_or(python_truth);
            let options = rcs::SendOptions { fallback };
            let result = self.0.send(event, to, options).await?;
            Ok(ProviderResult::from(result))
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A webhook provider behind the handle.
struct Http<P>(P);

impl<P: HttpProvider> Sends for Http<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// An iMessage provider behind the handle.
struct IMessage<P>(P);

impl<P: IMessageProvider> Sends for IMessage<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A Messenger provider behind the handle.
struct Messenger<P>(P);

impl<P: MessengerProvider> Sends for Messenger<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A Teams provider behind the handle.
struct Teams<P>(P);

impl<P: TeamsProvider> Sends for Teams<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn changes_by_provider_message_id(&self) -> bool {
        self.0.changes_by_provider_message_id()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A Discord provider behind the handle.
struct Discord<P>(P);

impl<P: DiscordProvider> Sends for Discord<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A Buzz relay provider behind the handle.
struct Buzz<P>(P);

impl<P: BuzzRelayProvider> Sends for Buzz<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A Telegram provider behind the handle.
struct Telegram<P>(P);

impl<P: TelegramProvider> Sends for Telegram<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn changes_by_provider_message_id(&self) -> bool {
        self.0.changes_by_provider_message_id()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// A WhatsApp provider behind the handle.
struct WhatsApp<P>(P);

impl<P: WhatsAppProvider> Sends for WhatsApp<P> {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn changes_by_provider_message_id(&self) -> bool {
        self.0.changes_by_provider_message_id()
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        keywords: &'a Metadata,
    ) -> BoxFuture<'a, Result<ProviderResult, ChannelError>> {
        Box::pin(async move {
            options_of(self.0.name(), keywords, &[])?;
            self.0.send(event, to).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.0.close())
    }
}

/// Whether Python's `if value:` holds: not for `null`, `false`, zero, an
/// empty text, list or object.
fn python_truth(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(truth) => *truth,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(members) => !members.is_empty(),
    }
}

/// The options of an email send `keywords` name: `from_` and `subject`.
fn email_options(provider: &str, keywords: &Metadata) -> Result<email::SendOptions, ChannelError> {
    let mut read = options_of(provider, keywords, &["from_", "subject"])?;
    Ok(email::SendOptions {
        from_: read.remove("from_").flatten(),
        subject: read.remove("subject").flatten(),
    })
}

/// Each of `keywords` as an option of a send, by name, as Python's
/// `send(event, to=to, **kwargs)` takes them: a keyword `taken` does not
/// name refused as Python's `TypeError` refuses an unexpected one of the
/// provider `provider`'s send.
fn options_of<'k>(
    provider: &str,
    keywords: &'k Metadata,
    taken: &[&str],
) -> Result<BTreeMap<&'k str, Option<String>>, ChannelError> {
    let mut read = BTreeMap::new();
    for (name, value) in keywords {
        if !taken.contains(&name.as_str()) {
            let said = format!("{provider}.send() got an unexpected keyword argument '{name}'");
            let refused = crate::ClassedError::new("TypeError", Refused(said));
            return Err(Box::new(refused));
        }
        read.insert(name.as_str(), text_of(value));
    }
    Ok(read)
}

/// A keyword's value as a send's option, as Python's providers read it
/// with `value or ...`: `None` for `null`, `false`, zero, an empty list or
/// object, a text as it is, any other value as its JSON text.
fn text_of(value: &Value) -> Option<String> {
    match value {
        Value::Null | Value::Bool(false) => None,
        Value::Number(number) if number.as_f64() == Some(0.0) => None,
        Value::Array(items) if items.is_empty() => None,
        Value::Object(members) if members.is_empty() => None,
        Value::String(text) => Some(text.clone()),
        other @ (Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_)) => {
            Some(other.to_string())
        }
    }
}

/// The words of a refusal, as an error.
#[derive(Debug)]
struct Refused(String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}
