//! What a transport channel hands the events it delivers to: Python's
//! `TransportChannel(provider=...)`, which takes any object with a `send`
//! and calls it with the channel's defaults as keywords.

use std::fmt;
use std::sync::Arc;

use roomkit_core::model::{Metadata, ProviderResult, RoomEvent};
use serde_json::Value;

use crate::channel::{BoxFuture, ChannelError};
use crate::providers::email::{EmailProvider, SendOptions};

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
    /// are its send's [`SendOptions`], a `null` or absent one `None`.
    pub fn email(provider: impl EmailProvider) -> Self {
        Self(Arc::new(Email(provider)))
    }

    /// The provider's name: Python's `provider.name`.
    #[must_use]
    pub fn name(&self) -> String {
        self.0.name()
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

/// The options of an email send `keywords` name, as Python's
/// `send(event, to=to, **kwargs)` takes them: `from_` and `subject`, any
/// other keyword refused as Python's `TypeError` refuses an unexpected one
/// of the provider `provider`'s send.
fn email_options(provider: &str, keywords: &Metadata) -> Result<SendOptions, ChannelError> {
    let mut options = SendOptions::default();
    for (name, value) in keywords {
        let text = text_of(value);
        match name.as_str() {
            "from_" => options.from_ = text,
            "subject" => options.subject = text,
            other => {
                let said =
                    format!("{provider}.send() got an unexpected keyword argument '{other}'");
                let refused = crate::ClassedError::new("TypeError", Refused(said));
                return Err(Box::new(refused));
            }
        }
    }
    Ok(options)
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
