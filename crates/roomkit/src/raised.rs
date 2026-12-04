//! What an error a channel raised declares, read through what holds it, as
//! the Python implementation reads it off the exception itself (RFC §5.13,
//! §13.2): what Python raises bare, Rust may hold in another error. A
//! realtime failure holds its cause (`RoomKitError::Realtime`), an error
//! raised across the turn backend its record (`RoomKitError::RemoteTurn`),
//! what a channel, the room's lock, the router or the identity resolver
//! raised its record (`RoomKitError::Channel`, `Lock`, `Router`,
//! `Identity`), which Python propagates as itself, and a [`ClassedError`]
//! the error it classes, whose declarations it inherits as Python's
//! subclass inherits its base's (RMK-2489, RMK-2496).
//! A record carries what its error declared, and inherits what the class
//! Python's codec rebuilds it as declares.

use std::error::Error;

use roomkit_core::model::ProviderResult;
use serde_json::Value;

use crate::ClassedError;
use crate::error::RoomKitError;
use crate::turns::RemoteTurnDetails;

/// The attribute an error declares the code of its delivery's failure by.
pub(crate) const CODE: &str = "code";

/// The attribute an error declares whether it may be retried by.
pub(crate) const RETRYABLE: &str = "retryable";

/// The attribute a missing recipient names the key its binding lacks by.
const RECIPIENT_KEY: &str = "recipient_key";

/// Python's `KitClosedError`, the one class of RoomKit's that declares a
/// `code` and a `retryable` of its own, which its subclasses inherit.
const KIT_CLOSED_CLASS: &str = "roomkit.core.exceptions:KitClosedError";

/// Python's `NoRecipientError`, whose instances its failure log reads as a
/// refusal before any send.
const NO_RECIPIENT_CLASS: &str = "roomkit.core.exceptions:NoRecipientError";

/// The attribute `name` (`code` or `retryable`) of the error a channel
/// raised, as Python reads it off the exception: a kit error's own, a
/// provider's refusal or a missing recipient's among them (§10.2 step
/// 3d); the one a [`ClassedError`] carries among its attributes, an
/// integrator's or a provider's own error class's (RMK-2461); a realtime
/// failure's cause's; a turn's record's ([`remote_attribute`]); the record
/// a channel's, the room lock's, the router's or the identity resolver's
/// failure holds. A [`ClassedError`] that carries none says what the
/// error it classes says.
/// `None` when the error says nothing.
pub(crate) fn attribute(error: &(dyn Error + 'static), name: &str) -> Option<Value> {
    if let Some(kit_error) = error.downcast_ref::<RoomKitError>() {
        if let RoomKitError::Realtime(failure) = kit_error {
            return attribute(&**failure, name);
        }
        if let RoomKitError::RemoteTurn {
            kind,
            bases,
            detail,
            ..
        } = kit_error
        {
            return remote_attribute(kind, bases, detail.as_deref(), name);
        }
        if let RoomKitError::Lock(record)
        | RoomKitError::Router(record)
        | RoomKitError::Identity(record)
        | RoomKitError::Channel { error: record, .. } = kit_error
        {
            return record.attributes.get(name).cloned();
        }
        return kit_attribute(kit_error, name);
    }
    let classed = error.downcast_ref::<ClassedError>()?;
    match classed.attributes().get(name) {
        Some(said) => Some(said.clone()),
        None => attribute(classed.error(), name),
    }
}

/// The attribute `name` a kit error's Python class declares.
fn kit_attribute(error: &RoomKitError, name: &str) -> Option<Value> {
    match name {
        CODE => error.code().map(Value::from),
        RETRYABLE => error.retryable().map(Value::Bool),
        _ => None,
    }
}

/// The attribute `name` of an error raised across the turn backend as the
/// class `kind`, deriving from `bases`: what its record carries, else what
/// the class Python's codec rebuilds it as too declares, as Python's
/// `RemoteTurnError` inherits it. Of RoomKit's classes, only
/// `KitClosedError` declares one.
fn remote_attribute(
    kind: &str,
    bases: &[String],
    detail: Option<&RemoteTurnDetails>,
    name: &str,
) -> Option<Value> {
    if let Some(said) = detail.and_then(|detail| detail.record().attributes.get(name)) {
        return Some(said.clone());
    }
    if nearest_rebuilt(kind, bases)? == KIT_CLOSED_CLASS {
        return kit_attribute(&RoomKitError::KitClosed, name);
    }
    None
}

/// The class Python's codec rebuilds an error raised across the turn
/// backend as, besides `RemoteTurnError`: the nearest of its class `kind`
/// and the classes it derives from, `bases`, that is RoomKit's or a
/// builtin (Python's `_remote` over `_rebuilt`).
fn nearest_rebuilt<'a>(kind: &'a str, bases: &'a [String]) -> Option<&'a str> {
    std::iter::once(kind)
        .chain(bases.iter().map(String::as_str))
        .find(|class| {
            let module = class.split_once(':').map_or("", |(module, _)| module);
            matches!(module.split('.').next(), Some("roomkit" | "builtins"))
        })
}

/// The key the binding lacks when the error a channel raised is a missing
/// recipient, through what holds it, as Python's failure log reads any
/// instance of `NoRecipientError` (RMK-2496): the kit's own, under the
/// integrator's class, a realtime failure's cause, or a record from across
/// the turn backend that Python rebuilds as one, which names its key.
pub(crate) fn missing_recipient(error: &(dyn Error + 'static)) -> Option<String> {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return missing_recipient(classed.error());
    }
    let kit_error = error.downcast_ref::<RoomKitError>()?;
    if let RoomKitError::Realtime(failure) = kit_error {
        return missing_recipient(&**failure);
    }
    if let RoomKitError::NoRecipient { recipient_key, .. } = kit_error {
        return Some(recipient_key.clone());
    }
    let RoomKitError::RemoteTurn {
        kind,
        bases,
        detail: Some(detail),
        ..
    } = kit_error
    else {
        return None;
    };
    if nearest_rebuilt(kind, bases)? != NO_RECIPIENT_CLASS {
        return None;
    }
    let key = detail.record().attributes.get(RECIPIENT_KEY)?;
    key.as_str().map(str::to_owned)
}

/// The provider's refusal the error a channel raised carries, as Python
/// reads its `provider_result`: a kit error's own, a provider's refusal or
/// a missing recipient's; a realtime failure's cause's; the error a
/// [`ClassedError`] classes. A record from across the turn backend carries
/// none, as JSON does not carry it.
pub(crate) fn provider_result<'a>(error: &'a (dyn Error + 'static)) -> Option<&'a ProviderResult> {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return provider_result(classed.error());
    }
    let kit_error = error.downcast_ref::<RoomKitError>()?;
    if let RoomKitError::Realtime(failure) = kit_error {
        return provider_result(&**failure);
    }
    kit_error.provider_result()
}
