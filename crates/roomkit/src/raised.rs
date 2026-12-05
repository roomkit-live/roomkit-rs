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
//! Python's codec rebuilds it as declares. The kit writes the record of
//! what its parts raised with [`record`], carrying what a delivery reads
//! off the error (RMK-2500).

use std::error::Error;

use roomkit_core::model::{ErrorRecord, Metadata, ProviderResult};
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

/// The attribute a provider's error names its provider by.
pub(crate) const PROVIDER: &str = "provider";

/// The attribute a provider's error carries the HTTP status it met in.
pub(crate) const STATUS_CODE: &str = "status_code";

/// The attribute a record the kit writes keeps the provider's answer an
/// error carries under, Python's `ProviderDeliveryError.provider_result`.
const PROVIDER_RESULT: &str = "provider_result";

/// The attributes a delivery reads off the error a channel raised.
const DECLARED: [&str; 4] = [CODE, RETRYABLE, PROVIDER, STATUS_CODE];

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
        if let Some(record) = held(kit_error) {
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
/// and the classes it derives from, `bases`, that Python loads among
/// RoomKit's or its builtins, a class this side knows Python has, in the
/// module Python defines it in (Python's `_remote` over `_rebuilt`). An
/// `ExceptionGroup`, which Python refuses as an ancestor, is none of them.
pub(crate) fn nearest_rebuilt<'a>(kind: &'a str, bases: &'a [String]) -> Option<&'a str> {
    std::iter::once(kind)
        .chain(bases.iter().map(String::as_str))
        .find(|class| {
            class.split_once(':').is_some_and(|(module, name)| {
                crate::turns::wire::native_class(name, None)
                    .is_some_and(|(native, _)| native == module)
            })
        })
}

/// The record a kit error holds of what a channel, the room's lock, the
/// router or the identity resolver raised, which Python propagates as
/// itself.
pub(crate) fn held(error: &RoomKitError) -> Option<&ErrorRecord> {
    if let RoomKitError::Lock(record)
    | RoomKitError::Router(record)
    | RoomKitError::Identity(record)
    | RoomKitError::Channel { error: record, .. } = error
    {
        return Some(record);
    }
    None
}

/// The record of `error`, which a channel's parse or room callback (its
/// attach, its binding's update), the router, the identity resolver or the
/// room's lock manager raised, as the kit's error holds it where Python
/// propagates the error itself (RMK-2500): of the class it is raised as,
/// the integrator's a [`ClassedError`] names or a kit error's Python class,
/// else `unclassed`; of its [`message`]; carrying what a delivery reads off
/// it, the `code`, `retryable`, `provider` and `status_code` it declares,
/// the key a missing recipient lacks, and the provider's answer it carries,
/// as JSON; its causes the sources of the error whose words it reads, as
/// Python's `error_record` keeps the `__cause__` chain (RMK-2552). The
/// record an error holds is its own.
pub(crate) fn record(error: &(dyn Error + 'static), unclassed: &str) -> ErrorRecord {
    let kit_error = error.downcast_ref::<RoomKitError>();
    if let Some(record) = kit_error.and_then(held) {
        return record.clone();
    }
    let class = match (error.downcast_ref::<ClassedError>(), kit_error) {
        (Some(classed), _) => classed.record_class().to_owned(),
        (None, Some(kit_error)) => kit_error.class_name(),
        (None, None) => unclassed.to_owned(),
    };
    let mut attributes = Metadata::new();
    for name in DECLARED {
        if let Some(said) = attribute(error, name) {
            attributes.insert(name.to_owned(), said);
        }
    }
    if let Some(key) = missing_recipient(error) {
        attributes.insert(RECIPIENT_KEY.to_owned(), Value::from(key));
    }
    if let Some(answer) =
        provider_result(error).and_then(|answer| serde_json::to_value(answer).ok())
    {
        attributes.insert(PROVIDER_RESULT.to_owned(), answer);
    }
    ErrorRecord {
        attributes: Box::new(attributes),
        causes: crate::turns::cause_records(said(error)),
        ..ErrorRecord::new(class, message(error))
    }
}

/// The error whose words a record of `error` reads ([`message`]): through
/// a [`ClassedError`], a realtime failure and a store's, the error each
/// holds. Its sources are the record's causes, which so never repeat its
/// words.
fn said<'a>(error: &'a (dyn Error + 'static)) -> &'a (dyn Error + 'static) {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return said(classed.error());
    }
    match error.downcast_ref::<RoomKitError>() {
        Some(RoomKitError::Realtime(failure)) => said(&**failure),
        Some(RoomKitError::Store(failure)) => said(&**failure),
        _ => error,
    }
}

/// The message of the error a channel raised, as Python's `str()` reads
/// the error itself (RMK-2500): a held record's, never the words of the
/// kit error holding it; through a [`ClassedError`] and a realtime
/// failure, the error each holds.
pub(crate) fn message(error: &(dyn Error + 'static)) -> String {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return message(classed.error());
    }
    match error.downcast_ref::<RoomKitError>() {
        Some(RoomKitError::Realtime(failure)) => message(&**failure),
        Some(kit_error) => {
            held(kit_error).map_or_else(|| error.to_string(), |record| record.message.clone())
        }
        None => error.to_string(),
    }
}

/// The key the binding lacks when the error a channel raised is a missing
/// recipient, through what holds it, as Python's failure log reads any
/// instance of `NoRecipientError` (RMK-2496): the kit's own, under the
/// integrator's class, a realtime failure's cause, a record from across
/// the turn backend that Python rebuilds as one, which names its key, or
/// the record [`record`] wrote of what a part of the kit raised, which
/// names it for a missing recipient only (RMK-2500).
pub(crate) fn missing_recipient(error: &(dyn Error + 'static)) -> Option<String> {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return missing_recipient(classed.error());
    }
    let kit_error = error.downcast_ref::<RoomKitError>()?;
    if let RoomKitError::Realtime(failure) = kit_error {
        return missing_recipient(&**failure);
    }
    if let Some(record) = held(kit_error) {
        let key = record.attributes.get(RECIPIENT_KEY)?;
        return key.as_str().map(str::to_owned);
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
/// [`ClassedError`] classes; the one the record [`record`] wrote of what a
/// part of the kit raised keeps (RMK-2500). A record from across the turn
/// backend carries none, as JSON does not carry it.
pub(crate) fn provider_result(error: &(dyn Error + 'static)) -> Option<ProviderResult> {
    if let Some(classed) = error.downcast_ref::<ClassedError>() {
        return provider_result(classed.error());
    }
    let kit_error = error.downcast_ref::<RoomKitError>()?;
    if let RoomKitError::Realtime(failure) = kit_error {
        return provider_result(&**failure);
    }
    if let Some(record) = held(kit_error) {
        let answer = record.attributes.get(PROVIDER_RESULT)?;
        return serde_json::from_value(answer.clone()).ok();
    }
    kit_error.provider_result().cloned()
}
