//! Store and realtime failures cross as bounded records, never
//! reconstructed driver objects: the error the store or the backend met, as
//! Python's `error_record` gives the exception it propagates, its own sources
//! its causes, and its variant (`Store`, `Realtime`) among its attributes,
//! which a Rust receiver alone reads to rebuild the kit's failure (RMK-2552,
//! HITL bdb03ba5). The kit envelope an earlier version sent, that error its
//! first cause, is still read.

use std::error::Error;
use std::fmt;

use roomkit_core::model::ErrorRecord;

use serde_json::Value;

use super::{
    CAUSES_KEPT, CHANNEL_ERROR, ClassedError, KIT_ERROR, RoomKitError, VARIANT, WireError,
    from_record,
};

#[derive(Debug)]
struct Cause {
    record: ErrorRecord,
    next: Option<Box<Self>>,
}

impl fmt::Display for Cause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.record.message)
    }
}

impl Error for Cause {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.next.as_deref().map(|next| -> &dyn Error { next })
    }
}

/// `error` alone as a record: its sources are walked apart, a record the
/// core kept among them (RMK-2552).
fn record(error: &(dyn Error + 'static)) -> ErrorRecord {
    if let Some(cause) = error.downcast_ref::<Cause>() {
        return cause.record.clone();
    }
    if let Some(record) = crate::error::stored_record(error) {
        return ErrorRecord {
            causes: Vec::new(),
            ..record.clone()
        };
    }
    let classed = error.downcast_ref::<ClassedError>();
    ErrorRecord {
        attributes: Box::new(
            classed
                .map(ClassedError::attributes)
                .cloned()
                .unwrap_or_default(),
        ),
        ..ErrorRecord::new(
            classed.map_or(CHANNEL_ERROR, ClassedError::class),
            error.to_string(),
        )
    }
}

/// `error`, the one a store or a realtime backend met, as it crosses: its
/// class, its words and its attributes, its own sources its causes, and
/// `variant` among its attributes.
pub(super) fn crossed(error: &(dyn Error + 'static), variant: &str) -> WireError {
    let mut crossed = from_record(&record(error));
    crossed.causes = causes(error.source());
    crossed
        .attributes
        .insert(VARIANT.to_owned(), Value::from(variant));
    crossed
}

/// The variant of a crossed error that is the one a store or a realtime
/// backend met ([`crossed`]): `Store` or `Realtime`, on a record that is no
/// kit envelope.
pub(super) fn met_variant(error: &WireError) -> Option<&str> {
    if matches!(
        error.kind.as_str(),
        KIT_ERROR | "roomkit.core.exceptions:RoomKitError"
    ) {
        return None;
    }
    match error.attributes.get(VARIANT).and_then(Value::as_str) {
        Some(variant @ ("Store" | "Realtime")) => Some(variant),
        _ => None,
    }
}

/// The kit's failure a crossed error a store or a realtime backend met
/// stands for, whatever its kind: the error, then its causes, as the chain
/// of its sources.
pub(super) fn rebuild_met(error: &WireError) -> Option<RoomKitError> {
    let variant = met_variant(error)?;
    let mut record = super::to_record(error);
    record.causes = Vec::new();
    let met = Cause {
        record,
        next: rebuild_cause(error),
    };
    Some(if variant == "Store" {
        RoomKitError::Store(crate::store::StoreFailure::new(met))
    } else {
        realtime(met)
    })
}

/// `first` and the errors it comes from, nearest first, as records.
fn causes(first: Option<&(dyn Error + 'static)>) -> Vec<WireError> {
    let mut causes = Vec::new();
    let mut next = first;
    while let Some(error) = next {
        if causes.len() == CAUSES_KEPT {
            break;
        }
        causes.push(from_record(&record(error)));
        next = error.source();
    }
    causes
}

fn rebuild_cause(error: &WireError) -> Option<Box<Cause>> {
    let mut next = None;
    for cause in error.causes.iter().take(CAUSES_KEPT).rev() {
        next = Some(Box::new(Cause {
            record: super::to_record(cause),
            next,
        }));
    }
    // An old or incomplete record has no driver's cause to reconstruct.
    // Keep the codec's ordinary RemoteTurn fallback instead of inventing one.
    next
}

pub(super) fn rebuild(error: &WireError) -> Option<RoomKitError> {
    Some(RoomKitError::Store(crate::store::StoreFailure::new(
        *rebuild_cause(error)?,
    )))
}

pub(super) fn rebuild_realtime(error: &WireError) -> Option<RoomKitError> {
    Some(realtime(*rebuild_cause(error)?))
}

/// A realtime failure whose backend met `cause`, under its class.
fn realtime(cause: Cause) -> RoomKitError {
    let kind = cause.record.error_type.clone();
    let attributes = (*cause.record.attributes).clone();
    let cause = ClassedError::new(kind, cause).with_attributes(attributes);
    RoomKitError::Realtime(crate::RealtimeFailure::new(cause))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turns::error::{kit_error, one, rebuild_kit_error};
    use serde_json::json;

    /// A crossed error's kind, its words and its causes' kinds and words.
    fn shape(crossed: &WireError) -> (String, String, Vec<(String, String)>) {
        let causes = crossed
            .causes
            .iter()
            .map(|cause| (cause.kind.clone(), cause.message.clone()))
            .collect();
        (crossed.kind.clone(), crossed.message.clone(), causes)
    }

    /// RMK-2552 (HITL bdb03ba5, A): a realtime failure crosses as the error
    /// its backend met, as Python's `error_record` gives the exception it
    /// propagates: its class, its words and its attributes, its own sources
    /// its causes, with the variant only a Rust receiver reads, which
    /// rebuilds the realtime failure. It crossed in a kit envelope, that
    /// error its first cause.
    #[test]
    fn a_realtime_failure_crosses_as_the_error_its_backend_met() {
        let cause = Cause {
            record: ErrorRecord::new("ConnectionError", "realtime down"),
            next: Some(Box::new(Cause {
                record: ErrorRecord::new("OSError", "transport unavailable"),
                next: None,
            })),
        };
        let error = ClassedError::new("ConnectionError", cause)
            .with_attributes(json!({"retryable": true}).as_object().unwrap().clone());
        let original = RoomKitError::Realtime(crate::RealtimeFailure::new(error));
        let crossed = kit_error(&original);
        assert_eq!(
            (shape(&crossed), crossed.attributes.clone()),
            (
                (
                    "ConnectionError".to_owned(),
                    "realtime down".to_owned(),
                    vec![("OSError".to_owned(), "transport unavailable".to_owned())]
                ),
                json!({"retryable": true, "variant": "Realtime"})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        );
        let rebuilt = rebuild_kit_error(&crossed);
        assert!(matches!(rebuilt, RoomKitError::Realtime(_)));
        assert_eq!(rebuilt.to_string(), "realtime down");
        assert_eq!(rebuilt.class_name(), "ConnectionError");
        assert_eq!(rebuilt.source().unwrap().to_string(), "realtime down");
        assert_eq!(
            rebuilt.source().unwrap().source().unwrap().to_string(),
            "transport unavailable"
        );
        assert_eq!(kit_error(&rebuilt), crossed);
    }

    /// RMK-2552 (HITL bdb03ba5, A): a store failure crosses as the error the
    /// store met, its class, its words and its attributes, its own sources
    /// its causes, with the variant only a Rust receiver reads, which
    /// rebuilds the store failure; a core record of it keeps no variant. It
    /// crossed in a kit envelope, that error its first cause.
    #[test]
    fn a_store_failure_crosses_as_the_error_the_store_met() {
        let cause = ClassedError::new("OSError", std::io::Error::other("disk unavailable"))
            .with_attributes(json!({"errno": 28}).as_object().unwrap().clone());
        let original = RoomKitError::Store(crate::store::StoreFailure::new(cause));
        let crossed = kit_error(&original);
        assert_eq!(
            (shape(&crossed), crossed.attributes.clone()),
            (
                ("OSError".to_owned(), "disk unavailable".to_owned(), vec![]),
                json!({"errno": 28, "variant": "Store"})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        );
        let rebuilt = rebuild_kit_error(&crossed);
        assert!(matches!(rebuilt, RoomKitError::Store(_)));
        assert_eq!(rebuilt.to_string(), "disk unavailable");
        assert_eq!(rebuilt.source().unwrap().to_string(), "disk unavailable");
        assert_eq!(kit_error(&rebuilt), crossed);
        assert_eq!(
            *crate::turns::to_record(&crossed).attributes,
            json!({"errno": 28}).as_object().unwrap().clone()
        );
    }

    /// The error a store met, its own cause behind it.
    #[derive(Debug, thiserror::Error)]
    #[error("pool timed out")]
    struct Met(#[source] std::io::Error);

    /// RMK-2552: a store failure the core recorded crosses as one met
    /// directly does, the error the store met in its own words and that
    /// error's own cause its cause.
    #[test]
    fn a_recorded_store_failure_crosses_its_causes_apart() {
        let met = || Met(std::io::Error::other("connection refused"));
        let words = |error: RoomKitError| -> (String, Vec<String>) {
            let crossed = kit_error(&error);
            let causes = crossed
                .causes
                .iter()
                .map(|cause| cause.message.clone())
                .collect();
            (crossed.message, causes)
        };
        let recorded = RoomKitError::from(roomkit_core::ops::InboundError::Store(
            crate::StoreError::unavailable(met()).to_record(),
        ));
        let direct = RoomKitError::from(crate::StoreError::unavailable(met()));
        let expected = (
            "pool timed out".to_owned(),
            vec!["connection refused".to_owned()],
        );
        assert_eq!(
            [words(recorded), words(direct)],
            [expected.clone(), expected]
        );
    }

    #[test]
    fn a_store_record_without_a_cause_uses_the_existing_fallback() {
        let mut crossed = one("RoomKitError", "the store failed".into());
        crossed.attributes.insert("variant".into(), json!("Store"));
        assert!(
            matches!(rebuild_kit_error(&crossed), RoomKitError::RemoteTurn { message, .. } if message == "the store failed")
        );
    }

    #[test]
    fn store_cause_reconstruction_and_reencoding_keep_the_existing_bound() {
        let mut crossed = one("RoomKitError", "the store failed".into());
        crossed.attributes.insert("variant".into(), json!("Store"));
        crossed.causes = (0..CAUSES_KEPT + 5)
            .map(|index| one("OSError", format!("cause {index}")))
            .collect();
        let rebuilt = rebuild_kit_error(&crossed);
        assert!(matches!(rebuilt, RoomKitError::Store(_)));
        // An earlier version's envelope crosses again as the error it held.
        let again = kit_error(&rebuilt);
        assert_eq!(
            (again.kind.as_str(), again.message.as_str()),
            ("OSError", "cause 0")
        );
        assert_eq!(again.causes, crossed.causes[1..CAUSES_KEPT]);
        let mut count = 0;
        let mut cause = rebuilt.source();
        while let Some(next) = cause {
            count += 1;
            cause = next.source();
        }
        assert_eq!(count, CAUSES_KEPT);
    }
}
