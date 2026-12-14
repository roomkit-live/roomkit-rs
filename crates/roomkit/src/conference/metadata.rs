//! Bound attributes at both ends of the credential round trip.
use super::ConferenceParticipant;
use crate::{RoomKitError, model::Metadata};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MAX_ATTRIBUTES: usize = 32;
const MAX_KEY_CHARS: usize = 128;
const MAX_VALUE_CHARS: usize = 1024;

fn fits(value: &Value) -> bool {
    // Python measures the serialized, ASCII-escaped JSON including quotes.
    let mut serialized = String::new();
    crate::tasks::json::json(&mut serialized, value, true);
    serialized.len() <= MAX_VALUE_CHARS
}

pub(super) fn validate(attributes: &BTreeMap<String, String>) -> Result<(), RoomKitError> {
    if attributes.len() > MAX_ATTRIBUTES {
        return Err(RoomKitError::Value(format!(
            "at most {MAX_ATTRIBUTES} conference attributes are allowed"
        )));
    }
    for (name, value) in attributes {
        if name.chars().count() > MAX_KEY_CHARS {
            return Err(RoomKitError::Value(format!(
                "conference attribute names cannot exceed {MAX_KEY_CHARS} characters"
            )));
        }
        if value.len() > MAX_VALUE_CHARS || !fits(&Value::String(value.clone())) {
            return Err(RoomKitError::Value(format!(
                "serialized conference attributes cannot exceed {MAX_VALUE_CHARS} characters each"
            )));
        }
    }
    Ok(())
}

fn bounded(attributes: Metadata) -> Metadata {
    attributes
        .into_iter()
        .filter(|(key, value)| key.chars().count() <= MAX_KEY_CHARS && fits(value))
        .take(MAX_ATTRIBUTES)
        .collect()
}

pub(super) fn merge(metadata: &mut Metadata, arrival: &ConferenceParticipant) {
    let previous = |name: &str| {
        metadata
            .get("conference")
            .and_then(|record| record.get(name))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    };
    let mut asserted = previous("asserted");
    let mut unasserted = previous("unasserted");
    let trusted = arrival.asserted_metadata.as_ref();
    for (name, value) in &arrival.metadata {
        if !trusted.is_some_and(|bag| bag.contains_key(name)) {
            asserted.shift_remove(name);
            unasserted.insert(name.clone(), value.clone());
        }
    }
    if let Some(bag) = trusted {
        asserted.extend(bag.clone());
    }
    unasserted.retain(|name, _| !asserted.contains_key(name));
    let asserted = bounded(asserted);
    let unasserted = bounded(unasserted);
    if asserted.is_empty() && unasserted.is_empty() {
        // An oversized replacement may still revoke the last assertion.
        if !arrival.metadata.is_empty() || trusted.is_some_and(|bag| !bag.is_empty()) {
            metadata.shift_remove("conference");
        }
    } else {
        metadata.insert(
            "conference".into(),
            json!({"asserted":asserted,"unasserted":unasserted}),
        );
    }
}
