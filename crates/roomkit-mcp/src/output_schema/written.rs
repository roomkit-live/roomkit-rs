//! What an output schema's subschemas write that no reading accepts,
//! wherever they are, a definition nothing references included (RFC §21.2,
//! RK-21.2-062): Draft 3 named, a reference that is no URI reference, a
//! reference to the Draft 3 meta-schema. The engine refuses some of these
//! only where it compiles or crawls; this walk reads every subschema the
//! dialect knows, as the reference implementation's `_subschemas` does.

use jsonschema::Draft;
use serde_json::{Map, Value};

use super::subschemas::Keywords;
use super::{is_draft_3, shown};

/// Checks every subschema `schema` writes, in `draft`.
///
/// # Errors
///
/// Why the schema is invalid: the first subschema naming Draft 3, writing
/// a reference that is no URI reference, or one to the Draft 3
/// meta-schema.
pub(super) fn check(draft: Draft, schema: &Value) -> Result<(), String> {
    let keywords = Keywords::of(draft);
    let mut pending = vec![schema];
    while let Some(contents) = pending.pop() {
        let Some(subschema) = contents.as_object() else {
            continue;
        };
        check_one(subschema, keywords.references)?;
        keywords.push_subschemas(subschema, &mut pending);
    }
    Ok(())
}

/// What one subschema writes, its references being `references`.
fn check_one(subschema: &Map<String, Value>, references: &[&str]) -> Result<(), String> {
    if let Some(dialect) = subschema.get("$schema").and_then(Value::as_str)
        && is_draft_3(dialect)
    {
        return Err(format!(
            "JSON Schema Draft 3 is not read ({})",
            shown(dialect)
        ));
    }
    for keyword in references {
        let Some(reference) = subschema.get(*keyword).and_then(Value::as_str) else {
            continue;
        };
        if !is_uri_reference(reference) {
            return Err(format!(
                "a reference is no URI reference ({})",
                shown(reference)
            ));
        }
        let document = reference.split('#').next().unwrap_or_default();
        if is_draft_3(document) {
            return Err(format!(
                "JSON Schema Draft 3 is not read ({})",
                shown(reference)
            ));
        }
    }
    Ok(())
}

/// Whether `reference` is a URI reference (RFC 3986).
fn is_uri_reference(reference: &str) -> bool {
    jsonschema::uri::from_str(reference).is_ok()
}
