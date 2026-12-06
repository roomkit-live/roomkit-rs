//! What an output schema's subschemas write that no reading accepts,
//! wherever they are, a definition nothing references included, and
//! wherever its references reach (RFC §21.2, RK-21.2-062): Draft 3 named, a
//! reference that is no URI reference, a reference to the Draft 3
//! meta-schema, an identifier or a reference its base cannot resolve. The
//! engine refuses some of these only where it compiles or crawls; this
//! reads every subschema the dialect writes, as the reference
//! implementation's `_subschemas` does, and those its references reach,
//! as its reading does ([`super::reach`]).

use jsonschema::{Draft, Uri};
use serde_json::{Map, Value};

use super::reach::DEFAULT_BASE;
use super::subschemas::Keywords;
use super::{is_draft_3, shown};

/// Checks `subschemas`, whose references are the dialect's `references`.
///
/// # Errors
///
/// Why the schema is invalid: the first subschema naming Draft 3, writing
/// a reference that is no URI reference, or one to the Draft 3
/// meta-schema.
pub(super) fn check<'a>(
    subschemas: impl IntoIterator<Item = &'a Map<String, Value>>,
    references: &[&str],
) -> Result<(), String> {
    for subschema in subschemas {
        check_one(subschema, references)?;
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

/// Checks that each identifier and each reference of the subschemas
/// `schema`, read in `draft`, writes resolves against the base URI of the
/// resource writing it, as the engine resolves it: a base with a scheme,
/// no authority and a path that does not start with a slash (a URN, a
/// mailto URI) resolves no relative reference but an empty one or a
/// fragment.
///
/// # Errors
///
/// Why the schema is invalid: the first identifier or reference written
/// so, in the words the reference implementation gives.
pub(super) fn check_resolvable(
    draft: Draft,
    schema: &Value,
    keywords: &Keywords,
) -> Result<(), String> {
    let root = draft.create_resource_ref(schema);
    let identifier = root.id().unwrap_or(DEFAULT_BASE);
    let Ok(base) = jsonschema::uri::from_str(identifier) else {
        return Err(format!(
            "a reference is no URI reference ({})",
            shown(identifier)
        ));
    };
    let mut pending = vec![(schema, base)];
    while let Some((value, base)) = pending.pop() {
        let Some(subschema) = value.as_object() else {
            continue;
        };
        let base = match draft.create_resource_ref(value).id() {
            Some(identifier) if !std::ptr::eq(value, schema) => resolved(&base, identifier)?,
            _ => base,
        };
        for keyword in keywords.references {
            if let Some(reference) = subschema.get(*keyword).and_then(Value::as_str) {
                resolved(&base, reference)?;
            }
        }
        let mut written = Vec::new();
        keywords.push_subschemas(subschema, &mut written);
        pending.extend(written.into_iter().rev().map(|each| (each, base.clone())));
    }
    Ok(())
}

/// `reference` resolved against `base`, as the engine resolves it.
fn resolved(base: &Uri<String>, reference: &str) -> Result<Uri<String>, String> {
    jsonschema::uri::resolve_against(&base.borrow(), reference).map_err(|_| {
        if is_uri_reference(reference) {
            format!(
                "a URI reference cannot be resolved against its base ({})",
                shown(reference)
            )
        } else {
            format!("a reference is no URI reference ({})", shown(reference))
        }
    })
}
