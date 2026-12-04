//! An output schema as the engine is given it where the engine reads a
//! keyword otherwise than the rule (RFC §21.2, RK-21.2-062): a copy, the
//! schema the server listed kept as written. It is changed in each
//! subschema the reading reads: those the dialect writes and those its
//! references reach ([`super::reach`]).
//!
//! - An `if` without `then` or `else` is applied to a result: a document
//!   not held it reaches fails that result, a reference in it whose fragment
//!   names nothing fails the schema. The engine compiles no such `if`; it is
//!   given `then: true`, which every result keeps.
//! - A reference of a cycle at one place of the result is wrapped in
//!   markers that fail the result whose check goes round it ([`cycle`]).
//! - A 2019-09 `$recursiveRef` other than `#` names a schema, which the rule
//!   resolves, where the engine reads it as `#`, the only value 2019-09
//!   defines; and the engine's registry retrieves no document a 2020-12
//!   `$dynamicRef` names, so that one naming a document not held fails the
//!   schema, reached or not. What either names is also referenced as a
//!   dependent schema of a member no result has (named by the reading's
//!   secret), which the engine resolves when it builds and never applies.

use jsonschema::Draft;
use serde_json::{Map, Value, json};

use super::cycle;

/// `schema`, read in `draft`, as the engine is given it, or `None` when the
/// engine reads it as written; `subschemas` are the JSON pointers of the
/// subschemas the reading reads, `secret` names the member no result has.
pub(super) fn adapted(
    draft: Draft,
    schema: &Value,
    subschemas: &[String],
    cycles: &[Site],
    secret: &str,
) -> Option<Value> {
    let hidden = match draft {
        Draft::Draft201909 => Some("$recursiveRef"),
        Draft::Draft202012 => Some("$dynamicRef"),
        // Draft 4 to 7, and a dialect the reading never names.
        Draft::Draft4 | Draft::Draft6 | Draft::Draft7 | _ => None,
    };
    // `if` is no keyword before Draft 7.
    let reads_if = !matches!(draft, Draft::Draft4 | Draft::Draft6);
    let mut adapted = schema.clone();
    let mut changed = false;
    for pointer in subschemas {
        let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        if reads_if {
            changed |= applied_if(subschema);
        }
        if let Some(keyword) = hidden {
            changed |= hidden_reference(subschema, keyword, secret);
        }
    }
    for site in cycles {
        if let Some(subschema) = adapted
            .pointer_mut(&site.pointer)
            .and_then(Value::as_object_mut)
        {
            changed |= cycle::wrap(subschema, site.keyword, site.target, draft, secret);
        }
    }
    changed.then_some(adapted)
}

/// A reference of a cycle at one place of a result ([`cycle`]): the JSON
/// pointer of the subschema writing it, its keyword, the schema's member it
/// reaches.
pub(super) struct Site {
    pub(super) pointer: String,
    pub(super) keyword: &'static str,
    pub(super) target: usize,
}

/// Gives an `if` without `then` or `else` a `then` every result keeps;
/// whether it did.
fn applied_if(subschema: &mut Map<String, Value>) -> bool {
    let alone = subschema.contains_key("if")
        && !subschema.contains_key("then")
        && !subschema.contains_key("else");
    if alone {
        subschema.insert("then".to_owned(), Value::Bool(true));
    }
    alone
}

/// References what `keyword` names where the engine resolves it and never
/// applies it, when the engine would not: a `$recursiveRef` other than
/// `#`, a `$dynamicRef` naming a document; whether it did.
fn hidden_reference(subschema: &mut Map<String, Value>, keyword: &str, secret: &str) -> bool {
    let Some(reference) = subschema
        .get(keyword)
        .and_then(Value::as_str)
        .filter(|reference| match keyword {
            "$recursiveRef" => *reference != "#",
            _ => !reference.starts_with('#'),
        })
        .map(str::to_owned)
    else {
        return false;
    };
    let dependents = subschema
        .entry("dependentSchemas")
        .or_insert_with(|| Value::Object(Map::new()));
    // Any other value is no schema: the meta-schema refuses it.
    let Value::Object(dependents) = dependents else {
        return false;
    };
    dependents.insert(secret.to_owned(), json!({ "$ref": reference }));
    true
}
