//! An output schema as the engine is given it where the engine reads a
//! keyword otherwise than the rule (RFC §21.2, RK-21.2-062): a copy, the
//! schema the server listed kept as written.
//!
//! - An `if` without `then` or `else` is applied to a result: a document
//!   not held it reaches fails that result, a reference in it whose fragment
//!   names nothing fails the schema. The engine compiles no such `if`; it is
//!   given `then: true`, which every result keeps.
//! - A 2019-09 `$recursiveRef` other than `#` names a schema, which the rule
//!   resolves, where the engine reads it as `#`, the only value 2019-09
//!   defines: what it names is also referenced as a dependent schema of a
//!   member no result has (named by the reading's secret), which the engine
//!   compiles and never applies.

use jsonschema::Draft;
use serde_json::{Map, Value, json};

use super::subschemas::Keywords;

/// `schema`, read in `draft`, as the engine is given it, or `None` when the
/// engine reads it as written; `secret` names the member no result has.
pub(super) fn adapted(draft: Draft, schema: &Value, secret: &str) -> Option<Value> {
    if matches!(draft, Draft::Draft4 | Draft::Draft6) {
        // Neither `if` nor `$recursiveRef` is a keyword there.
        return None;
    }
    let keywords = Keywords::of(draft);
    let mut adapted = schema.clone();
    let mut changed = false;
    let mut pending = vec![&mut adapted];
    while let Some(contents) = pending.pop() {
        let Some(subschema) = contents.as_object_mut() else {
            continue;
        };
        changed |= applied_if(subschema);
        if draft == Draft::Draft201909 {
            changed |= resolved_recursive_reference(subschema, secret);
        }
        keywords.push_subschemas_mut(subschema, &mut pending);
    }
    changed.then_some(adapted)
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

/// References what a `$recursiveRef` other than `#` names, where the engine
/// compiles it and never applies it; whether it did.
fn resolved_recursive_reference(subschema: &mut Map<String, Value>, secret: &str) -> bool {
    let Some(reference) = subschema
        .get("$recursiveRef")
        .and_then(Value::as_str)
        .filter(|reference| *reference != "#")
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
