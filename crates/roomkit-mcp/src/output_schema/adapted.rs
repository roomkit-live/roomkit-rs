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
//!   Since 2019-09 a reference's siblings apply with it: the wrapper joins
//!   the subschema's `allOf`, the reference leaving it, so that it stays in
//!   its resource, whose dynamic scope a `$dynamicRef` or `$recursiveRef`
//!   reads. Draft 4 to 7 read no sibling of `$ref`, nor a dynamic scope:
//!   the `$ref` is pointed at its wrapper, held in a member of the root the
//!   reading's secret names, the subschema otherwise kept as written, so
//!   that a pointer to one of its siblings names it still.
//! - An empty reference names the resource holding it, as `#` does; the
//!   engine compiles none, so that a result is never checked against it.
//!   An empty `$ref`, or 2020-12 `$dynamicRef`, is given as `#`.
//! - Python's reading holds a root without `$id`, or with one naming no URI
//!   (`""`, `"#"`), at no URI, so that its resource is never in a dynamic
//!   scope, where the engine holds it at `json-schema:///`, in every dynamic
//!   scope: such a root's 2019-09 `$recursiveAnchor: true` is dropped, and
//!   its resource's 2020-12 `$dynamicAnchor`s become `$anchor`s, which a
//!   reference names as before and no dynamic reference lands on. A
//!   subschema writing both keeps its `$anchor`, and a reference of the
//!   resource naming the other by `#` names that one.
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
/// subschemas the reading reads, `root` the URI the engine holds the schema
/// at, `secret` names the member no result has.
pub(super) fn adapted(
    draft: Draft,
    schema: &Value,
    subschemas: &[String],
    cycles: &[Site],
    root: Option<&str>,
    secret: &str,
) -> Option<Value> {
    let (hidden, named): (_, &[&str]) = match draft {
        Draft::Draft201909 => (Some("$recursiveRef"), &["$ref"]),
        Draft::Draft202012 => (Some("$dynamicRef"), &["$ref", "$dynamicRef"]),
        // Draft 4 to 7, and a dialect the reading never names.
        Draft::Draft4 | Draft::Draft6 | Draft::Draft7 | _ => (None, &["$ref"]),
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
        changed |= named_by_fragment(subschema, named);
        if let Some(keyword) = hidden {
            changed |= hidden_reference(subschema, keyword, secret);
        }
    }
    if unnamed(schema) {
        changed |= match draft {
            Draft::Draft201909 => unanchored(&mut adapted),
            Draft::Draft202012 => plain_anchors(&mut adapted, schema, subschemas),
            // A dialect without dynamic references.
            Draft::Draft4 | Draft::Draft6 | Draft::Draft7 | _ => false,
        };
    }
    changed |= wrapped(&mut adapted, draft, cycles, root, secret);
    changed.then_some(adapted)
}

/// Whether `schema` is an object at no URI: it names no resource of its
/// own.
fn unnamed(schema: &Value) -> bool {
    schema.is_object() && !names_a_resource(schema)
}

/// Whether `subschema` names a resource of its own: an `$id` left non-empty
/// once its trailing `#`s are dropped, as Python and the engine drop them.
/// What is left of `""` or `"#"` resolves to the URI of the resource
/// holding it (Python's `id or ""` at the root).
fn names_a_resource(subschema: &Value) -> bool {
    subschema
        .get("$id")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.trim_end_matches('#').is_empty())
}

/// Makes each of the `keywords` of `subschema` that is an empty reference
/// `#`, which names the same schema; whether it did.
fn named_by_fragment(subschema: &mut Map<String, Value>, keywords: &[&str]) -> bool {
    let mut changed = false;
    for keyword in keywords {
        if let Some(Value::String(reference)) = subschema.get_mut(*keyword)
            && reference.is_empty()
        {
            reference.push('#');
            changed = true;
        }
    }
    changed
}

/// Drops the root's `$recursiveAnchor` from `adapted` when it is `true`:
/// the meta-schema refuses any other value. Whether it did.
fn unanchored(adapted: &mut Value) -> bool {
    let Some(root) = adapted.as_object_mut() else {
        return false;
    };
    if root.get("$recursiveAnchor") != Some(&Value::Bool(true)) {
        return false;
    }
    root.shift_remove("$recursiveAnchor").is_some()
}

/// Makes each `$dynamicAnchor` of the subschemas at `subschemas` in the
/// resource of `schema`'s root an `$anchor`, in `adapted`; where the
/// subschema writes an `$anchor` already, drops it, each reference of the
/// resource naming it by `#` naming that `$anchor` from then on. Whether it
/// changed one. A name that is no string is left to the meta-schema.
fn plain_anchors(adapted: &mut Value, schema: &Value, subschemas: &[String]) -> bool {
    let mut changed = false;
    let mut renamed = Vec::new();
    for pointer in subschemas {
        let anchored = schema.pointer(pointer).is_some_and(|subschema| {
            subschema
                .get("$dynamicAnchor")
                .is_some_and(Value::is_string)
        });
        if !anchored || !in_the_root_resource(schema, pointer) {
            continue;
        }
        let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        let plain = match subschema.get("$anchor") {
            None => None,
            Some(Value::String(plain)) => Some(plain.clone()),
            // Left to the meta-schema, which refuses it.
            Some(_) => continue,
        };
        let Some(Value::String(dynamic)) = subschema.shift_remove("$dynamicAnchor") else {
            continue;
        };
        match plain {
            None => {
                subschema.insert("$anchor".to_owned(), Value::String(dynamic));
            }
            Some(plain) if plain != dynamic => {
                renamed.push((format!("#{dynamic}"), format!("#{plain}")));
            }
            Some(_) => {}
        }
        changed = true;
    }
    renamed_references(adapted, schema, subschemas, &renamed);
    changed
}

/// Makes each reference of the subschemas at `subschemas` in the resource
/// of `schema`'s root that names one of `renamed`'s first name name its
/// second, in `adapted`.
fn renamed_references(
    adapted: &mut Value,
    schema: &Value,
    subschemas: &[String],
    renamed: &[(String, String)],
) {
    if renamed.is_empty() {
        return;
    }
    for pointer in subschemas {
        let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        for keyword in ["$ref", "$dynamicRef"] {
            let Some(Value::String(reference)) = subschema.get_mut(keyword) else {
                continue;
            };
            let Some((_, plain)) = renamed.iter().find(|(named, _)| named == reference) else {
                continue;
            };
            if in_the_root_resource(schema, pointer) {
                plain.clone_into(reference);
            }
        }
    }
}

/// Whether the member of `schema` at `pointer` is in the root's resource:
/// no object on the way to it, itself included, names one of its own
/// ([`names_a_resource`]).
fn in_the_root_resource(schema: &Value, pointer: &str) -> bool {
    let mut at = schema;
    for segment in pointer.split('/').skip(1) {
        let segment = segment.replace("~1", "/").replace("~0", "~");
        let next = match at {
            Value::Object(members) => members.get(&segment),
            Value::Array(items) => segment
                .parse::<usize>()
                .ok()
                .and_then(|index| items.get(index)),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => None,
        };
        let Some(next) = next else {
            return false;
        };
        if names_a_resource(next) {
            return false;
        }
        at = next;
    }
    true
}

/// A reference of a cycle at one place of a result ([`cycle`]): the JSON
/// pointer of the subschema writing it, its keyword, the URI it names,
/// resolved against the subschema's base URI.
pub(super) struct Site {
    pub(super) pointer: String,
    pub(super) keyword: &'static str,
    pub(super) named: String,
}

/// Wraps each reference of `cycles` in its markers, the site its index;
/// whether it wrapped one. In Draft 4 to 7 each wrapper is held in the
/// member of the root `secret` names, at its index there, which the
/// reference names from then on, by `root`, the URI the engine holds the
/// schema at; since 2019-09, it joins the subschema's `allOf`.
fn wrapped(
    adapted: &mut Value,
    draft: Draft,
    cycles: &[Site],
    root: Option<&str>,
    secret: &str,
) -> bool {
    let legacy = matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7);
    let holder = root.filter(|_| adapted.is_object());
    let mut held = Vec::new();
    let mut changed = false;
    for (site, cycle) in cycles.iter().enumerate() {
        let Some(subschema) = adapted
            .pointer_mut(&cycle.pointer)
            .and_then(Value::as_object_mut)
        else {
            continue;
        };
        let Some(reference) = subschema
            .get(cycle.keyword)
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        if legacy {
            let Some(root) = holder else {
                continue;
            };
            let at = format!("{root}#/{secret}/{}", held.len());
            held.push(cycle::wrapper(cycle.keyword, &cycle.named, site, secret));
            subschema.insert(cycle.keyword.to_owned(), Value::String(at));
            changed = true;
            continue;
        }
        let Value::Array(all) = subschema
            .entry("allOf")
            .or_insert_with(|| Value::Array(Vec::new()))
        else {
            // Any other value is no schema: the meta-schema refuses it.
            continue;
        };
        all.push(cycle::wrapper(cycle.keyword, &reference, site, secret));
        subschema.shift_remove(cycle.keyword);
        changed = true;
    }
    if let (false, Some(members)) = (held.is_empty(), adapted.as_object_mut()) {
        members.insert(secret.to_owned(), Value::Array(held));
    }
    changed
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
