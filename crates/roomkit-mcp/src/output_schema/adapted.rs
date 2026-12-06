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
//!   schema, reached or not. What either names is also referenced as the
//!   subschema of a property no result has (named by the reading's
//!   secret), which the engine resolves and compiles when it builds and
//!   never applies; `unevaluatedProperties` and `unevaluatedItems` do not
//!   reach it, as they would a dependent schema.
//!
//! The copy also makes a check spend its steps where the engine would
//! otherwise work without reading the result ([`budget`]), keywords that
//! never fail, so that a result keeps them as it keeps the schema:
//! - a subschema that applies others to the same value is given
//!   `maxProperties` of the largest count, unless it writes one: the engine
//!   reads the value, a step, before it applies them;
//! - one whose `anyOf` or `oneOf` holds branches is given, last in its
//!   `allOf`, a meter of a step for each, which the engine runs before
//!   those branches, whatever they hold;
//! - a Draft 4 to 7 `$ref` naming a subschema that is nothing but a `$ref`
//!   names the end of that chain, which reads the same: the engine applies
//!   no sibling of a `$ref` there, and would walk the chain without reading
//!   the result.
//!
//! Nothing is inserted before an entry of an array: every JSON pointer of
//! the schema names in the copy what it names in the schema.

use jsonschema::Draft;
use serde_json::{Map, Value, json};

use super::{budget, cycle};

/// The keywords by which a subschema applies others to the same value.
const IN_PLACE: [&str; 12] = [
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "if",
    "then",
    "else",
    "$ref",
    "$dynamicRef",
    "$recursiveRef",
    "dependentSchemas",
    "dependencies",
];

/// What the copy changes, beside what the dialect reads otherwise than the
/// rule, by the JSON pointers of the schema.
pub(super) struct Changes<'a> {
    /// The subschemas the reading reads.
    pub(super) subschemas: &'a [String],
    /// The subschemas a check spends its steps in: those the reading reads,
    /// with every dialect's keywords where the schema names one below its
    /// root.
    pub(super) metered: &'a [String],
    /// Each Draft 4 to 7 `$ref` that names a chain of them, and the URI of
    /// its end.
    pub(super) chains: &'a [(String, String)],
    /// Each reference of a cycle at one place of a result.
    pub(super) cycles: &'a [Site],
}

/// `schema`, read in `draft`, as the engine is given it, or `None` when the
/// engine reads it as written; `changes` says where, `root` the URI the
/// engine holds the schema at, `secret` names the member no result has.
pub(super) fn adapted(
    draft: Draft,
    schema: &Value,
    changes: &Changes<'_>,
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
    let mut edited = false;
    let subschemas = changes.subschemas;
    for pointer in subschemas {
        let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        if reads_if {
            edited |= applied_if(subschema);
        }
        edited |= named_by_fragment(subschema, named);
        if let Some(keyword) = hidden {
            edited |= hidden_reference(subschema, keyword, secret);
        }
    }
    if unnamed(schema) {
        edited |= match draft {
            Draft::Draft201909 => unanchored(&mut adapted),
            Draft::Draft202012 => plain_anchors(&mut adapted, schema, subschemas),
            // A dialect without dynamic references.
            Draft::Draft4 | Draft::Draft6 | Draft::Draft7 | _ => false,
        };
    }
    for (pointer, end) in changes.chains {
        if let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) {
            subschema.insert("$ref".to_owned(), Value::String(end.clone()));
            edited = true;
        }
    }
    for pointer in changes.metered {
        if let Some(subschema) = adapted.pointer_mut(pointer).and_then(Value::as_object_mut) {
            edited |= metered(subschema, secret);
        }
    }
    edited |= wrapped(&mut adapted, draft, changes.cycles, root, secret);
    edited.then_some(adapted)
}

/// Makes a check spend its steps in `subschema` before the engine applies
/// the subschemas it holds to the same value; whether it changed it.
fn metered(subschema: &mut Map<String, Value>, secret: &str) -> bool {
    let mut changed = false;
    let in_place = IN_PLACE
        .iter()
        .any(|keyword| subschema.contains_key(*keyword));
    if in_place && !subschema.contains_key(budget::READ_FIRST.0) {
        subschema.insert(budget::READ_FIRST.0.to_owned(), json!(budget::READ_FIRST.1));
        changed = true;
    }
    let branches: usize = ["anyOf", "oneOf"]
        .iter()
        .filter_map(|keyword| subschema.get(*keyword).and_then(Value::as_array))
        .map(Vec::len)
        .sum();
    if branches == 0 {
        return changed;
    }
    let meter = json!({ budget::METER: [secret, branches] });
    match subschema.get_mut("allOf") {
        None => {
            subschema.insert("allOf".to_owned(), Value::Array(vec![meter]));
        }
        Some(Value::Array(all)) if !all.is_empty() => all.push(meter),
        // Any other value is no schema: the meta-schema refuses it.
        Some(_) => return changed,
    }
    true
}

/// `schema`, a subschema the copy changed, as the schema wrote it: without
/// what [`metered`] added, as an error that shows it shows it.
pub(super) fn unmetered(schema: &Value) -> Value {
    match schema {
        Value::Object(members) => {
            let mut members: Map<String, Value> = members
                .iter()
                .filter(|(key, value)| {
                    !(key.as_str() == budget::READ_FIRST.0
                        && value.as_u64() == Some(budget::READ_FIRST.1))
                })
                .map(|(key, value)| (key.clone(), unmetered(value)))
                .collect();
            if let Some(Value::Array(all)) = members.get_mut("allOf") {
                all.retain(|entry| entry.get(budget::METER).is_none());
                if all.is_empty() {
                    members.shift_remove("allOf");
                }
            }
            Value::Object(members)
        }
        Value::Array(items) => Value::Array(items.iter().map(unmetered).collect()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => schema.clone(),
    }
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
    let properties = subschema
        .entry("properties")
        .or_insert_with(|| Value::Object(Map::new()));
    // Any other value is no schema: the meta-schema refuses it.
    let Value::Object(properties) = properties else {
        return false;
    };
    properties.insert(secret.to_owned(), json!({ "$ref": reference }));
    true
}
