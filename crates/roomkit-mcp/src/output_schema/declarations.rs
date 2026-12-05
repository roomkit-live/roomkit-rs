//! Where an MCP tool's output schema declares its resources and anchors
//! (RFC §21.2), as the reference implementation's `_mcp_schema_declarations`
//! finds them.
//!
//! An identifier (`$id`, `id` in Draft 4) or an anchor declares something
//! only where the dialect read writes subschemas, as `referencing` crawls a
//! schema. Elsewhere, engines resolve by rules of their own, and would check
//! a result apart. So a schema is invalid where:
//!
//! - a reference's JSON pointer reaches an object writing an identifier
//!   where the dialect writes no subschema: `referencing` ignores that
//!   identifier, jsonschema-rs resolves the object's references from it
//!   ([`reaches_outside`]);
//! - two subschemas of one resource declare one anchor name: each engine
//!   takes a declarer of its own ([`declared_twice`]).
//!
//! jsonschema-rs crawls a schema in more places than `referencing` (Draft
//! 4's `$defs`, `if`, `then` and `else`, 2019-09's `dependencies`): the copy
//! it is given declares nothing there ([`undeclared`]), so a lookup by an
//! identifier or an anchor finds what `referencing` finds, or nothing. A
//! subschema applied in place still resolves its references from the
//! identifier it writes there, as in Python: the copy names, for each, the
//! URI it names in the schema.

use std::collections::{HashMap, HashSet};

use jsonschema::Draft;
use serde_json::{Map, Value};

use super::DIALECTS;
use super::reach::Reach;
use super::subschemas::{Holding, Keywords};

/// The base URI a schema naming none is read at, its resources resolved
/// against it.
const BASE: &str = "json-schema:///";

/// What a step of a JSON pointer reaches.
#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    /// A subschema, where the dialect writes one.
    Schema,
    /// The array or object holding a keyword's subschemas.
    Holding,
    /// Anything else.
    Data,
}

/// A subschema written where its dialect writes one: the URI of the
/// resource it is written in, its dialect, and itself.
struct Declared<'s> {
    resource: String,
    dialect: Draft,
    contents: &'s Value,
}

/// Each subschema `schema`, read in `draft`, writes where its dialect
/// writes one, as `referencing`'s crawl finds them. The object values of
/// Draft 4-7 `dependencies` are all read, whatever the values beside them.
fn declarations(draft: Draft, schema: &Value) -> Vec<Declared<'_>> {
    let mut declared = Vec::new();
    let mut pending = vec![(BASE.to_owned(), draft, schema)];
    while let Some((resource, dialect, contents)) = pending.pop() {
        let Value::Object(members) = contents else {
            // A boolean declares nothing; anything else is no schema.
            continue;
        };
        let resource = match dialect.create_resource_ref(contents).id() {
            Some(identifier) => resolved(&resource, identifier),
            None => resource,
        };
        let mut written = Vec::new();
        Keywords::declaring(dialect).push_subschemas(members, &mut written);
        pending.extend(
            written
                .into_iter()
                .map(|each| (resource.clone(), detect(dialect, each), each)),
        );
        declared.push(Declared {
            resource,
            dialect,
            contents,
        });
    }
    declared
}

/// `identifier` resolved against the URI `base`; `base` where either is no
/// URI.
fn resolved(base: &str, identifier: &str) -> String {
    jsonschema::uri::from_str(base)
        .and_then(|base| jsonschema::uri::resolve_against(&base.borrow(), identifier))
        .map_or_else(|_| base.to_owned(), |uri| uri.as_str().to_owned())
}

/// The dialect `contents`, read in `dialect`, names by its `$schema`, as
/// `referencing` detects it: `dialect` where it names none it knows.
fn detect(dialect: Draft, contents: &Value) -> Draft {
    let Some(named) = contents.get("$schema").and_then(Value::as_str) else {
        return dialect;
    };
    let uri = named.strip_suffix('#').unwrap_or(named);
    DIALECTS
        .iter()
        .find(|(known, _)| *known == uri)
        .map_or(dialect, |(_, draft)| *draft)
}

/// The anchor names `contents` declares in `dialect`, as `referencing`
/// reads them: `$anchor`, `$dynamicAnchor` in 2020-12, or an identifier
/// that is a fragment alone before 2019-09.
fn anchors(dialect: Draft, contents: &Value) -> Vec<&str> {
    let named = |keyword: &str| contents.get(keyword).and_then(Value::as_str);
    let fragment = |keyword: &str| named(keyword).and_then(|id| id.strip_prefix('#'));
    let anchors = match dialect {
        Draft::Draft4 => [fragment("id"), None],
        Draft::Draft6 | Draft::Draft7 => [fragment("$id"), None],
        Draft::Draft201909 => [named("$anchor"), None],
        // 2020-12, and any dialect read as it.
        Draft::Draft202012 | Draft::Unknown | _ => [named("$anchor"), named("$dynamicAnchor")],
    };
    anchors.into_iter().flatten().collect()
}

/// An anchor name two subschemas of one resource of `schema`, read in
/// `draft`, declare, if any: `$anchor`, `$dynamicAnchor`, or an identifier
/// that is a fragment alone before 2019-09.
pub(super) fn declared_twice(draft: Draft, schema: &Value) -> Option<String> {
    let mut declarers: HashMap<(String, &str), *const Value> = HashMap::new();
    for declared in declarations(draft, schema) {
        let declarer = std::ptr::from_ref(declared.contents);
        for anchor in anchors(declared.dialect, declared.contents) {
            let first = declarers
                .entry((declared.resource.clone(), anchor))
                .or_insert(declarer);
            if *first != declarer {
                return Some(anchor.to_owned());
            }
        }
    }
    None
}

/// Whether a JSON pointer stepping from `start`, a subschema of a schema
/// read in `draft`, through `path`, each member with the name or index
/// reaching it, ends at an object writing an identifier where the dialect
/// writes no subschema. The objects crossed on the way do not count.
pub(super) fn reaches_outside(draft: Draft, start: &Value, path: &[(&str, &Value)]) -> bool {
    let (mut dialect, mut at, mut reached) = (detect(draft, start), At::Schema, start);
    for (segment, value) in path {
        at = step(at, Keywords::declaring(dialect).holding(segment), value);
        if at == At::Schema && value.is_object() {
            dialect = detect(dialect, value);
        }
        reached = value;
    }
    at != At::Schema && reached.is_object() && identified(dialect, reached)
}

/// Whether `contents`, read in `dialect`, writes an identifier.
fn identified(dialect: Draft, contents: &Value) -> bool {
    dialect.create_resource_ref(contents).id().is_some()
}

/// What a step from `at` reaches: `reached`, held by a keyword holding
/// subschemas as `holding` says, if it does, where `at` is a subschema.
fn step(at: At, holding: Option<Holding>, reached: &Value) -> At {
    let schema = if reached.is_object() || reached.is_boolean() {
        At::Schema
    } else {
        At::Data
    };
    match (at, holding) {
        (At::Data, _) | (At::Schema, None) => At::Data,
        (At::Schema, Some(Holding::Items | Holding::Values)) => At::Holding,
        (At::Schema, Some(Holding::Either)) if reached.is_array() => At::Holding,
        (At::Holding, _) | (At::Schema, Some(Holding::Value | Holding::Either)) => schema,
    }
}

/// `schema`, read in `draft` and indexed by `reach`, as jsonschema-rs is
/// given it: each object jsonschema-rs's crawl reads as a subschema where
/// `referencing`'s does not declares nothing there, its identifier and
/// anchors left out, and each `$ref` resolving from an identifier left out
/// names what it names in `schema` ([`rebased`]); `None` where none
/// declares anything.
pub(super) fn undeclared(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<Value> {
    let mut copy = stripped(draft, schema, reach)?;
    for (pointer, named) in rebased(draft, &copy, reach) {
        if let Some(members) = copy.pointer_mut(&pointer).and_then(Value::as_object_mut) {
            members.insert("$ref".to_owned(), Value::String(named));
        }
    }
    Some(copy)
}

/// Each `$ref` of a subschema `reach` reads that names another URI in
/// `copy`, read in `draft`, by the JSON pointer of the subschema, and the
/// URI it names in the schema `reach` holds. Both engines compile a
/// subschema from the base URI its identifier gives, wherever it sits: a
/// reference there resolves against the identifier `copy` leaves out.
fn rebased(draft: Draft, copy: &Value, reach: &Reach<'_>) -> Vec<(String, String)> {
    let left_out = Reach::of(draft, copy);
    reach
        .subschemas(&Keywords::of(draft))
        .into_iter()
        .filter_map(|node| {
            let named = reach.named(node, "$ref")?;
            (left_out.named(node, "$ref") != Some(named))
                .then(|| (reach.pointer(node), named.to_owned()))
        })
        .collect()
}

/// `schema`, read in `draft` and indexed by `reach`, each object
/// jsonschema-rs's crawl reads as a subschema where `referencing`'s does
/// not, without its identifier and anchors; `None` where none declares
/// anything.
fn stripped(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<Value> {
    let declared: HashSet<*const Value> = declarations(draft, schema)
        .iter()
        .map(|declared| std::ptr::from_ref(declared.contents))
        .collect();
    let mut copy: Option<Value> = None;
    let mut pending = vec![(draft, schema)];
    while let Some((dialect, contents)) = pending.pop() {
        pending.extend(crawled(dialect, contents).map(|each| (dialect.detect(each), each)));
        let (Value::Object(members), false) =
            (contents, declared.contains(&std::ptr::from_ref(contents)))
        else {
            continue;
        };
        let written = registering(dialect, members);
        let pointer = reach.node_of(contents).map(|node| reach.pointer(node));
        if let (false, Some(pointer)) = (written.is_empty(), pointer) {
            let copied = copy.get_or_insert_with(|| schema.clone());
            if let Some(members) = copied.pointer_mut(&pointer).and_then(Value::as_object_mut) {
                for member in written {
                    members.shift_remove(member);
                }
            }
        }
    }
    copy
}

/// The subschemas jsonschema-rs's crawl reads in `contents`, read in
/// `dialect`: its `subresources_of`, and the objects of 2019-09's
/// `dependencies`, which the crawl reads too.
fn crawled(dialect: Draft, contents: &Value) -> impl Iterator<Item = &Value> {
    let dependencies = contents
        .get("dependencies")
        .and_then(Value::as_object)
        .filter(|_| dialect == Draft::Draft201909)
        .into_iter()
        .flat_map(Map::values)
        .filter(|each| each.is_object());
    dialect.subresources_of(contents).chain(dependencies)
}

/// The members of `members` by which jsonschema-rs's crawl, reading them
/// in `dialect`, declares a resource or an anchor.
fn registering(dialect: Draft, members: &Map<String, Value>) -> Vec<&'static str> {
    let anchors: &[&'static str] = match dialect {
        Draft::Draft4 | Draft::Draft6 | Draft::Draft7 => &[],
        Draft::Draft201909 => &["$anchor"],
        Draft::Draft202012 | Draft::Unknown | _ => &["$anchor", "$dynamicAnchor"],
    };
    std::iter::once(dialect.id_keyword())
        .chain(anchors.iter().copied())
        .filter(|member| members.get(*member).is_some_and(Value::is_string))
        .collect()
}
