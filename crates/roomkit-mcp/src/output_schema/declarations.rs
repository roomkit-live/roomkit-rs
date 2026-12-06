//! Where an MCP tool's output schema declares its resources and anchors
//! (RFC §21.2), as the reference implementation's `_mcp_schema_declarations`
//! finds them.
//!
//! An identifier (`$id`, `id` in Draft 4) or an anchor declares something
//! only where the dialect read writes subschemas, as `referencing` crawls a
//! schema. Elsewhere, engines resolve by rules of their own, and would check
//! a result apart. So a schema is invalid where:
//!
//! - a subschema written where the dialect writes none, which a reference's
//!   JSON pointer reaches or which one it reaches applies, writes an
//!   identifier: `referencing` does not hold it, while each engine
//!   resolves references from it, and jsonschema-rs, which crawls more
//!   places than `referencing`, holds it ([`applied_outside`]);
//! - two subschemas of one resource declare one anchor name: each engine
//!   takes a declarer of its own ([`declared_twice`]).
//!
//! jsonschema-rs crawls a schema in more places than `referencing` (Draft
//! 4's `$defs`, `if`, `then` and `else`, 2019-09's `dependencies`): the copy
//! it is given declares nothing there ([`undeclared`]), so a lookup by an
//! identifier or an anchor finds what `referencing` finds, or nothing.

use std::collections::{HashMap, HashSet};

use jsonschema::Draft;
use serde_json::{Map, Value};

use super::DIALECTS;
use super::reach::{Reach, Reached};
use super::subschemas::Keywords;
use super::urljoin::urljoin;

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
/// A resource is at the URI the reference implementation gives it: its
/// identifier joined by [`urljoin`] to the URI of the resource holding it,
/// from the root's identifier, or from no URI.
fn declarations(draft: Draft, schema: &Value) -> Vec<Declared<'_>> {
    let mut declared = Vec::new();
    let base = draft
        .create_resource_ref(schema)
        .id()
        .unwrap_or_default()
        .to_owned();
    let mut pending = vec![(base, draft, schema)];
    while let Some((resource, dialect, contents)) = pending.pop() {
        let Value::Object(members) = contents else {
            // A boolean declares nothing; anything else is no schema.
            continue;
        };
        let resource = match dialect.create_resource_ref(contents).id() {
            Some(identifier) => urljoin(&resource, identifier),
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

/// The reference, as written, leading to a subschema `schema`, read in
/// `draft`, applies to a result that is written where its dialect writes
/// none and writes an identifier, if any: the subschemas the dialect applies
/// are walked from the root and through the references, as `reach` resolves
/// them, each read in the dialect its `$schema` switches to, a 2019-09
/// `$recursiveRef` other than `#` leading to its resource's root as `#` too.
/// A subschema one applies is led to by the reference leading to that one. A
/// reference naming nothing ends the walk, as it ends the reference
/// implementation's: the engine says so as it builds.
pub(super) fn applied_outside(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<String> {
    let declared = declared(draft, schema);
    let (references, applying) = (Keywords::of(draft).references, Keywords::declaring(draft));
    let alone = matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7);
    let mut read = HashSet::new();
    let mut pending = vec![(0_usize, draft, "")];
    while let Some((node, dialect, via)) = pending.pop() {
        let Some(contents @ Value::Object(members)) = reach.value(node) else {
            continue;
        };
        if !read.insert(node) {
            continue;
        }
        let dialect = detect(dialect, contents);
        if !declared.contains(&std::ptr::from_ref(contents)) && identified(dialect, contents) {
            return Some(via.to_owned());
        }
        for keyword in references {
            let Some(reference) = members.get(*keyword).and_then(Value::as_str) else {
                continue;
            };
            match reach.reference(node, keyword) {
                Some(Reached::Node(target)) => pending.push((target, dialect, reference)),
                Some(Reached::Nothing) => return None,
                _ => {}
            }
            if *keyword == "$recursiveRef" && !matches!(reference, "#" | "") {
                // The engine applies its resource's root in its place.
                if let Some(Reached::Node(root)) = reach.resource_root(node) {
                    pending.push((root, dialect, "#"));
                }
            }
        }
        if alone && members.contains_key("$ref") {
            // Its siblings are not read in these dialects.
            continue;
        }
        let mut applied = Vec::new();
        applying.push_applied(members, &mut applied);
        let children = applied.into_iter().filter_map(|each| reach.node_of(each));
        pending.extend(children.map(|child| (child, dialect, via)));
    }
    None
}

/// Whether `contents`, read in `dialect`, writes an identifier.
fn identified(dialect: Draft, contents: &Value) -> bool {
    dialect.create_resource_ref(contents).id().is_some()
}

/// `schema`, read in `draft` and indexed by `reach`, as jsonschema-rs is
/// given it: each object jsonschema-rs's crawl reads as a subschema where
/// `referencing`'s does not declares nothing there, its identifier and
/// anchors left out; `None` where none declares anything.
pub(super) fn undeclared(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<Value> {
    let declared = declared(draft, schema);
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

/// The objects `schema`, read in `draft`, writes where their dialect writes
/// subschemas, as `referencing`'s crawl finds them ([`declarations`]); any
/// other object it holds is outside the subschemas.
fn declared(draft: Draft, schema: &Value) -> HashSet<*const Value> {
    declarations(draft, schema)
        .iter()
        .map(|declared| std::ptr::from_ref(declared.contents))
        .collect()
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
