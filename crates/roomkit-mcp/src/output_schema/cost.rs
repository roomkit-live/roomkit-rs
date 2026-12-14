//! What reading an output schema costs (RFC §21.2, RMK-2336): the
//! reference implementation's `_mcp_schema_cost` and `_mcp_schema_graph`,
//! rule for rule, so that both refuse the same schemas with the same bound.
//!
//! A subschema writing `unevaluatedProperties` or `unevaluatedItems`
//! gathers what the subschemas it reaches in place evaluated: the engine
//! builds, for each, a tree of them, path by path, before anything is
//! checked. Nested ones that each reach the next twice make it exponential.
//! So, as a schema is read, a count:
//!
//! - each subschema writing `unevaluatedProperties`, and each writing
//!   `unevaluatedItems`, counts the subschemas it reaches in place, path by
//!   path: itself, then those of `allOf`, `anyOf` and `oneOf`, `if`, `then`
//!   and `else` (both, beside an `if`), every entry of `dependentSchemas`,
//!   and the target of a reference; a dynamic reference (`$dynamicRef` with
//!   an anchor's name, `$recursiveRef`) the costliest of its target and the
//!   subschemas declaring that anchor (as `$dynamicAnchor`, or
//!   `$recursiveAnchor: true`) where some dialect writes subschemas, or
//!   under `$defs`, `definitions` and `contentSchema`, not under a keyword
//!   no dialect knows. A boolean, or a document other than the schema,
//!   counts one; `not` is not followed, nor `dependencies`;
//! - the subschemas read are the objects the root applies, in its dialect,
//!   and those the references reach or a dynamic reference may land on: not
//!   a definition, `contentSchema`, or a `then` or `else` without `if`; a
//!   `$ref`'s siblings are read in every dialect;
//! - a schema holding any object below its root with a member named
//!   `$schema`, data included, is read whole with every dialect's keywords;
//! - the engine compiles a reference's target once for each dynamic scope
//!   reaching it, and each way the schema names it: the reading walks the
//!   schema as the engine compiles it ([`recompiles`]), and each compile of
//!   a subschema beyond its first adds what the subschema holds weighs
//!   (one, its boolean subschemas, one per [`PER_VALUE`] other values, a
//!   string or a name counting one more per [`PER_CHARACTERS`] characters) and
//!   what its gatherings count; each compile, the first too, adds what
//!   building its locations weighs ([`located`]); each compile of a
//!   meta-schema a reference reaches adds its dialect's weight, the first
//!   too.
//!
//! The schema is too costly to check when that count passes [`BASE`] plus
//! [`PER`] for each subschema read, or when a subschema writing either
//! keyword reaches a cycle in place; or when what one gathering applies
//! again at one value passes [`AGAIN`] plus as much ([`again`]). Each
//! gathering is counted once, the landings of one anchor once for every
//! reference to it; the walk stops past the bound, and counts its own work
//! on dynamic anchors.

mod again;

use std::collections::{HashMap, HashSet};

use jsonschema::Draft;
use serde_json::{Map, Value};

use self::again::{AGAIN, applied_again};
use super::depth::Components;
use super::reach::{Reach, Reached};
use super::walk::{Anchors, Compiled, RECURSIVE, Reference, Step, Subschema, met, recompiles};

/// What any reading may count.
pub(super) const BASE: u64 = 10_000;

/// What each subschema read adds to either bound.
pub(super) const PER: u64 = 10;

/// How many values written outside its subschemas weigh as much as
/// compiling a subschema: the engine compiles eight names of a `required`,
/// or values of an `enum`, in about the time it compiles a subschema; a
/// boolean subschema, in about that time too.
const PER_VALUE: u64 = 8;

/// How many characters of a string, or of a member's name, weigh as much as
/// one more value: the engine copies them at each compile, about 1 KB in the
/// time of a subschema's compile.
const PER_CHARACTERS: u64 = 128;

/// How many characters of a subschema's locations weigh as much as
/// compiling it.
const PER_LOCATED: u64 = PER_VALUE * PER_CHARACTERS;

/// The keywords that gather what was evaluated.
const GATHERING: [&str; 2] = ["unevaluatedProperties", "unevaluatedItems"];

/// Where a subschema is reached in place, as a gathering follows it. `not`
/// and `dependencies` apply theirs in place too, but no gathering looks
/// into them, in either engine.
const IN_PLACE: [&str; 7] = [
    "allOf",
    "anyOf",
    "oneOf",
    "if",
    "then",
    "else",
    "dependentSchemas",
];

/// Where a gathering applies a subschema to the value again, whole, before
/// it looks into it: what one the value breaks evaluated does not count.
const TESTED: [&str; 4] = ["allOf", "anyOf", "oneOf", "if"];

/// Why `schema`, read in `draft`, is too costly to check, or `None`.
pub(super) fn too_costly(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<String> {
    let (nodes, compiled) = Reading::of(draft, schema, reach)?;
    let limit = bound(BASE, &nodes);
    if total(&nodes, &compiled, limit).is_none_or(|total| total > limit) {
        return Some(past(limit));
    }
    let limit = bound(AGAIN, &nodes);
    (applied_again(&nodes, limit) > limit).then(|| past(limit))
}

/// Why a schema past `limit` is refused.
fn past(limit: u64) -> String {
    format!("it is too costly to check (more than {limit} subschema applications)")
}

/// A bound of a reading of `nodes`: `base` plus [`PER`] for each subschema
/// read.
fn bound(base: u64, nodes: &[Node]) -> u64 {
    base.saturating_add(PER.saturating_mul(read(nodes)))
}

/// How many of `nodes` are subschemas read: neither landings nor
/// subschemas of a meta-schema.
fn read(nodes: &[Node]) -> u64 {
    let read = nodes
        .iter()
        .filter(|node| !(node.landings || node.held))
        .count();
    u64::try_from(read).unwrap_or(u64::MAX)
}

/// The nodes of `reach` the engine compiles with the root of `schema`,
/// read in `draft`: what the root applies, in its dialect, and the targets
/// of the references, a `$ref`'s siblings left out in drafts 4 to 7.
pub(super) fn compiled(draft: Draft, schema: &Value, reach: &Reach<'_>) -> HashSet<usize> {
    Reading::of(draft, schema, reach).map_or_else(HashSet::new, |(nodes, compiled)| {
        read_at(&nodes, from_root(&compiled))
    })
}

/// The nodes of `reach` the root of `schema` applies in `draft`, its own
/// dialect, and the targets of the references, a `$ref`'s siblings left out
/// in drafts 4 to 7: where the reference implementation reads a reference,
/// whatever dialect an object below the root names, a 2019-09
/// `$recursiveRef` reaching both its resource's root, as an engine applies
/// it, and what it names, and an empty reference its resource's root, as
/// the engine is given them ([`super::adapted`]). A dynamic reference
/// reaches where it lands in a dynamic scope ([`super::walk::met`]); an
/// `additionalItems` beside no array of items applies nothing.
pub(super) fn applied(draft: Draft, schema: &Value, reach: &Reach<'_>) -> HashSet<usize> {
    let Some((nodes, compiled)) = Reading::applying(draft, schema, reach) else {
        return HashSet::new();
    };
    let mut applied = from_root(&compiled);
    applied.extend(met(&compiled, bound(BASE, &nodes)));
    read_at(&nodes, applied)
}

/// The nodes of the reach the reading `nodes` reads at, of those `read`.
fn read_at(nodes: &[Node], read: HashSet<usize>) -> HashSet<usize> {
    read.into_iter()
        .filter_map(|node| nodes.get(node).and_then(|node| node.at))
        .collect()
}

/// The nodes of a reading `compiled` reaches from its root.
fn from_root(compiled: &Compiled) -> HashSet<usize> {
    let mut seen = HashSet::from([0_usize]);
    let mut pending = vec![0_usize];
    while let Some(node) = pending.pop() {
        let steps = compiled
            .subschemas
            .get(node)
            .map_or(&[][..], |subschema| &subschema.steps);
        for step in steps {
            let next = match step {
                Step::Child(child) => *child,
                Step::Reference(reference) => reference.target,
            };
            if seen.insert(next) {
                pending.push(next);
            }
        }
    }
    seen
}

/// Where a keyword holds its subschemas.
#[derive(Clone, Copy)]
enum Shape {
    /// Its value.
    One,
    /// Each entry of its array.
    Each,
    /// Each object or boolean of its object.
    Named,
    /// `items` before 2020-12: one subschema, or an array of them.
    Either,
}

/// The keywords a reading follows: where one dialect applies subschemas,
/// every dialect at once, or where any dialect writes them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Keywords {
    Draft4,
    Draft6,
    Draft7,
    Draft201909,
    Draft202012,
    /// Every dialect's applied keywords at once, `items` as either.
    Every,
    /// Where a schema writes subschemas, applied or not, in any dialect.
    Written,
}

impl Keywords {
    fn of(draft: Draft) -> Self {
        match draft {
            Draft::Draft4 => Self::Draft4,
            Draft::Draft6 => Self::Draft6,
            Draft::Draft7 => Self::Draft7,
            Draft::Draft201909 => Self::Draft201909,
            // 2020-12, and any dialect read as it.
            Draft::Draft202012 | Draft::Unknown | _ => Self::Draft202012,
        }
    }

    /// How `keyword` holds subschemas, if it is one of these.
    fn shape(self, keyword: &str) -> Option<Shape> {
        let legacy = matches!(
            self,
            Self::Draft4 | Self::Draft6 | Self::Draft7 | Self::Every | Self::Written
        );
        let modern = matches!(
            self,
            Self::Draft201909 | Self::Draft202012 | Self::Every | Self::Written
        );
        let shape = match keyword {
            "allOf" | "anyOf" | "oneOf" => Shape::Each,
            "not" | "additionalProperties" => Shape::One,
            "properties" | "patternProperties" => Shape::Named,
            "items" if self == Self::Draft202012 => Shape::One,
            "items" => Shape::Either,
            "additionalItems" if self != Self::Draft202012 => Shape::One,
            "dependencies" if legacy => Shape::Named,
            "propertyNames" | "contains" if self != Self::Draft4 => Shape::One,
            "if" | "then" | "else" if !matches!(self, Self::Draft4 | Self::Draft6) => Shape::One,
            "dependentSchemas" if modern => Shape::Named,
            "unevaluatedProperties" | "unevaluatedItems" if modern => Shape::One,
            "prefixItems" if matches!(self, Self::Draft202012 | Self::Every | Self::Written) => {
                Shape::Each
            }
            "$defs" | "definitions" if self == Self::Written => Shape::Named,
            "contentSchema" if self == Self::Written => Shape::One,
            _ => return None,
        };
        Some(shape)
    }

    /// Whether jsonschema-rs compiles a `$ref` without its siblings, as in
    /// drafts 4 to 7.
    fn ref_alone(self) -> bool {
        matches!(self, Self::Draft4 | Self::Draft6 | Self::Draft7)
    }

    /// The keywords that reference a schema.
    fn references(self) -> &'static [&'static str] {
        match self {
            Self::Draft4 | Self::Draft6 | Self::Draft7 => &["$ref"],
            Self::Draft201909 => &["$ref", "$recursiveRef"],
            Self::Draft202012 => &["$ref", "$dynamicRef"],
            Self::Every | Self::Written => &["$ref", "$recursiveRef", "$dynamicRef"],
        }
    }
}

/// Whether the engine is given what the reference `keyword`, written
/// `reference`, names as a `$ref` too ([`super::adapted`]): a 2019-09
/// `$recursiveRef` other than `#`, a 2020-12 `$dynamicRef` naming a
/// document (its value not starting with `#`); none empty, which the
/// engine compiles nothing for.
fn names_too(keyword: &str, reference: &str) -> bool {
    match keyword {
        "$recursiveRef" => !matches!(reference, "#" | ""),
        "$dynamicRef" => !reference.is_empty() && !reference.starts_with('#'),
        _ => false,
    }
}

/// What a keyword of `shape` holds in `value` as subschemas: an object or a
/// boolean, `dependencies`' arrays left out.
fn held(shape: Shape, value: &Value) -> impl Iterator<Item = &Value> {
    let many: Box<dyn Iterator<Item = &Value>> = match (shape, value) {
        (Shape::One, value) => Box::new(std::iter::once(value)),
        (Shape::Either, value) if !value.is_array() => Box::new(std::iter::once(value)),
        (Shape::Named, Value::Object(values)) => Box::new(values.values()),
        (Shape::Each | Shape::Either, Value::Array(items)) => Box::new(items.iter()),
        _ => Box::new(std::iter::empty()),
    };
    many.filter(|each| each.is_object() || each.is_boolean())
}

/// What compiling `contents` weighs, what it applies aside
/// ([`Node::weight`]).
fn weight(contents: &Map<String, Value>) -> u64 {
    let (mut booleans, mut values) = (0_u64, names(contents));
    for (keyword, value) in contents {
        let (written_booleans, written) = outside(Keywords::Written.shape(keyword), value);
        booleans = booleans.saturating_add(written_booleans);
        values = values.saturating_add(written);
    }
    1_u64
        .saturating_add(booleans)
        .saturating_add(values / PER_VALUE)
}

/// What building the locations of `contents`, at a JSON pointer of
/// `pointer_length` characters from its document's root, weighs, at each
/// compile, the first too: jsonschema-rs writes its JSON pointer for it and
/// for each keyword it writes. One for each [`PER_LOCATED`] characters,
/// once for it and once for each member it writes.
fn located(contents: &Map<String, Value>, pointer_length: u64) -> u64 {
    let members = u64::try_from(contents.len()).unwrap_or(u64::MAX);
    members.saturating_add(1).saturating_mul(pointer_length) / PER_LOCATED
}

/// The boolean subschemas a keyword of `shape` holds in `value`, and the
/// other values it writes outside its subschemas: its array or object
/// holding them, and whatever is no subschema, each value inside counted.
fn outside(shape: Option<Shape>, value: &Value) -> (u64, u64) {
    let (held, container): (Box<dyn Iterator<Item = &Value>>, u64) = match (shape, value) {
        (Some(Shape::One), _) => (Box::new(std::iter::once(value)), 0),
        (Some(Shape::Either), _) if !value.is_array() => (Box::new(std::iter::once(value)), 0),
        (Some(Shape::Named), Value::Object(members)) => {
            (Box::new(members.values()), names(members).saturating_add(1))
        }
        (Some(Shape::Each | Shape::Either), Value::Array(items)) => (Box::new(items.iter()), 1),
        _ => return (0, values(value)),
    };
    let (mut booleans, mut written) = (0_u64, container);
    for each in held {
        match each {
            Value::Bool(_) => booleans = booleans.saturating_add(1),
            Value::Object(_) => {}
            other @ (Value::Null | Value::Number(_) | Value::String(_) | Value::Array(_)) => {
                written = written.saturating_add(values(other));
            }
        }
    }
    (booleans, written)
}

/// The JSON values `value` holds, itself included, a string and a member's
/// name counting one more for each [`PER_CHARACTERS`] characters.
fn values(value: &Value) -> u64 {
    let (mut total, mut pending) = (0_u64, vec![value]);
    while let Some(each) = pending.pop() {
        total = total.saturating_add(1);
        match each {
            Value::String(text) => total = total.saturating_add(characters(text)),
            Value::Object(members) => {
                total = total.saturating_add(names(members));
                pending.extend(members.values());
            }
            Value::Array(items) => pending.extend(items),
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }
    total
}

/// What the names of `members` count: one for each [`PER_CHARACTERS`]
/// characters of each.
fn names(members: &Map<String, Value>) -> u64 {
    members
        .keys()
        .fold(0_u64, |total, name| total.saturating_add(characters(name)))
}

/// What `text`'s length counts: one for each [`PER_CHARACTERS`] characters,
/// counted as Python counts them, by code point.
fn characters(text: &str) -> u64 {
    u64::try_from(text.chars().count()).unwrap_or(u64::MAX) / PER_CHARACTERS
}

/// A subschema read, or the subschemas a dynamic reference may land on:
/// the groups of targets it reaches in place, each counting its costliest,
/// `None` a target that reaches nothing further (a boolean, a document
/// other than the schema, a reference that resolves nowhere).
struct Node {
    groups: Vec<Vec<Option<usize>>>,
    /// Those of its targets a gathering applies again before it looks into
    /// them ([`TESTED`]).
    tested: Vec<Option<usize>>,
    /// How many of `unevaluatedProperties` and `unevaluatedItems` it writes.
    gathers: u64,
    /// What compiling it weighs, what it applies aside: one, one for each
    /// boolean subschema it holds, and one for each [`PER_VALUE`] other
    /// values it writes outside its subschemas, a string, and a member's
    /// name, counting one more for each [`PER_CHARACTERS`] characters; and
    /// what building its locations weighs ([`located`]).
    weight: u64,
    /// Whether it stands for where a dynamic reference may land, no
    /// subschema.
    landings: bool,
    /// Whether it is a subschema of a document other than the schema, one
    /// the engine holds (a dialect's meta-schemas): no subschema read, it
    /// weighs its dialect's weight, at each compile, the first too.
    held: bool,
    /// The node of the reach it reads; none for landings and a meta-schema.
    at: Option<usize>,
}

impl Default for Node {
    fn default() -> Self {
        Self {
            groups: Vec::new(),
            tested: Vec::new(),
            gathers: 0,
            weight: 1,
            landings: false,
            held: false,
            at: None,
        }
    }
}

impl Node {
    /// The nodes it reaches in place.
    fn in_place(&self) -> impl Iterator<Item = usize> + '_ {
        self.groups.iter().flatten().filter_map(|target| *target)
    }
}

/// What a subschema reaches in place, and what jsonschema-rs compiles with
/// it, as its reading fills them.
#[derive(Default)]
struct Filling {
    groups: Vec<Vec<Option<usize>>>,
    tested: Vec<Option<usize>>,
    steps: Vec<Step>,
}

/// The subschemas a schema's root applies, what each reaches in place, and
/// how jsonschema-rs compiles them.
struct Reading<'r, 's> {
    reach: &'r Reach<'s>,
    keywords: Keywords,
    /// Whether it reads what the reference implementation applies, rather
    /// than what jsonschema-rs compiles: an `additionalItems` beside no
    /// array of items applies nothing.
    applying: bool,
    nodes: Vec<Node>,
    /// Each node's subschema as jsonschema-rs compiles it, by its node.
    compiled: Compiled,
    /// Each node of the reach read, by its node.
    index: HashMap<usize, usize>,
    /// Each node read and not filled yet, with its node of the reach.
    pending: Vec<(usize, usize)>,
    /// The nodes of the reach declaring each `$dynamicAnchor`.
    dynamic: HashMap<&'s str, Vec<usize>>,
    /// The nodes of the reach declaring `$recursiveAnchor: true`.
    recursive: Vec<usize>,
    /// The landing node of each anchor, `None` for `$recursiveAnchor`.
    landings: HashMap<Option<&'s str>, usize>,
    /// The node of each subschema of a meta-schema a reference reaches, by
    /// the reach's number of it.
    held: HashMap<usize, usize>,
}

impl<'r, 's> Reading<'r, 's> {
    /// The nodes `schema`, read in `draft`, reaches, the root first, and
    /// how jsonschema-rs compiles them; `None` for a schema that is no
    /// object.
    fn of(draft: Draft, schema: &'s Value, reach: &'r Reach<'s>) -> Option<(Vec<Node>, Compiled)> {
        let keywords = if reach.names_a_dialect_below() {
            Keywords::Every
        } else {
            Keywords::of(draft)
        };
        Self::in_keywords(keywords, schema, reach, false)
    }

    /// The nodes `schema`, read in `draft`, applies as the reference
    /// implementation reads it, and how jsonschema-rs compiles them; `None`
    /// for a schema that is no object.
    fn applying(
        draft: Draft,
        schema: &'s Value,
        reach: &'r Reach<'s>,
    ) -> Option<(Vec<Node>, Compiled)> {
        Self::in_keywords(Keywords::of(draft), schema, reach, true)
    }

    /// The nodes `schema` reaches, the root first, and how jsonschema-rs
    /// compiles them, following `keywords`, as the reference implementation
    /// applies them where `applying`; `None` for a schema that is no object.
    fn in_keywords(
        keywords: Keywords,
        schema: &'s Value,
        reach: &'r Reach<'s>,
        applying: bool,
    ) -> Option<(Vec<Node>, Compiled)> {
        if !schema.is_object() {
            return None;
        }
        let mut reading = Self {
            reach,
            keywords,
            applying,
            nodes: Vec::new(),
            compiled: Compiled::default(),
            index: HashMap::new(),
            pending: Vec::new(),
            dynamic: HashMap::new(),
            recursive: Vec::new(),
            landings: HashMap::new(),
            held: HashMap::new(),
        };
        reading.find_anchors(schema);
        reading.target(reach.node_of(schema));
        while let Some((node, at)) = reading.pending.pop() {
            reading.fill(node, at);
        }
        reading.compiled.anchors = reading.anchors();
        Some((reading.nodes, reading.compiled))
    }

    /// The node of the reach's node `at`, read the first time: `None` for
    /// what is no object of the schema.
    fn target(&mut self, at: Option<usize>) -> Option<usize> {
        let at = at.filter(|at| self.reach.value(*at).is_some_and(Value::is_object))?;
        if let Some(node) = self.index.get(&at) {
            return Some(*node);
        }
        let node = self.nodes.len();
        self.nodes.push(Node {
            at: Some(at),
            ..Node::default()
        });
        self.compiled.subschemas.push(Subschema {
            resource: self.reach.resource(at),
            ..Subschema::default()
        });
        self.index.insert(at, node);
        self.pending.push((node, at));
        Some(node)
    }

    /// The node of the subschema of a meta-schema the reach numbers `held`,
    /// read the first time.
    fn held_target(&mut self, held: usize) -> Option<usize> {
        if let Some(node) = self.held.get(&held) {
            return Some(*node);
        }
        let reached = self.reach.held(held)?;
        let node = self.nodes.len();
        self.nodes.push(Node {
            weight: reached.weight,
            held: true,
            ..Node::default()
        });
        self.compiled.subschemas.push(Subschema {
            resource: reached.resource,
            held: true,
            ..Subschema::default()
        });
        self.held.insert(held, node);
        Some(node)
    }

    /// What the reference `keyword` of the node `at` reaches: `#` for
    /// `$recursiveRef`, the root of its resource, as an engine applies it;
    /// what one other than `#` names is reached too ([`names_too`]).
    fn reached(&self, keyword: &str, at: usize) -> Option<Reached> {
        if keyword == "$recursiveRef" {
            self.reach.resource_root(at)
        } else {
            self.reach.reference(at, keyword)
        }
    }

    /// Reads what the subschema at `at` reaches in place into `node`, and
    /// what jsonschema-rs compiles with it, in the order the schema writes
    /// it.
    fn fill(&mut self, node: usize, at: usize) {
        let Some(Value::Object(contents)) = self.reach.value(at) else {
            return;
        };
        // Drafts 4 to 7: jsonschema-rs compiles a $ref without its siblings.
        let alone = self.keywords.ref_alone() && contents.contains_key("$ref");
        let mut filling = Filling::default();
        for (keyword, value) in contents {
            if !self.keywords.references().contains(&keyword.as_str()) {
                self.applied(contents, keyword, value, alone, &mut filling);
            } else if let Value::String(reference) = value {
                let (group, step) = self.referenced(keyword, reference, at);
                filling.groups.push(group);
                filling.steps.extend(step.map(Step::Reference));
                if names_too(keyword, reference) {
                    // The engine is given what it names as a $ref too.
                    filling
                        .steps
                        .extend(self.named_too(keyword, reference, at).map(Step::Reference));
                }
            }
        }
        let gathers = GATHERING
            .iter()
            .filter(|keyword| {
                self.keywords.shape(keyword).is_some() && contents.contains_key(**keyword)
            })
            .count();
        let located = located(contents, self.reach.pointer_length(at));
        if let Some(filled) = self.nodes.get_mut(node) {
            filled.groups = filling.groups;
            filled.tested = filling.tested;
            filled.gathers = u64::try_from(gathers).unwrap_or(u64::MAX);
            filled.weight = weight(contents).saturating_add(located);
        }
        if let Some(subschema) = self.compiled.subschemas.get_mut(node) {
            subschema.steps = filling.steps;
            subschema.located = located;
        }
    }

    /// Reads the subschemas `keyword` of `contents` applies, if it is one
    /// that applies some, into `filling`; `alone` where a `$ref` beside them
    /// is all jsonschema-rs compiles.
    fn applied(
        &mut self,
        contents: &'s Map<String, Value>,
        keyword: &str,
        value: &'s Value,
        alone: bool,
        filling: &mut Filling,
    ) {
        let Some(shape) = self.keywords.shape(keyword) else {
            return;
        };
        if self.applying
            && keyword == "additionalItems"
            && !contents.get("items").is_some_and(Value::is_array)
        {
            return;
        }
        let branch = matches!(keyword, "then" | "else");
        if branch && !contents.contains_key("if") {
            // then and else apply only beside an if.
            return;
        }
        for subschema in held(shape, value) {
            let target = self.target(self.reach.node_of(subschema));
            if IN_PLACE.contains(&keyword) {
                filling.groups.push(vec![target]);
            }
            if TESTED.contains(&keyword) {
                filling.tested.push(target);
            }
            if !alone && !branch {
                filling.steps.extend(target.map(Step::Child));
            }
        }
        if keyword == "if" && !alone {
            // jsonschema-rs compiles then and else with their if.
            self.branches(contents, &mut filling.steps);
        }
    }

    /// What the reference `keyword`, written `reference` in the node of the
    /// reach `at`, reaches in place, and how jsonschema-rs compiles it.
    fn referenced(
        &mut self,
        keyword: &str,
        reference: &'s str,
        at: usize,
    ) -> (Vec<Option<usize>>, Option<Reference>) {
        let reached = self.reached(keyword, at);
        let place = match reached {
            Some(Reached::Node(place)) => Some(place),
            _ => None,
        };
        let target = self.target(place);
        let group = self.reference(keyword, reference, target);
        // A gathering counts a meta-schema one; the engine compiles it.
        let compiled = match reached {
            Some(Reached::Held(held)) => self.held_target(held),
            _ => target,
        };
        let step = reached.zip(compiled).and_then(|(reached, compiled)| {
            self.step(keyword, keyword, reference, at, reached, compiled)
        });
        (group, step)
    }

    /// What the `$ref` the engine is given for the dynamic reference
    /// `keyword`, written `reference` in the node of the reach `at`,
    /// compiles ([`super::adapted`], [`names_too`]): a property no result
    /// has holds it, which no gathering reaches.
    fn named_too(&mut self, keyword: &str, reference: &'s str, at: usize) -> Option<Reference> {
        let reached = self.reach.reference(at, keyword);
        let place = match reached {
            Some(Reached::Node(place)) => Some(place),
            _ => None,
        };
        let compiled = match reached {
            Some(Reached::Held(held)) => self.held_target(held),
            _ => self.target(place),
        };
        reached.zip(compiled).and_then(|(reached, compiled)| {
            self.step("$ref", keyword, reference, at, reached, compiled)
        })
    }

    /// Adds the `then` and `else` beside an `if` to `steps`.
    fn branches(&mut self, contents: &'s Map<String, Value>, steps: &mut Vec<Step>) {
        for branch in ["then", "else"] {
            let target = contents
                .get(branch)
                .and_then(|value| self.target(self.reach.node_of(value)));
            steps.extend(target.map(Step::Child));
        }
    }

    /// Where a reference to `target` lands: its target, or for a dynamic
    /// one, the costliest of its target and where it may land instead.
    fn reference(
        &mut self,
        keyword: &str,
        reference: &'s str,
        target: Option<usize>,
    ) -> Vec<Option<usize>> {
        if keyword == "$recursiveRef" {
            return vec![target, Some(self.landing(None))];
        }
        let anchor = reference.split_once('#').map_or("", |(_, anchor)| anchor);
        if keyword == "$dynamicRef" && !anchor.is_empty() && !anchor.starts_with('/') {
            return vec![target, Some(self.landing(Some(anchor)))];
        }
        vec![target]
    }

    /// The reference `keyword`, written `reference` under `written` in the
    /// node of the reach `at`, reaching `reached`, the node `target`, as
    /// jsonschema-rs compiles it; `None` where it compiles nothing: a
    /// `$ref` or `$dynamicRef` naming the subschema writing it. An empty
    /// one names its resource's root, as `#` does. A `$recursiveRef` naming
    /// it is a target of its own, compiled again where a JSON pointer named
    /// the subschema.
    fn step(
        &self,
        keyword: &str,
        written: &str,
        reference: &str,
        at: usize,
        reached: Reached,
        target: usize,
    ) -> Option<Reference> {
        // The engine is given an empty reference as `#` ([`super::adapted`]).
        let named = if keyword == "$recursiveRef" || reference.is_empty() {
            "#"
        } else {
            reference
        };
        let itself = matches!(reached, Reached::Node(place) if place == at);
        if itself && keyword != "$recursiveRef" {
            return None;
        }
        let (document, fragment) = named.split_once('#').unwrap_or((named, ""));
        let pointer = fragment.starts_with('/').then(|| fragment.to_owned());
        let anchor = match keyword {
            "$recursiveRef" => self
                .reach
                .recursive_anchor(reached)
                .then(|| RECURSIVE.to_owned()),
            "$dynamicRef" if !fragment.is_empty() && pointer.is_none() => {
                (self.reach.dynamic_anchor(reached) == Some(fragment)).then(|| fragment.to_owned())
            }
            _ => None,
        };
        let other_document = !document.is_empty() && self.reach.names_another_document(at, written);
        Some(Reference {
            target,
            pointer,
            other_document,
            anchor,
        })
    }

    /// The node standing for every subschema declaring `anchor` as its
    /// `$dynamicAnchor`, or `$recursiveAnchor: true` for `None`: one per
    /// anchor, whatever the references to it.
    fn landing(&mut self, anchor: Option<&'s str>) -> usize {
        if let Some(node) = self.landings.get(&anchor) {
            return *node;
        }
        let node = self.nodes.len();
        self.nodes.push(Node {
            landings: true,
            ..Node::default()
        });
        self.compiled.subschemas.push(Subschema {
            resource: usize::MAX,
            ..Subschema::default()
        });
        self.landings.insert(anchor, node);
        let declared = match anchor {
            None => self.recursive.clone(),
            Some(anchor) => self.dynamic.get(anchor).cloned().unwrap_or_default(),
        };
        let group = declared
            .into_iter()
            .map(|at| self.target(Some(at)))
            .collect();
        if let Some(landings) = self.nodes.get_mut(node) {
            landings.groups.push(group);
        }
        node
    }

    /// Where the dynamic references may land: the anchor names each
    /// resource declares, and the node declaring each. jsonschema-rs looks
    /// for `$recursiveAnchor` at a resource's root only.
    fn anchors(&self) -> Anchors {
        let mut anchors = Anchors::default();
        let dynamic = self
            .dynamic
            .iter()
            .map(|(name, held)| (*name, held.as_slice()));
        let declared = dynamic.chain(std::iter::once((RECURSIVE, self.recursive.as_slice())));
        for (name, held) in declared {
            for at in held {
                let resource = self.reach.resource(*at);
                if name == RECURSIVE && resource != *at {
                    continue;
                }
                anchors
                    .declared
                    .entry(resource)
                    .or_default()
                    .insert(name.to_owned());
                if let Some(node) = self.index.get(at) {
                    anchors
                        .declarers
                        .entry(resource)
                        .or_default()
                        .entry(name.to_owned())
                        .or_insert(*node);
                }
            }
        }
        anchors
    }

    /// Finds where a dynamic reference may land: every subschema the schema
    /// writes declaring a `$dynamicAnchor`, or `$recursiveAnchor: true`.
    /// Searched where some dialect writes subschemas, and under `$defs`,
    /// `definitions` and `contentSchema`: not under a keyword no dialect
    /// knows.
    fn find_anchors(&mut self, schema: &'s Value) {
        let mut pending = vec![schema];
        while let Some(contents) = pending.pop() {
            let (Some(at), Value::Object(members)) = (self.reach.node_of(contents), contents)
            else {
                continue;
            };
            if let Some(Value::String(anchor)) = members.get("$dynamicAnchor") {
                self.dynamic.entry(anchor.as_str()).or_default().push(at);
            }
            if members.get("$recursiveAnchor") == Some(&Value::Bool(true)) {
                self.recursive.push(at);
            }
            for (keyword, value) in members {
                if let Some(shape) = Keywords::Written.shape(keyword) {
                    pending.extend(held(shape, value).filter(|each| each.is_object()));
                }
            }
        }
    }
}

/// What reading the subschemas `nodes` counts: what its gatherings count,
/// then what compiling its subschemas again costs ([`recompiles`]); `None`
/// where a gathering reaches a cycle; past `limit`, any count past it.
fn total(nodes: &[Node], compiled: &Compiled, limit: u64) -> Option<u64> {
    let counts = reached(nodes, limit);
    let gathered = gathered(nodes, &counts, limit)?;
    if gathered > limit {
        return Some(gathered);
    }
    let weights: Vec<u64> = nodes
        .iter()
        .zip(&counts)
        .map(|(node, count)| {
            node.gathers
                .saturating_mul(count.unwrap_or(0))
                .saturating_add(node.weight)
        })
        .collect();
    let recompiled = recompiles(compiled, &weights, limit.saturating_sub(gathered));
    Some(gathered.saturating_add(recompiled))
}

/// What the subschemas gathering what was evaluated count, `None` where
/// one reaches a cycle; past `limit`, any count past it.
fn gathered(nodes: &[Node], counts: &[Option<u64>], limit: u64) -> Option<u64> {
    let mut total = 0_u64;
    for (read, count) in nodes.iter().zip(counts) {
        if read.gathers == 0 {
            continue;
        }
        let gathered = read.gathers.saturating_mul((*count)?);
        total = total.saturating_add(gathered).min(limit.saturating_add(1));
    }
    Some(total)
}

/// What each node reaches in place, path by path, itself included; `None`
/// for one in or reaching a cycle. Each counted once, after what it
/// reaches; past `limit`, any count past it.
fn reached(nodes: &[Node], limit: u64) -> Vec<Option<u64>> {
    let mut counts = vec![None; nodes.len()];
    for members in components(nodes).members() {
        if let [node] = members.as_slice() {
            let count = count(nodes, *node, &counts, limit);
            if let Some(slot) = counts.get_mut(*node) {
                *slot = count;
            }
        }
    }
    counts
}

/// The strongly connected components of what `nodes` reach in place, each
/// after every one it reaches.
fn components(nodes: &[Node]) -> Components {
    let successors: Vec<Vec<usize>> = nodes.iter().map(|node| node.in_place().collect()).collect();
    Components::search(nodes.len(), |node, index| {
        successors
            .get(node)
            .and_then(|each| each.get(index))
            .copied()
    })
}

/// What the node `node` reaches in place, path by path, those it reaches
/// counted in `counts`.
fn count(nodes: &[Node], node: usize, counts: &[Option<u64>], limit: u64) -> Option<u64> {
    let read = nodes.get(node)?;
    let mut total = u64::from(!read.landings);
    for group in &read.groups {
        let mut costliest = 0_u64;
        for target in group {
            let count = match target {
                None => 1,
                // A cycle, at this node or past it.
                Some(target) if *target == node => return None,
                Some(target) => counts.get(*target).copied().flatten()?,
            };
            costliest = costliest.max(count);
        }
        total = total.saturating_add(costliest).min(limit.saturating_add(1));
    }
    Some(total)
}

/// What reading `schema`, read in `draft`, counts, unbounded, and the
/// subschemas it reads: `None` for a count reaching a cycle. Its references
/// are resolved as in the copy the engine is given, as the plan reads them.
#[cfg(test)]
pub(super) fn counted(draft: Draft, schema: &Value) -> (Option<u64>, u64) {
    let listed = Reach::of(draft, schema);
    let resolved = super::declarations::undeclared(draft, schema, &listed)
        .and_then(|copy| Reach::of(draft, &copy).with_objects_of(&listed));
    let reach = resolved.as_ref().unwrap_or(&listed);
    let (nodes, compiled) = Reading::of(draft, schema, reach).unwrap_or_default();
    (total(&nodes, &compiled, 1 << 62), read(&nodes))
}

/// The most one gathering of `schema`, read in `draft`, applies again at a
/// value, unbounded.
#[cfg(test)]
pub(super) fn counted_again(draft: Draft, schema: &Value) -> u64 {
    let reach = Reach::of(draft, schema);
    let (nodes, _) = Reading::of(draft, schema, &reach).unwrap_or_default();
    applied_again(&nodes, 1 << 62)
}
