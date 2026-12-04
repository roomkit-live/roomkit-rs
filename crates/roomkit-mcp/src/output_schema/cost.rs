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
//!   `$schema`, data included, is read whole with every dialect's keywords.
//!
//! The schema is too costly to check when that count passes [`BASE`] plus
//! [`PER`] for each subschema read, or when a subschema writing either
//! keyword reaches a cycle in place. Each subschema is counted once, the
//! landings of one anchor once for every reference to it: the count's own
//! work is linear in the subschemas read.

use std::collections::HashMap;

use jsonschema::Draft;
use serde_json::Value;

use super::depth::Components;
use super::reach::{Reach, Reached};

/// What any reading may count.
pub(super) const BASE: u64 = 100_000;

/// What each subschema read adds to the bound.
pub(super) const PER: u64 = 300;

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

/// Why `schema`, read in `draft`, is too costly to check, or `None`.
pub(super) fn too_costly(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<String> {
    let nodes = Reading::of(draft, schema, reach)?;
    let limit = bound(&nodes);
    match gathered(&nodes, limit) {
        Some(total) if total <= limit => None,
        _ => Some(format!(
            "it is too costly to check (more than {limit} subschema applications)"
        )),
    }
}

/// The bound of a reading of `nodes`: [`BASE`] plus [`PER`] for each
/// subschema read.
fn bound(nodes: &[Node]) -> u64 {
    let read = nodes.iter().filter(|node| !node.landings).count();
    BASE.saturating_add(PER.saturating_mul(u64::try_from(read).unwrap_or(u64::MAX)))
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

/// A subschema read, or the subschemas a dynamic reference may land on:
/// the groups of targets it reaches in place, each counting its costliest,
/// `None` a target that reaches nothing further (a boolean, a document
/// other than the schema, a reference that resolves nowhere).
#[derive(Default)]
struct Node {
    groups: Vec<Vec<Option<usize>>>,
    /// How many of `unevaluatedProperties` and `unevaluatedItems` it writes.
    gathers: u64,
    /// Whether it stands for where a dynamic reference may land.
    landings: bool,
}

impl Node {
    /// The nodes it reaches in place.
    fn in_place(&self) -> impl Iterator<Item = usize> + '_ {
        self.groups.iter().flatten().filter_map(|target| *target)
    }
}

/// The subschemas a schema's root applies, and what each reaches in place.
struct Reading<'r, 's> {
    reach: &'r Reach<'s>,
    keywords: Keywords,
    nodes: Vec<Node>,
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
}

impl<'r, 's> Reading<'r, 's> {
    /// The nodes `schema`, read in `draft`, reaches, the root first; `None`
    /// for a schema that is no object.
    fn of(draft: Draft, schema: &'s Value, reach: &'r Reach<'s>) -> Option<Vec<Node>> {
        if !schema.is_object() {
            return None;
        }
        let keywords = if reach.names_a_dialect_below() {
            Keywords::Every
        } else {
            Keywords::of(draft)
        };
        let mut reading = Self {
            reach,
            keywords,
            nodes: Vec::new(),
            index: HashMap::new(),
            pending: Vec::new(),
            dynamic: HashMap::new(),
            recursive: Vec::new(),
            landings: HashMap::new(),
        };
        reading.find_anchors(schema);
        reading.target(reach.node_of(schema));
        while let Some((node, at)) = reading.pending.pop() {
            reading.fill(node, at);
        }
        Some(reading.nodes)
    }

    /// The node of the reach's node `at`, read the first time: `None` for
    /// what is no object of the schema.
    fn target(&mut self, at: Option<usize>) -> Option<usize> {
        let at = at.filter(|at| self.reach.value(*at).is_some_and(Value::is_object))?;
        if let Some(node) = self.index.get(&at) {
            return Some(*node);
        }
        let node = self.nodes.len();
        self.nodes.push(Node::default());
        self.index.insert(at, node);
        self.pending.push((node, at));
        Some(node)
    }

    /// The node of what a reference reaching `reached` reaches.
    fn reached(&mut self, reached: Option<Reached>) -> Option<usize> {
        match reached? {
            Reached::Node(at) => self.target(Some(at)),
            Reached::Elsewhere | Reached::Nothing => None,
        }
    }

    /// Reads what the subschema at `at` reaches in place into `node`.
    fn fill(&mut self, node: usize, at: usize) {
        let Some(Value::Object(contents)) = self.reach.value(at) else {
            return;
        };
        let mut groups = Vec::new();
        for keyword in self.keywords.references() {
            if let Some(Value::String(reference)) = contents.get(*keyword) {
                groups.push(self.reference(keyword, reference, at));
            }
        }
        let gathers = GATHERING
            .iter()
            .filter(|keyword| {
                self.keywords.shape(keyword).is_some() && contents.contains_key(**keyword)
            })
            .count();
        for (keyword, value) in contents {
            let Some(shape) = self.keywords.shape(keyword) else {
                continue;
            };
            if matches!(keyword.as_str(), "then" | "else") && !contents.contains_key("if") {
                // then and else apply only beside an if.
                continue;
            }
            for subschema in held(shape, value) {
                let target = self.target(self.reach.node_of(subschema));
                if IN_PLACE.contains(&keyword.as_str()) {
                    groups.push(vec![target]);
                }
            }
        }
        if let Some(filled) = self.nodes.get_mut(node) {
            filled.groups = groups;
            filled.gathers = u64::try_from(gathers).unwrap_or(u64::MAX);
        }
    }

    /// Where a reference lands: its target, or for a dynamic one, the
    /// costliest of its target and where it may land instead.
    fn reference(&mut self, keyword: &str, reference: &'s str, at: usize) -> Vec<Option<usize>> {
        if keyword == "$recursiveRef" {
            let root = self.reached(self.reach.resource_root(at));
            return vec![root, Some(self.landing(None))];
        }
        let target = self.reached(self.reach.reference(at, keyword));
        let anchor = reference.split_once('#').map_or("", |(_, anchor)| anchor);
        if keyword == "$dynamicRef" && !anchor.is_empty() && !anchor.starts_with('/') {
            return vec![target, Some(self.landing(Some(anchor)))];
        }
        vec![target]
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

/// What the subschemas gathering what was evaluated count, `None` where
/// one reaches a cycle; past `limit`, any count past it.
fn gathered(nodes: &[Node], limit: u64) -> Option<u64> {
    let counts = reached(nodes, limit);
    let mut total = 0_u64;
    for (node, read) in nodes.iter().enumerate() {
        if read.gathers == 0 {
            continue;
        }
        let count = counts.get(node).copied().flatten()?;
        total = total
            .saturating_add(read.gathers.saturating_mul(count))
            .min(limit.saturating_add(1));
    }
    Some(total)
}

/// What each node reaches in place, path by path, itself included; `None`
/// for one in or reaching a cycle. Each counted once, after what it
/// reaches; past `limit`, any count past it.
fn reached(nodes: &[Node], limit: u64) -> Vec<Option<u64>> {
    let successors: Vec<Vec<usize>> = nodes.iter().map(|node| node.in_place().collect()).collect();
    let components = Components::search(nodes.len(), |node, index| {
        successors
            .get(node)
            .and_then(|each| each.get(index))
            .copied()
    });
    let mut counts = vec![None; nodes.len()];
    for members in components.members() {
        if let [node] = members.as_slice() {
            let count = count(nodes, *node, &counts, limit);
            if let Some(slot) = counts.get_mut(*node) {
                *slot = count;
            }
        }
    }
    counts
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
/// subschemas it reads: `None` for a count reaching a cycle.
#[cfg(test)]
pub(super) fn counted(draft: Draft, schema: &Value) -> (Option<u64>, u64) {
    let reach = Reach::of(draft, schema);
    let nodes = Reading::of(draft, schema, &reach).unwrap_or_default();
    let read = nodes.iter().filter(|node| !node.landings).count();
    (
        gathered(&nodes, 1 << 62),
        u64::try_from(read).unwrap_or(u64::MAX),
    )
}
