//! What an output schema writes and what its references reach, as the
//! engine resolves them (RFC §21.2, RK-21.2-062): its JSON pointers, its
//! anchors, the resources its `$id`s embed, a document not held. The rule
//! reads a schema "from the root and through what the references reach":
//! the subschemas read are the ones the dialect writes and those its
//! references reach, with theirs ([`Reach::subschemas`]); and the depth
//! the engine goes to is the longest path through what the schema nests
//! and what its references reach ([`Reach::levels`]).

use std::collections::{HashMap, HashSet};

use jsonschema::{Draft, Registry};
use serde_json::Value;

use super::subschemas::Keywords;
use super::unresolvable::{Placeholder, secret};

/// The keywords that reference a schema, in any dialect read.
const REFERENCES: [&str; 3] = ["$ref", "$dynamicRef", "$recursiveRef"];

/// The base URI the engine reads a schema naming none at.
const DEFAULT_BASE: &str = "json-schema:///";

/// A schema's objects and arrays, each a node: where it is, what it holds,
/// and what its references reach.
pub(super) struct Reach<'s> {
    nodes: Vec<Node<'s>>,
    index: HashMap<*const Value, usize>,
    /// Each reference that names nothing, by the words the engine says of
    /// it, and the reference as written.
    failures: Vec<(String, String)>,
}

struct Node<'s> {
    value: &'s Value,
    /// The node holding it and its member's name or item's index.
    parent: Option<(usize, String)>,
    children: Vec<usize>,
    /// Each reference it writes: its keyword and what it reaches.
    references: Vec<(&'static str, Reached)>,
}

/// What a reference reaches.
#[derive(Clone, Copy)]
pub(super) enum Reached {
    /// A member of the schema.
    Node(usize),
    /// A document not held, or a meta-schema the engine holds.
    Elsewhere,
    /// Nothing: the engine refuses it, or does not resolve it when it
    /// builds.
    Nothing,
}

impl<'s> Reach<'s> {
    /// `schema`, read in `draft`, its references resolved as the engine
    /// resolves them; none resolved when the engine cannot build its
    /// registry of `schema`, whose build then fails as well.
    pub(super) fn of(draft: Draft, schema: &'s Value) -> Self {
        let mut reach = Self::indexed(schema);
        reach.resolve(draft, schema);
        reach
    }

    /// Every object and array of `schema`, a node each, the root first.
    fn indexed(schema: &'s Value) -> Self {
        let mut nodes = vec![Node {
            value: schema,
            parent: None,
            children: Vec::new(),
            references: Vec::new(),
        }];
        let mut pending = vec![0_usize];
        while let Some(node) = pending.pop() {
            let members: Vec<(String, &'s Value)> = match nodes.get(node).map(|node| node.value) {
                Some(Value::Object(members)) => members
                    .iter()
                    .map(|(key, value)| (key.clone(), value))
                    .collect(),
                Some(Value::Array(items)) => items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| (index.to_string(), item))
                    .collect(),
                _ => Vec::new(),
            };
            for (segment, value) in members {
                if !(value.is_object() || value.is_array()) {
                    continue;
                }
                let child = nodes.len();
                nodes.push(Node {
                    value,
                    parent: Some((node, segment)),
                    children: Vec::new(),
                    references: Vec::new(),
                });
                if let Some(holder) = nodes.get_mut(node) {
                    holder.children.push(child);
                }
                pending.push(child);
            }
        }
        let index = nodes
            .iter()
            .enumerate()
            .map(|(id, node)| (std::ptr::from_ref(node.value), id))
            .collect();
        Self {
            nodes,
            index,
            failures: Vec::new(),
        }
    }

    /// Resolves each reference of each node with the engine's registry and
    /// resolver, each node read in the resource it is in.
    fn resolve(&mut self, draft: Draft, schema: &'s Value) {
        let root = draft.create_resource_ref(schema);
        let Ok(base) = jsonschema::uri::from_str(root.id().unwrap_or(DEFAULT_BASE)) else {
            return;
        };
        let registry = Registry::new()
            .retriever(Placeholder::new(secret()))
            .draft(draft)
            .add(base.as_str(), root)
            .and_then(jsonschema::RegistryBuilder::prepare);
        let Ok(registry) = registry else {
            return;
        };
        let mut pending = vec![(0_usize, registry.resolver(base))];
        while let Some((node, resolver)) = pending.pop() {
            let Some(value) = self.nodes.get(node).map(|node| node.value) else {
                continue;
            };
            let resolver = if value.is_object() {
                resolver
                    .in_subresource(draft.create_resource_ref(value))
                    .unwrap_or(resolver)
            } else {
                resolver
            };
            let mut references = Vec::new();
            for keyword in REFERENCES {
                let Some(reference) = value.get(keyword).and_then(Value::as_str) else {
                    continue;
                };
                let reached = match resolver.lookup(reference) {
                    Ok(target) => self
                        .index
                        .get(&std::ptr::from_ref(target.contents()))
                        .map_or(Reached::Elsewhere, |target| Reached::Node(*target)),
                    Err(error) => {
                        self.failures
                            .push((error.to_string(), reference.to_owned()));
                        Reached::Nothing
                    }
                };
                references.push((keyword, reached));
            }
            if let Some(node) = self.nodes.get_mut(node) {
                node.references = references;
                pending.extend(node.children.iter().map(|child| (*child, resolver.clone())));
            }
        }
    }

    /// The subschemas the reading reads, as node ids, the root first: those
    /// the dialect writes, wherever they are, and those its references
    /// reach, with what they write in turn.
    pub(super) fn subschemas(&self, keywords: &Keywords) -> Vec<usize> {
        let mut read = Vec::new();
        let mut seen = HashSet::new();
        let mut pending = vec![0_usize];
        while let Some(node) = pending.pop() {
            if !seen.insert(node) {
                continue;
            }
            let Some(Node {
                value: Value::Object(subschema),
                references,
                ..
            }) = self.nodes.get(node)
            else {
                continue;
            };
            read.push(node);
            let mut written = Vec::new();
            keywords.push_subschemas(subschema, &mut written);
            for value in written.into_iter().rev() {
                pending.extend(self.index.get(&std::ptr::from_ref(value)));
            }
            for (keyword, reached) in references {
                if let (true, Reached::Node(target)) =
                    (keywords.references.contains(keyword), reached)
                {
                    pending.push(*target);
                }
            }
        }
        read
    }

    /// The value of the node `node`.
    pub(super) fn value(&self, node: usize) -> Option<&'s Value> {
        self.nodes.get(node).map(|node| node.value)
    }

    /// The JSON pointer of the node `node` in the schema.
    pub(super) fn pointer(&self, node: usize) -> String {
        let mut segments = Vec::new();
        let mut at = node;
        while let Some((holder, segment)) = self.nodes.get(at).and_then(|node| node.parent.as_ref())
        {
            segments.push(segment.replace('~', "~0").replace('/', "~1"));
            at = *holder;
        }
        segments
            .iter()
            .rev()
            .fold(String::new(), |pointer, segment| pointer + "/" + segment)
    }

    /// The reference as written whose failure the engine words `error`.
    pub(super) fn failed_reference(&self, error: &str) -> Option<&str> {
        self.failures
            .iter()
            .find(|(words, _)| words == error)
            .map(|(_, reference)| reference.as_str())
    }

    /// The nodes, for the depth's graph: each node's children, and what
    /// its references reach, a `$dynamicRef` also each node of a
    /// `$dynamicAnchor` of the name it names, a `$recursiveRef` the root
    /// and each node with `$recursiveAnchor`, which the reference may land
    /// on in some dynamic scope.
    pub(super) fn graph(&self) -> Graph {
        let mut dynamic: HashMap<&str, Vec<usize>> = HashMap::new();
        let mut recursive = vec![0_usize];
        for (id, node) in self.nodes.iter().enumerate() {
            if let Some(anchor) = node.value.get("$dynamicAnchor").and_then(Value::as_str) {
                dynamic.entry(anchor).or_default().push(id);
            }
            if node.value.get("$recursiveAnchor") == Some(&Value::Bool(true)) {
                recursive.push(id);
            }
        }
        let mut graph = Graph::default();
        for node in &self.nodes {
            let mut references = Vec::new();
            for (keyword, reached) in &node.references {
                match reached {
                    Reached::Node(target) => references.push(*target),
                    Reached::Elsewhere => graph.elsewhere = true,
                    Reached::Nothing => {}
                }
                let landing = match *keyword {
                    "$dynamicRef" => node
                        .value
                        .get("$dynamicRef")
                        .and_then(Value::as_str)
                        .and_then(|reference| reference.rsplit_once('#'))
                        .and_then(|(_, anchor)| dynamic.get(anchor)),
                    "$recursiveRef" => Some(&recursive),
                    _ => None,
                };
                references.extend(landing.into_iter().flatten());
            }
            graph.children.push(node.children.clone());
            graph.references.push(references);
        }
        graph
    }
}

/// What the depth is counted on: each node's children and the nodes its
/// references reach; whether a reference reaches another document.
#[derive(Default)]
pub(super) struct Graph {
    pub(super) children: Vec<Vec<usize>>,
    pub(super) references: Vec<Vec<usize>>,
    pub(super) elsewhere: bool,
}
