//! What an output schema writes and what its references reach, as the
//! engine resolves them (RFC §21.2, RK-21.2-062): its JSON pointers, its
//! anchors, the resources its `$id`s embed, a document not held, a
//! subschema of a meta-schema the engine holds ([`Reach::held`]). The rule
//! reads a schema "from the root and through what the references reach":
//! the subschemas read are the ones the dialect writes and those its
//! references reach, with theirs ([`Reach::subschemas`]); and the depth
//! the engine goes to is the longest path through what the schema nests
//! and what its references reach ([`Reach::levels`]).

use std::collections::{HashMap, HashSet};

use jsonschema::{Draft, ReferencingError, Registry};
use serde_json::{Value, json};

use super::depth::Components;
use super::is_draft_3;
use super::subschemas::Keywords;
use super::unresolvable::{Placeholder, is_placeholder, secret};

/// The keywords that reference a schema, in any dialect read.
const REFERENCES: [&str; 3] = ["$ref", "$dynamicRef", "$recursiveRef"];

/// The base URI the engine reads a schema naming none at.
pub(super) const DEFAULT_BASE: &str = "json-schema:///";

/// What each compile of a subschema of a dialect's meta-schemas weighs,
/// whatever the subschema, by the URI its document starts with: the
/// objects the dialect's meta-schema reaches, its vocabularies included,
/// each once, as jsonschema-rs holds them.
const META_WEIGHTS: [(&str, u64); 5] = [
    ("https://json-schema.org/draft/2020-12/", 123),
    ("https://json-schema.org/draft/2019-09/", 114),
    ("http://json-schema.org/draft-07/", 71),
    ("http://json-schema.org/draft-06/", 68),
    ("http://json-schema.org/draft-04/", 68),
];

/// A schema's objects and arrays, each a node: where it is, what it holds,
/// and what its references reach.
pub(super) struct Reach<'s> {
    nodes: Vec<Node<'s>>,
    index: HashMap<*const Value, usize>,
    /// The URI the engine holds the schema at, when it builds a registry of
    /// it.
    base: Option<String>,
    /// Each reference that names nothing.
    failures: Vec<Failure>,
    /// Each reference that reaches a value that is no schema: the node
    /// writing it, its keyword, and the reference as written.
    no_schema: Vec<(usize, &'static str, String)>,
    /// The base URI of each resource, by the node starting it.
    bases: HashMap<usize, String>,
    /// Each subschema of a meta-schema the engine holds that a reference
    /// reaches, by the object it is.
    held: Vec<Held>,
    held_index: HashMap<*const Value, usize>,
    /// The meta-schemas holding them, by their URI: each a resource apart
    /// from the schema's.
    held_documents: HashMap<String, usize>,
}

/// A reference that names nothing: the node writing it, its keyword, the
/// reference as written, and what the engine says of it.
pub(super) struct Failure {
    node: usize,
    keyword: &'static str,
    pub(super) written: String,
    pub(super) error: ReferencingError,
}

/// A subschema of a meta-schema the engine holds, which a reference of the
/// schema reaches: the engine compiles it in each scope the reference is
/// compiled in.
pub(super) struct Held {
    /// What each compile of it weighs: its dialect's [`META_WEIGHTS`].
    pub(super) weight: u64,
    /// The resource it is in: its meta-schema's, numbered past the schema's
    /// nodes.
    pub(super) resource: usize,
    /// The `$dynamicAnchor` it declares.
    dynamic_anchor: Option<String>,
    /// Whether it declares `$recursiveAnchor: true`.
    recursive_anchor: bool,
}

struct Node<'s> {
    value: &'s Value,
    /// The node holding it and its member's name or item's index.
    parent: Option<(usize, String)>,
    children: Vec<usize>,
    /// Each reference it writes: its keyword, what it reaches, and the URI
    /// it names, resolved against the node's base URI.
    references: Vec<(&'static str, Reached, Option<String>)>,
    /// What `#` reaches from it, where it writes a `$recursiveRef`: the
    /// root of its resource, which Python's reading takes the reference to
    /// name, whatever it names.
    resource_root: Option<Reached>,
    /// The node starting the resource it is in: the root, or the innermost
    /// object holding it whose `$id` gives it another base URI.
    resource: usize,
    /// The length of its JSON pointer from the schema's root, as the engine
    /// writes it: in characters, `~` and `/` escaped.
    pointer_length: u64,
}

/// What `segment` adds to a JSON pointer: its `/`, then itself, `~` and `/`
/// escaped, in characters.
fn escaped(segment: &str) -> u64 {
    let escapes = segment.matches(['~', '/']).count();
    u64::try_from(1 + segment.chars().count() + escapes).unwrap_or(u64::MAX)
}

/// The document `uri` names: `uri` without its fragment.
fn document(uri: &str) -> &str {
    uri.split_once('#').map_or(uri, |(document, _)| document)
}

/// What a reference reaches.
#[derive(Clone, Copy)]
pub(super) enum Reached {
    /// A member of the schema.
    Node(usize),
    /// A subschema of a meta-schema the engine holds ([`Reach::held`]).
    Held(usize),
    /// A document not held, or what is no subschema of a meta-schema.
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
        reach.resolve(draft, schema, &[]);
        let named = reach.dynamically_named();
        if named.is_empty() {
            return reach;
        }
        // The engine is given what a dynamic reference names as a `$ref`
        // too ([`super::adapted`]): its registry retrieves those documents.
        let mut retrieved = Self::indexed(schema);
        if retrieved.resolve(draft, schema, &named) {
            return retrieved;
        }
        reach
    }

    /// The documents outside the schema that a `$dynamicRef` or
    /// `$recursiveRef` the registry did not resolve names: not the Draft 3
    /// meta-schema, which the retriever refuses and the engine, refusing a
    /// subschema read that names it, is never given.
    fn dynamically_named(&self) -> Vec<String> {
        let mut named: Vec<String> = self
            .failures
            .iter()
            .filter(|failure| failure.keyword != "$ref")
            .filter_map(|failure| self.named(failure.node, failure.keyword))
            .map(|uri| document(uri).to_owned())
            .filter(|named| !is_draft_3(named) && !self.bases.values().any(|base| base == named))
            .collect();
        named.sort();
        named.dedup();
        named
    }

    /// Every object and array of `schema`, a node each, the root first.
    fn indexed(schema: &'s Value) -> Self {
        let mut nodes = vec![Node {
            value: schema,
            parent: None,
            children: Vec::new(),
            references: Vec::new(),
            resource_root: None,
            resource: 0,
            pointer_length: 0,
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
            let above = nodes.get(node).map_or(0, |node| node.pointer_length);
            for (segment, value) in members {
                if !(value.is_object() || value.is_array()) {
                    continue;
                }
                let child = nodes.len();
                let pointer_length = above.saturating_add(escaped(&segment));
                nodes.push(Node {
                    value,
                    parent: Some((node, segment)),
                    children: Vec::new(),
                    references: Vec::new(),
                    resource_root: None,
                    resource: 0,
                    pointer_length,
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
            base: None,
            failures: Vec::new(),
            no_schema: Vec::new(),
            bases: HashMap::new(),
            held: Vec::new(),
            held_index: HashMap::new(),
            held_documents: HashMap::new(),
        }
    }

    /// Resolves each reference of each node with the engine's registry and
    /// resolver, each node read in the resource it is in, the registry also
    /// retrieving the documents `also`; whether it could build it.
    fn resolve(&mut self, draft: Draft, schema: &'s Value, also: &[String]) -> bool {
        let root = draft.create_resource_ref(schema);
        let Ok(base) = jsonschema::uri::from_str(root.id().unwrap_or(DEFAULT_BASE)) else {
            return false;
        };
        let secret = secret();
        let retrieved =
            json!({ "allOf": also.iter().map(|uri| json!({ "$ref": uri })).collect::<Vec<_>>() });
        let registry = Registry::new()
            .retriever(Placeholder::new(secret.clone()))
            .draft(draft)
            .add(base.as_str(), root)
            .and_then(|registry| {
                if also.is_empty() {
                    return Ok(registry);
                }
                registry.add(
                    format!("urn:{secret}"),
                    draft.create_resource_ref(&retrieved),
                )
            })
            .and_then(jsonschema::RegistryBuilder::prepare);
        let Ok(registry) = registry else {
            return false;
        };
        self.base = Some(base.as_str().to_owned());
        let mut pending = vec![(0_usize, registry.resolver(base), 0_usize)];
        while let Some((node, resolver, resource)) = pending.pop() {
            let Some(value) = self.nodes.get(node).map(|node| node.value) else {
                continue;
            };
            let enclosing = resolver.base_uri();
            let resolver = if value.is_object() {
                resolver
                    .in_subresource(draft.create_resource_ref(value))
                    .unwrap_or(resolver)
            } else {
                resolver
            };
            let resource = if node == 0 || resolver.base_uri() != enclosing {
                self.bases
                    .insert(node, document(resolver.base_uri().as_str()).to_owned());
                node
            } else {
                resource
            };
            let mut references = Vec::new();
            let resource_root = value
                .get("$recursiveRef")
                .is_some_and(Value::is_string)
                .then(|| self.in_schema(resolver.lookup("#").ok().map(|target| target.contents())));
            for keyword in REFERENCES {
                let Some(reference) = value.get(keyword).and_then(Value::as_str) else {
                    continue;
                };
                let named =
                    jsonschema::uri::resolve_against(&resolver.base_uri().borrow(), reference)
                        .ok()
                        .map(|uri| uri.as_str().to_owned());
                let reached = match resolver.lookup(reference) {
                    Ok(target) => {
                        let contents = target.contents();
                        if !contents.is_object() && !contents.is_boolean() {
                            self.no_schema.push((node, keyword, reference.to_owned()));
                        }
                        let base = target.resolver().base_uri();
                        self.reached(target.contents(), base.as_str(), &secret)
                    }
                    Err(error) => {
                        self.failures.push(Failure {
                            node,
                            keyword,
                            written: reference.to_owned(),
                            error,
                        });
                        Reached::Nothing
                    }
                };
                references.push((keyword, reached, named));
            }
            if let Some(node) = self.nodes.get_mut(node) {
                node.references = references;
                node.resource_root = resource_root;
                node.resource = resource;
                pending.extend(
                    node.children
                        .iter()
                        .map(|child| (*child, resolver.clone(), resource)),
                );
            }
        }
        true
    }

    /// What a lookup of `#`, which stays in the schema, reaches: the node
    /// of the `contents` it found; nothing when it failed.
    fn in_schema(&self, contents: Option<&Value>) -> Reached {
        match contents {
            Some(contents) => self
                .index
                .get(&std::ptr::from_ref(contents))
                .map_or(Reached::Elsewhere, |target| Reached::Node(*target)),
            None => Reached::Nothing,
        }
    }

    /// What a reference whose lookup found `contents`, at `base`, reaches:
    /// the node of the schema holding them, a subschema of a meta-schema
    /// the engine holds, or a document elsewhere: one not held, whose
    /// placeholder carries `secret`, or what is no object of a meta-schema.
    fn reached(&mut self, contents: &Value, base: &str, secret: &str) -> Reached {
        if let Some(node) = self.node_of(contents) {
            return Reached::Node(node);
        }
        if !contents.is_object() || is_placeholder(secret, contents) {
            return Reached::Elsewhere;
        }
        Reached::Held(self.held_target(contents, base))
    }

    /// The subschema of a meta-schema `contents`, at `base`, as
    /// [`Reach::held`] numbers it: one per object, whatever the references
    /// to it.
    fn held_target(&mut self, contents: &Value, base: &str) -> usize {
        let object = std::ptr::from_ref(contents);
        if let Some(held) = self.held_index.get(&object) {
            return *held;
        }
        let documents = self.held_documents.len();
        let document = *self
            .held_documents
            .entry(document(base).to_owned())
            .or_insert(documents);
        let held = self.held.len();
        // Any other document weighs as 2020-12's, as in Python's reading.
        let weight = META_WEIGHTS
            .iter()
            .find(|(prefix, _)| base.starts_with(prefix))
            .map_or(123, |(_, weight)| *weight);
        self.held.push(Held {
            weight,
            resource: self.nodes.len().saturating_add(document),
            dynamic_anchor: contents
                .get("$dynamicAnchor")
                .and_then(Value::as_str)
                .map(str::to_owned),
            recursive_anchor: contents.get("$recursiveAnchor") == Some(&Value::Bool(true)),
        });
        self.held_index.insert(object, held);
        held
    }

    /// The node holding `value`, a member of the schema.
    pub(super) fn node_of(&self, value: &Value) -> Option<usize> {
        self.index.get(&std::ptr::from_ref(value)).copied()
    }

    /// What the reference `keyword` of the node `node` reaches, when it
    /// writes one.
    pub(super) fn reference(&self, node: usize, keyword: &str) -> Option<Reached> {
        self.nodes.get(node).and_then(|node| {
            node.references
                .iter()
                .find(|(written, _, _)| *written == keyword)
                .map(|(_, reached, _)| *reached)
        })
    }

    /// The URI the reference `keyword` of the node `node` names, resolved
    /// against the node's base URI.
    pub(super) fn named(&self, node: usize, keyword: &str) -> Option<&str> {
        self.nodes.get(node).and_then(|node| {
            node.references
                .iter()
                .find(|(written, _, _)| *written == keyword)
                .and_then(|(_, _, named)| named.as_deref())
        })
    }

    /// The node starting the resource the node `node` is in: the root, or
    /// the innermost object holding it whose `$id` gives it another base
    /// URI.
    pub(super) fn resource(&self, node: usize) -> usize {
        self.nodes.get(node).map_or(0, |node| node.resource)
    }

    /// Whether the reference `keyword` of the node `node` names a document
    /// other than the resource it is in: the engine adds that resource to
    /// the dynamic scope as it follows it, wherever it lands.
    pub(super) fn names_another_document(&self, node: usize, keyword: &str) -> bool {
        let base = self.bases.get(&self.resource(node));
        self.named(node, keyword)
            .is_some_and(|named| base.is_none_or(|base| document(named) != base))
    }

    /// What `#` reaches from the node `node`, when it writes a
    /// `$recursiveRef`.
    pub(super) fn resource_root(&self, node: usize) -> Option<Reached> {
        self.nodes.get(node).and_then(|node| node.resource_root)
    }

    /// Whether an object below the root has a member named `$schema`, data
    /// included.
    pub(super) fn names_a_dialect_below(&self) -> bool {
        self.nodes.iter().skip(1).any(|node| {
            node.value
                .as_object()
                .is_some_and(|members| members.contains_key("$schema"))
        })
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
            for (keyword, reached, _) in references {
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

    /// The length of the JSON pointer of the node `node` in the schema, as
    /// the engine writes it.
    pub(super) fn pointer_length(&self, node: usize) -> u64 {
        self.nodes.get(node).map_or(0, |node| node.pointer_length)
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

    /// The depth's graph: each node's children, and what its references
    /// reach. A `$dynamicRef` may land on any node of a `$dynamicAnchor` of
    /// the name it names, a `$recursiveRef` on the root or any node with
    /// `$recursiveAnchor`, in some dynamic scope: each set of landings is a
    /// node of its own, which the references lead to, so the edges grow
    /// with the references and the anchors, not with their product.
    pub(super) fn graph(&self) -> Graph {
        self.graph_through(|_| true)
    }

    /// The URI the engine holds the schema at, without a fragment; `None`
    /// when the engine cannot build a registry of it.
    pub(super) fn base(&self) -> Option<&str> {
        self.base
            .as_deref()
            .map(|base| base.split_once('#').map_or(base, |(base, _)| base))
    }

    /// The reference sites of a cycle at one place of a result, among
    /// `subschemas`, each with the keyword of `references` it writes and
    /// the URI it names, resolved: a reference that, through references
    /// and the members that apply to the same value, leads back to itself.
    /// A member applied to an object's member or an array's item steps into
    /// the result, which ends such a cycle, and a definition is applied only
    /// where a reference reaches it; any other member counts as applied to
    /// the same value, which may find more of them than the dialect applies,
    /// never fewer.
    pub(super) fn cycle_sites(
        &self,
        subschemas: &[usize],
        references: &[&str],
    ) -> Vec<(usize, &'static str, String)> {
        let graph = self.same_place_graph(subschemas);
        let components = Components::of(&graph);
        let mut sites = Vec::new();
        for &node in subschemas {
            let Some(member) = self.nodes.get(node) else {
                continue;
            };
            for (keyword, reached, named) in &member.references {
                let (Reached::Node(target), Some(named)) = (reached, named) else {
                    continue;
                };
                let landing = graph
                    .edges_of(node)
                    .iter()
                    .filter(|edge| edge.to >= graph.members)
                    .map(|edge| edge.to);
                let cyclic = std::iter::once(*target)
                    .chain(landing)
                    .any(|to| components.same(node, to));
                if references.contains(keyword) && cyclic {
                    sites.push((node, *keyword, named.clone()));
                }
            }
        }
        sites
    }

    /// The depth's graph without the members that step into the result, nor
    /// those no dialect applies: what one place of the result goes through.
    /// `subschemas` tells a subschema from a container of them.
    pub(super) fn same_place_graph(&self, subschemas: &[usize]) -> Graph {
        let applied: HashSet<usize> = subschemas.iter().copied().collect();
        self.graph_through(|child| {
            !self.steps_in(child, &applied) && !self.only_written(child, &applied)
        })
    }

    /// How many ways the schema's dynamic references may bind: one, and one
    /// more for each `$dynamicAnchor` it names, and for a `$recursiveAnchor`
    /// it sets. Up a build, each anchor binds once, at the outermost
    /// resource naming it the build has entered, and the engine compiles a
    /// target again under each binding.
    pub(super) fn bindings(&self) -> usize {
        let mut anchors = HashSet::new();
        let mut recursive = false;
        for node in &self.nodes {
            if let Some(anchor) = node.value.get("$dynamicAnchor").and_then(Value::as_str) {
                anchors.insert(anchor);
            }
            recursive |= node.value.get("$recursiveAnchor") == Some(&Value::Bool(true));
        }
        1 + anchors.len() + usize::from(recursive)
    }

    /// Whether the schema writes one of `keywords` as a member somewhere.
    pub(super) fn writes_any(&self, keywords: &[&str]) -> bool {
        self.nodes.iter().any(|node| {
            node.value.as_object().is_some_and(|members| {
                keywords
                    .iter()
                    .any(|keyword| members.contains_key(*keyword))
            })
        })
    }

    /// Whether a reference names nothing or reaches a value that is no
    /// schema.
    pub(super) fn misses(&self) -> bool {
        !self.failures.is_empty() || !self.no_schema.is_empty()
    }

    /// Each reference that names nothing among those of `keywords` the
    /// nodes `among` write, by the words the engine says of it, and the
    /// reference as written.
    pub(super) fn failures_among(
        &self,
        among: &HashSet<usize>,
        keywords: &[&str],
    ) -> Vec<(String, String)> {
        self.failures
            .iter()
            .filter(|failure| among.contains(&failure.node) && keywords.contains(&failure.keyword))
            .map(|failure| (failure.error.to_string(), failure.written.clone()))
            .collect()
    }

    /// The first reference that reaches a value that is no schema among
    /// those of `keywords` the nodes `among` write, as written, in the
    /// order they were resolved.
    pub(super) fn no_schema_among(
        &self,
        among: &HashSet<usize>,
        keywords: &[&str],
    ) -> Option<&str> {
        self.no_schema
            .iter()
            .find(|(node, keyword, _)| among.contains(node) && keywords.contains(keyword))
            .map(|(_, _, written)| written.as_str())
    }

    /// `self`, the reach of a copy of the schema `listed` holds, which keeps
    /// each of its objects and arrays at the same JSON pointer, with the
    /// schema's values: what each node holds as the schema writes it, its
    /// references resolved as in the copy. `None` where the two differ in
    /// shape.
    pub(super) fn with_objects_of<'l>(self, listed: &Reach<'l>) -> Option<Reach<'l>> {
        if self.nodes.len() != listed.nodes.len() {
            return None;
        }
        let nodes = self
            .nodes
            .into_iter()
            .zip(&listed.nodes)
            .map(|(node, written)| Node {
                value: written.value,
                parent: node.parent,
                children: node.children,
                references: node.references,
                resource_root: node.resource_root,
                resource: node.resource,
                pointer_length: node.pointer_length,
            })
            .collect();
        Some(Reach {
            nodes,
            index: listed.index.clone(),
            base: self.base,
            failures: self.failures,
            no_schema: self.no_schema,
            bases: self.bases,
            held: self.held,
            held_index: self.held_index,
            held_documents: self.held_documents,
        })
    }

    /// The first reference that names nothing among those of `keywords`
    /// the nodes `among` write, in the order they were resolved.
    pub(super) fn failure_among(
        &self,
        among: &HashSet<usize>,
        keywords: &[&str],
    ) -> Option<&Failure> {
        self.failures
            .iter()
            .find(|failure| among.contains(&failure.node) && keywords.contains(&failure.keyword))
    }

    /// The subschema of a meta-schema `held` numbers.
    pub(super) fn held(&self, held: usize) -> Option<&Held> {
        self.held.get(held)
    }

    /// The `$dynamicAnchor` the subschema `reached` declares.
    pub(super) fn dynamic_anchor(&self, reached: Reached) -> Option<&str> {
        match reached {
            Reached::Node(node) => self.value(node)?.get("$dynamicAnchor")?.as_str(),
            Reached::Held(held) => self.held(held)?.dynamic_anchor.as_deref(),
            Reached::Elsewhere | Reached::Nothing => None,
        }
    }

    /// Whether the subschema `reached` declares `$recursiveAnchor: true`.
    pub(super) fn recursive_anchor(&self, reached: Reached) -> bool {
        match reached {
            Reached::Node(node) => self
                .value(node)
                .is_some_and(|value| value.get("$recursiveAnchor") == Some(&Value::Bool(true))),
            Reached::Held(held) => self.held(held).is_some_and(|held| held.recursive_anchor),
            Reached::Elsewhere | Reached::Nothing => false,
        }
    }

    /// Whether the member `node` is one a subschema writes and no dialect
    /// applies, its definitions or its `contentSchema`: only a reference
    /// applies what it holds. A dependent schema of that name is applied.
    fn only_written(&self, node: usize, subschemas: &HashSet<usize>) -> bool {
        const ONLY_WRITTEN: [&str; 3] = ["$defs", "definitions", "contentSchema"];
        self.nodes
            .get(node)
            .and_then(|node| node.parent.as_ref())
            .is_some_and(|(holder, key)| {
                subschemas.contains(holder)
                    && !self.holds_dependents(*holder, subschemas)
                    && ONLY_WRITTEN.contains(&key.as_str())
            })
    }

    /// Whether the member `node` maps dependent schemas, which apply to the
    /// value of the subschema holding it, whatever each is named: a
    /// reference may reach it as a subschema too.
    fn holds_dependents(&self, node: usize, subschemas: &HashSet<usize>) -> bool {
        self.nodes
            .get(node)
            .and_then(|node| node.parent.as_ref())
            .is_some_and(|(holder, key)| {
                subschemas.contains(holder)
                    && ["dependentSchemas", "dependencies"].contains(&key.as_str())
            })
    }

    /// Whether the member `node` applies to an object's member or an
    /// array's item of the value the subschema holding it applies to: the
    /// schema of a property or of the further properties, of items or of
    /// an item, of a contained item, of property names. `subschemas` tells
    /// a subschema from a container of them (`properties`, `prefixItems`).
    fn steps_in(&self, node: usize, subschemas: &HashSet<usize>) -> bool {
        const VALUE_STEPS: [&str; 7] = [
            "additionalProperties",
            "additionalItems",
            "contains",
            "unevaluatedItems",
            "unevaluatedProperties",
            "propertyNames",
            "items",
        ];
        const HOLDERS: [&str; 4] = ["properties", "patternProperties", "prefixItems", "items"];
        let Some((holder, key)) = self.nodes.get(node).and_then(|node| node.parent.as_ref()) else {
            return false;
        };
        if subschemas.contains(holder) && !self.holds_dependents(*holder, subschemas) {
            let is_object = self
                .nodes
                .get(node)
                .is_some_and(|node| node.value.is_object());
            return is_object && VALUE_STEPS.contains(&key.as_str());
        }
        self.nodes
            .get(*holder)
            .and_then(|holder| holder.parent.as_ref())
            .is_some_and(|(above, key)| {
                subschemas.contains(above) && HOLDERS.contains(&key.as_str())
            })
    }

    /// The depth's graph, children kept as `keep` says.
    fn graph_through(&self, keep: impl Fn(usize) -> bool) -> Graph {
        let mut graph = Graph::with_members(self.nodes.len());
        let mut dynamic: HashMap<&str, usize> = HashMap::new();
        let mut recursive = None;
        // The name each reference gives its target, as the engine tells
        // them apart: by the JSON pointer of its fragment, or by none.
        let mut names: HashMap<&str, usize> = HashMap::from([("", LANDING + 1)]);
        for node in &self.nodes {
            let mut edges: Vec<Edge> = node
                .children
                .iter()
                .filter(|child| keep(**child))
                .map(|child| Edge::child(*child))
                .collect();
            for (keyword, reached, _) in &node.references {
                match reached {
                    Reached::Node(target) => {
                        let pointer = node
                            .value
                            .get(*keyword)
                            .and_then(Value::as_str)
                            .and_then(|reference| reference.split_once('#'))
                            .map(|(_, fragment)| fragment)
                            .filter(|fragment| fragment.starts_with('/'))
                            .unwrap_or("");
                        let next = names.len() + LANDING + 1;
                        let name = *names.entry(pointer).or_insert(next);
                        edges.push(Edge::reference(*target, name));
                    }
                    Reached::Held(_) | Reached::Elsewhere => graph.elsewhere = true,
                    Reached::Nothing => {}
                }
                let landings = match *keyword {
                    "$dynamicRef" => node
                        .value
                        .get("$dynamicRef")
                        .and_then(Value::as_str)
                        .and_then(|reference| reference.rsplit_once('#'))
                        .map(|(_, anchor)| {
                            *dynamic.entry(anchor).or_insert_with(|| graph.landings())
                        }),
                    "$recursiveRef" => Some(*recursive.get_or_insert_with(|| graph.landings())),
                    _ => None,
                };
                edges.extend(landings.map(Edge::child));
            }
            graph.push(edges);
        }
        for (id, node) in self.nodes.iter().enumerate() {
            if let Some(set) = node
                .value
                .get("$dynamicAnchor")
                .and_then(Value::as_str)
                .and_then(|anchor| dynamic.get(anchor))
            {
                graph.land(*set, id);
            }
            if let Some(set) = recursive
                && (id == 0 || node.value.get("$recursiveAnchor") == Some(&Value::Bool(true)))
            {
                graph.land(set, id);
            }
        }
        graph.heights = self.heights();
        graph
    }

    /// How deep each node's members nest under it, in nodes: 0 for one
    /// that holds no object or array.
    fn heights(&self) -> Vec<usize> {
        // A node's children come after it.
        let mut heights = vec![0_usize; self.nodes.len()];
        for (id, node) in self.nodes.iter().enumerate().rev() {
            let height = node
                .children
                .iter()
                .filter_map(|child| heights.get(*child))
                .map(|height| height + 1)
                .max()
                .unwrap_or(0);
            if let Some(slot) = heights.get_mut(id) {
                *slot = height;
            }
        }
        heights
    }
}

/// An edge of the depth's graph: to a child, or to what a reference
/// reaches, which costs a level of its own.
#[derive(Clone, Copy, Debug)]
pub(super) struct Edge {
    pub(super) to: usize,
    pub(super) reference: bool,
    /// How the reference names its target: the engine enters a target
    /// once up a build for each name; none for a child.
    pub(super) name: usize,
}

/// The name of a landing set's edges.
const LANDING: usize = 1;

impl Edge {
    fn child(to: usize) -> Self {
        Self {
            to,
            reference: false,
            name: 0,
        }
    }

    fn reference(to: usize, name: usize) -> Self {
        Self {
            to,
            reference: true,
            name,
        }
    }
}

/// What the depth is counted on: the schema's members, each one's edges
/// in one list, then the sets a dynamic reference lands in, with theirs;
/// how deep each member's own members nest; whether a reference reaches
/// another document.
#[derive(Debug, Default)]
pub(super) struct Graph {
    /// Where each member's edges start in [`edges`](Self::edges), and,
    /// last, their end.
    pub(super) offsets: Vec<usize>,
    pub(super) edges: Vec<Edge>,
    /// The schema's members are the first nodes; a landing set is none.
    pub(super) members: usize,
    pub(super) heights: Vec<usize>,
    pub(super) elsewhere: bool,
    /// The landing sets' edges, by set, added after the members'.
    landing: Vec<Vec<Edge>>,
}

impl Graph {
    fn with_members(members: usize) -> Self {
        Self {
            offsets: vec![0],
            members,
            ..Self::default()
        }
    }

    /// A new set of landings: its node's id.
    fn landings(&mut self) -> usize {
        self.landing.push(Vec::new());
        self.members + self.landing.len() - 1
    }

    /// Adds `node` to the landings `set`.
    fn land(&mut self, set: usize, node: usize) {
        if let Some(edges) = set
            .checked_sub(self.members)
            .and_then(|index| self.landing.get_mut(index))
        {
            edges.push(Edge::reference(node, LANDING));
        }
    }

    /// The next member's edges.
    fn push(&mut self, edges: Vec<Edge>) {
        self.edges.extend(edges);
        self.offsets.push(self.edges.len());
    }

    /// How many nodes the graph has, landing sets included.
    pub(super) fn nodes(&self) -> usize {
        self.members + self.landing.len()
    }

    /// The edges of `node`.
    pub(super) fn edges_of(&self, node: usize) -> &[Edge] {
        if node < self.members {
            let start = self.offsets.get(node).copied().unwrap_or(0);
            let end = self.offsets.get(node + 1).copied().unwrap_or(start);
            self.edges.get(start..end).unwrap_or_default()
        } else {
            self.landing
                .get(node - self.members)
                .map_or(&[], Vec::as_slice)
        }
    }

    /// How deep the members of `node` nest under it; none under a landing
    /// set.
    pub(super) fn height(&self, node: usize) -> usize {
        self.heights.get(node).copied().unwrap_or(0)
    }
}
