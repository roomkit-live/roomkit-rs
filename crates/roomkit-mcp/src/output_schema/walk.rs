//! How often jsonschema-rs compiles an MCP tool's output schema's
//! subschemas (RFC §21.2), as roomkit's `tools/_mcp_schema_walk.py` counts.
//!
//! jsonschema-rs compiles a reference's target once for each dynamic scope
//! that reaches it: the resources a reference left on its way, in order.
//! Resources referencing one another, two by two over a few levels, double
//! the scopes at each level, with no gathering anywhere. So the reading
//! walks the schema as jsonschema-rs compiles it, and counts:
//!
//! - a compile is of a reference's target, resolved where the reference is
//!   written, named by its subschema and, for a JSON pointer, that pointer
//!   as written: one target named two ways compiles twice. It compiles the
//!   subschemas the target applies, in the order the schema writes them,
//!   each reference as it comes;
//! - a `$recursiveRef` other than `#`, and a `$dynamicRef` naming a
//!   document (its value not starting with `#`), also compile what they
//!   name, as a `$ref` written there with the same value does: the engine
//!   is given one ([`super::adapted`]);
//! - a reference adds the resource it is written in to the scope when it
//!   lands in another resource or names another document, or when the scope
//!   is empty; a subschema starting another resource adds the one applying
//!   it, unless it heads the scope already. The root compiles in the empty
//!   scope, as the target of a reference to it;
//! - a target is compiled once per scope; one reached again while it
//!   compiles, in a scope binding no dynamic anchor name its own did not,
//!   closes a cycle and compiles nothing;
//! - a `$dynamicRef` whose target declares its anchor lands on the
//!   outermost declarer in its resource and the scope, and adds its resource
//!   to the scope only when it lands in another one and declares a name the
//!   scope does not; a `$recursiveRef` to a `$recursiveAnchor: true` lands
//!   on the outermost resource in the scope whose root declares it, or on
//!   its target where none does.
//!
//! Each compile of a subschema beyond its first adds its weight: what
//! compiling it weighs (`cost`'s node weight), plus what its gatherings
//! count; its first compile adds what building its locations weighs
//! ([`Subschema::located`]). A subschema of a document other than the
//! schema adds its weight at each compile, the first too. A schema
//! declaring dynamic anchors also adds, for each scope the walk makes, the
//! anchor names it binds; for each dynamic resolution, the resources it
//! searches; and for each landing in another resource, the names the
//! reference's own declares: the work of comparing and resolving them,
//! which keeps the walk's own work within the count.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::rc::Rc;

/// The anchor name a `$recursiveRef` resolves by: `$recursiveAnchor: true`.
pub(super) const RECURSIVE: &str = "";

/// The empty scope.
const EMPTY: usize = 0;

/// What jsonschema-rs compiles with a subschema, in the order it does.
pub(super) enum Step {
    /// A subschema it applies.
    Child(usize),
    /// A reference it writes.
    Reference(Reference),
}

/// A reference as jsonschema-rs compiles it: the subschema it names, how,
/// and whether it resolves in the dynamic scope.
pub(super) struct Reference {
    pub(super) target: usize,
    /// Its fragment when a JSON pointer: a target named another way is
    /// another target to jsonschema-rs, compiled apart.
    pub(super) pointer: Option<String>,
    /// Whether it names a document other than the resource it is written in.
    pub(super) other_document: bool,
    /// The dynamic anchor it resolves by, [`RECURSIVE`] for
    /// `$recursiveRef`; `None` for a reference resolved where it is written.
    pub(super) anchor: Option<String>,
}

/// Where dynamic references may land.
#[derive(Default)]
pub(super) struct Anchors {
    /// The dynamic anchors each resource declares, by name; [`RECURSIVE`]
    /// for `$recursiveAnchor: true` at its root.
    pub(super) declared: HashMap<usize, BTreeSet<String>>,
    /// The node declaring each resource's dynamic anchor of a name.
    pub(super) declarers: HashMap<usize, HashMap<String, usize>>,
}

/// A subschema as jsonschema-rs compiles it: the resource it is written in
/// (the root, or a subschema whose `$id` starts one), and its steps.
#[derive(Default)]
pub(super) struct Subschema {
    pub(super) resource: usize,
    pub(super) steps: Vec<Step>,
    /// Whether it is a subschema of a document other than the schema, one
    /// jsonschema-rs holds (a dialect's meta-schemas): it weighs at each
    /// compile, the first too.
    pub(super) held: bool,
    /// What building its locations weighs (`cost`'s `located`), which its
    /// first compile adds too.
    pub(super) located: u64,
}

/// What a walk compiles: each node's subschema, the root first, and where
/// its dynamic references may land.
#[derive(Default)]
pub(super) struct Compiled {
    pub(super) subschemas: Vec<Subschema>,
    pub(super) anchors: Anchors,
}

/// What compiling the subschemas beyond once each costs, as jsonschema-rs
/// compiles them, each weighing as `weights` says; past `limit`, any count
/// past it.
pub(super) fn recompiles(compiled: &Compiled, weights: &[u64], limit: u64) -> u64 {
    Walk::new(compiled, weights, limit).run()
}

/// The subschemas jsonschema-rs compiles, in every scope the walk makes,
/// each dynamic reference's landing included: one where no dynamic scope
/// holds it is no landing. Past `limit` compiles, those met so far.
pub(super) fn met(compiled: &Compiled, limit: u64) -> HashSet<usize> {
    let weights = vec![1; compiled.subschemas.len()];
    let mut walk = Walk::new(compiled, &weights, limit);
    walk.walk();
    walk.seen
}

/// A compile's target: its subschema and the pointer naming it, if any.
type Target<'a> = (usize, Option<&'a str>);

/// A subschema compiling: where it is, in what scope, its next step, and
/// the target it compiles, when it starts one.
struct Frame<'a> {
    node: usize,
    scope: usize,
    step: usize,
    target: Option<Target<'a>>,
}

/// The walk, each compile's subschemas on a stack of their own.
struct Walk<'a> {
    compiled: &'a Compiled,
    weights: &'a [u64],
    limit: u64,
    count: u64,
    /// Scopes, interned: each the scope it extends, the resource it adds,
    /// and the anchor names it binds.
    parent: Vec<usize>,
    head: Vec<Option<usize>>,
    bound: Vec<Rc<BTreeSet<&'a str>>>,
    interned: HashMap<(usize, usize), usize>,
    done: HashSet<(Target<'a>, usize)>,
    compiling: HashMap<Target<'a>, Vec<usize>>,
    seen: HashSet<usize>,
}

impl<'a> Walk<'a> {
    fn new(compiled: &'a Compiled, weights: &'a [u64], limit: u64) -> Self {
        Self {
            compiled,
            weights,
            limit,
            count: 0,
            parent: vec![EMPTY],
            head: vec![None],
            bound: vec![Rc::default()],
            interned: HashMap::new(),
            done: HashSet::new(),
            compiling: HashMap::new(),
            // A subschema of a document other than the schema weighs at
            // each compile, the first too.
            seen: compiled
                .subschemas
                .iter()
                .enumerate()
                .filter_map(|(at, subschema)| subschema.held.then_some(at))
                .collect(),
        }
    }

    fn run(mut self) -> u64 {
        self.walk();
        self.count
    }

    /// Compiles the root, and what it compiles, until done or past the
    /// limit.
    fn walk(&mut self) {
        let root: Target<'a> = (0, None);
        let entered = self.push(EMPTY, self.resource(0));
        self.done.insert((root, entered));
        self.compiling.insert(root, vec![entered]);
        let mut stack = vec![Frame {
            node: 0,
            scope: EMPTY,
            step: 0,
            target: Some(root),
        }];
        self.visit(0);
        while self.count <= self.limit {
            let Some(frame) = stack.last_mut() else {
                break;
            };
            let (node, scope) = (frame.node, frame.scope);
            let Some(step) = self.steps(node).get(frame.step) else {
                let target = stack.pop().and_then(|done| done.target);
                if let Some(compiling) = target.and_then(|target| self.compiling.get_mut(&target)) {
                    compiling.pop();
                }
                continue;
            };
            frame.step += 1;
            if let Some(next) = self.next(node, scope, step) {
                self.visit(next.node);
                stack.push(next);
            }
        }
    }

    /// What `step`, taken by `node` compiling in `scope`, compiles: a
    /// subschema it applies, or a reference's target, unless it is compiled
    /// in that scope already or closes a cycle.
    fn next(&mut self, node: usize, scope: usize, step: &'a Step) -> Option<Frame<'a>> {
        let (node, scope, target) = match step {
            Step::Child(child) => (*child, self.descend(node, *child, scope), None),
            Step::Reference(reference) => {
                let (target, entered) = self.land(node, scope, reference);
                if !self.enter(target, entered) {
                    return None;
                }
                (target.0, entered, Some(target))
            }
        };
        Some(Frame {
            node,
            scope,
            step: 0,
            target,
        })
    }

    fn steps(&self, node: usize) -> &'a [Step] {
        let compiled = self.compiled;
        compiled
            .subschemas
            .get(node)
            .map_or(&[], |subschema| subschema.steps.as_slice())
    }

    fn resource(&self, node: usize) -> usize {
        self.compiled
            .subschemas
            .get(node)
            .map_or(usize::MAX, |subschema| subschema.resource)
    }

    fn bound(&self, scope: usize) -> Option<&BTreeSet<&'a str>> {
        self.bound.get(scope).map(Rc::as_ref)
    }

    fn visit(&mut self, node: usize) {
        let weight = if self.seen.insert(node) {
            // Its locations weigh at its first compile too.
            self.compiled
                .subschemas
                .get(node)
                .map_or(0, |subschema| subschema.located)
        } else {
            self.weights.get(node).copied().unwrap_or(1)
        };
        self.count = self.count.saturating_add(weight);
    }

    /// Whether `target` compiles in `scope`: not compiled there yet, nor
    /// closing a cycle on itself.
    fn enter(&mut self, target: Target<'a>, scope: usize) -> bool {
        if self.done.contains(&(target, scope)) {
            return false;
        }
        let binds = self.bound(scope).map_or(0, BTreeSet::len);
        let compiling = self.compiling.entry(target).or_default();
        // The innermost compile of it binds the most names of those under way.
        if let Some(inner) = compiling.last()
            && self.bound.get(*inner).map_or(0, |bound| bound.len()) == binds
        {
            return false;
        }
        compiling.push(scope);
        self.done.insert((target, scope));
        true
    }

    /// The scope `child`, applied by `node`, compiles in.
    fn descend(&mut self, node: usize, child: usize, scope: usize) -> usize {
        let here = self.resource(node);
        if self.resource(child) == here || self.head.get(scope).copied().flatten() == Some(here) {
            return scope;
        }
        self.push(scope, here)
    }

    /// Where `reference`, written in `node`, lands, and in what scope.
    fn land(&mut self, node: usize, scope: usize, reference: &'a Reference) -> (Target<'a>, usize) {
        let here = self.resource(node);
        let Some(anchor) = reference.anchor.as_deref() else {
            let leaves = self.resource(reference.target) != here || reference.other_document;
            let target = (reference.target, reference.pointer.as_deref());
            return (target, self.moved(scope, here, leaves));
        };
        let mut searched = Vec::new();
        if anchor != RECURSIVE {
            searched.push(here);
        }
        searched.extend(self.scope(scope));
        let resolving = u64::try_from(searched.len()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(resolving);
        let (mut landing, mut found) = (reference.target, None);
        for resource in searched {
            // Innermost first: the last found is the outermost.
            let declarer = self.compiled.anchors.declarers.get(&resource);
            if let Some(declarer) = declarer.and_then(|named| named.get(anchor)) {
                (landing, found) = (*declarer, Some(resource));
            }
        }
        if anchor == RECURSIVE {
            let leaves = self.resource(landing) != here;
            return ((landing, None), self.moved(scope, here, leaves));
        }
        let landed = found.unwrap_or_else(|| self.resource(reference.target));
        let leaves = landed != here && self.binds_more(scope, here);
        ((landing, None), self.moved(scope, here, leaves))
    }

    /// Whether `resource` declares a dynamic anchor name `scope` does not
    /// bind; each name it declares counted, as compared.
    fn binds_more(&mut self, scope: usize, resource: usize) -> bool {
        let compiled = self.compiled;
        let Some(declared) = compiled.anchors.declared.get(&resource) else {
            return false;
        };
        let compared = u64::try_from(declared.len()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(compared);
        let bound = self.bound(scope);
        declared
            .iter()
            .any(|name| !bound.is_some_and(|bound| bound.contains(name.as_str())))
    }

    fn moved(&mut self, scope: usize, here: usize, leaves: bool) -> usize {
        if scope == EMPTY || leaves {
            self.push(scope, here)
        } else {
            scope
        }
    }

    /// The resources of `scope`, innermost first.
    fn scope(&self, mut scope: usize) -> Vec<usize> {
        let mut resources = Vec::new();
        while scope != EMPTY {
            let (Some(Some(head)), Some(parent)) = (self.head.get(scope), self.parent.get(scope))
            else {
                break;
            };
            resources.push(*head);
            scope = *parent;
        }
        resources
    }

    /// `scope` with `resource` added, interned.
    fn push(&mut self, scope: usize, resource: usize) -> usize {
        if let Some(pushed) = self.interned.get(&(scope, resource)) {
            return *pushed;
        }
        let compiled = self.compiled;
        let mut bound = self.bound.get(scope).cloned().unwrap_or_default();
        if let Some(declared) = compiled.anchors.declared.get(&resource)
            && declared.iter().any(|name| !bound.contains(name.as_str()))
        {
            let mut binds = (*bound).clone();
            binds.extend(declared.iter().map(String::as_str));
            bound = Rc::new(binds);
        }
        let pushed = self.parent.len();
        self.parent.push(scope);
        self.head.push(Some(resource));
        let binds = u64::try_from(bound.len()).unwrap_or(u64::MAX);
        self.count = self.count.saturating_add(binds);
        self.bound.push(bound);
        self.interned.insert((scope, resource), pushed);
        pushed
    }
}
