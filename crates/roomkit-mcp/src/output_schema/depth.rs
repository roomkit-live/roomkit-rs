//! How deep the engine goes reading a schema and checking a result against
//! it, bounded before it goes there. The engine builds a validator, checks
//! a result and drops the validator by recursion: a server's schema whose
//! references chain far, sent within a message's bound, would overflow the
//! stack of the thread reading it, which ends the process. The reference
//! implementation's reading fails such a schema as Python's stack runs out
//! (`RecursionError`); this one bounds the depth from what the schema
//! writes and what its references reach ([`super::reach`]), and runs a deep
//! reading on a thread with a stack of its own.
//!
//! The depth is the longest path through the schema's members and what its
//! references reach, in levels: one for each member on the path, one more
//! for each reference followed, a reference's target compiled once along a
//! path. Members that reach one another through references (a schema that
//! applies itself again) form a cycle, which the engine guards: on one
//! level of the result it enters each target of the cycle's references
//! once at most, and walks the members under that target, so a cycle
//! costs, on one level of the result, the members under where the path
//! enters it, plus, for each target of its references, the members under
//! it and one. A check goes through a cycle again for each level the
//! result nests.

use std::collections::HashSet;

use serde_json::Value;

use super::reach::Graph;

/// The levels a reading, or a check, may take: past it the schema is
/// invalid, as it nests too deep to be read. A reference chain of 50,000
/// links takes 100,000; a 4 MiB message, the most a server sends, holds
/// about 120,000.
pub(super) const LIMIT: usize = 100_000;

/// The stack a level may take: a level of nesting the engine reads, built
/// without optimization, takes about 4 KiB at most (a `not` in a `not`, an
/// `if`'s `then`, `items`), a reference followed about 0.3 KiB.
const LEVEL: usize = 6 << 10;

/// Up to this many levels a reading runs on the caller's thread, whose
/// stack is the host's: 768 KiB at most, well within a runtime's default
/// thread of 2 MiB.
const INLINE: usize = 128;

/// What the engine takes on a thread of its own besides its levels.
const BASE: usize = 4 << 20;

/// How many references within one another the engine builds the targets
/// of before it defers one (jsonschema's `MAX_NESTED_REF_COMPILATIONS`).
const NESTED_TARGETS: usize = 8;

/// What reading a meta-schema, or a placeholder, a schema references adds.
const ELSEWHERE: usize = 64;

/// What a meta-schema a schema references adds to each level of a result
/// checked against it: the 2020-12 meta-schema applies itself again at
/// each level, through a few of its own.
const META: usize = 32;

/// How deep a schema's reading goes.
#[derive(Clone, Copy, Debug)]
pub(super) struct Depth {
    /// The longest path through the schema, in levels.
    levels: usize,
    /// The most levels a cycle takes on one level of the result, none
    /// without a cycle: what a check goes through again at each level of
    /// the result.
    cycle: usize,
    /// Whether a reference reaches a meta-schema or a document not held.
    elsewhere: bool,
    /// How deep the schema's members nest under its root.
    height: usize,
}

impl Depth {
    /// The depth of the schema whose members and references `graph`
    /// holds.
    pub(super) fn of(graph: &Graph) -> Self {
        let components = Components::of(graph);
        let mut longest = vec![0_usize; components.members.len()];
        let mut cycle = 0_usize;
        // Tarjan's algorithm closes each component after those it reaches.
        for (component, members) in components.members.iter().enumerate() {
            let (weight, cyclic) = weight(graph, &components, component, members);
            if cyclic {
                cycle = cycle.max(weight);
            }
            let beyond = members
                .iter()
                .flat_map(|node| graph.edges_of(*node))
                .filter_map(|edge| {
                    let reached = components.of_node.get(edge.to).copied()?;
                    let further = longest.get(reached).copied()?;
                    (reached != component).then(|| further + usize::from(edge.reference))
                })
                .max()
                .unwrap_or(0);
            if let Some(slot) = longest.get_mut(component) {
                *slot = weight.saturating_add(beyond);
            }
        }
        Self {
            levels: longest.iter().copied().max().unwrap_or(0),
            cycle,
            elsewhere: graph.elsewhere,
            height: graph.height(0),
        }
    }

    /// Whether some check of a result, the least deep included, would go
    /// past [`LIMIT`]: then the schema is not built, no check being
    /// possible.
    pub(super) fn too_deep(self) -> bool {
        self.levels.max(self.reading()) > LIMIT
    }

    /// The levels reading the schema takes at most: building the validator
    /// follows at most [`NESTED_TARGETS`] references within one another
    /// before it builds a target later, each the members under it deep, so
    /// a reading goes no deeper than that many times the deepest member,
    /// nor than the longest path.
    pub(super) fn reading(self) -> usize {
        let nested = self
            .height
            .saturating_add(1)
            .saturating_mul(NESTED_TARGETS + 1);
        let levels = self.levels.min(nested);
        if self.elsewhere {
            levels.saturating_add(ELSEWHERE)
        } else {
            levels
        }
    }

    /// The levels checking `result` takes at most: the reading's, and,
    /// where the schema applies itself again, its cycle again for each
    /// level of the result; the engine stops a cycle that goes no deeper
    /// in the result.
    pub(super) fn check(self, result: &Value) -> usize {
        let nesting = nesting(result);
        let again = self.cycle.saturating_mul(nesting);
        let meta = if self.elsewhere {
            META.saturating_mul(nesting.saturating_add(1))
                .saturating_add(ELSEWHERE)
        } else {
            0
        };
        self.levels.saturating_add(again).saturating_add(meta)
    }
}

/// The levels the component `component`, of `members`, takes on a path and
/// on one level of a result, and whether it is a cycle. A member that
/// reaches nothing of its own component is one level, a landing set none;
/// a cycle is the most members under one of its members, plus, for each
/// target of a reference within it, the members under that target and
/// one.
fn weight(
    graph: &Graph,
    components: &Components,
    component: usize,
    members: &[usize],
) -> (usize, bool) {
    let mut targets = HashSet::new();
    let mut cyclic = members.len() > 1;
    for edge in members.iter().flat_map(|node| graph.edges_of(*node)) {
        if components.of_node.get(edge.to) == Some(&component) {
            cyclic = true;
            if edge.reference {
                targets.insert(edge.to);
            }
        }
    }
    if !cyclic {
        let own = members.iter().filter(|node| **node < graph.members).count();
        return (own, false);
    }
    let entry = members
        .iter()
        .map(|node| graph.height(*node))
        .max()
        .unwrap_or(0);
    let walked = targets
        .iter()
        .map(|target| graph.height(*target).saturating_add(1))
        .fold(entry, usize::saturating_add);
    (walked, true)
}

/// The strongly connected components of a graph: the members of each, in
/// the order Tarjan's algorithm closes them, each after those it reaches.
pub(super) struct Components {
    members: Vec<Vec<usize>>,
    of_node: Vec<usize>,
}

/// Tarjan's state.
struct Tarjan {
    order: Vec<usize>,
    low: Vec<usize>,
    on_stack: Vec<bool>,
    stack: Vec<usize>,
    of_node: Vec<usize>,
    members: Vec<Vec<usize>>,
    next: usize,
}

impl Components {
    /// Tarjan's algorithm, without recursion: the graph may be as deep as
    /// the schema's references chain. Each frame holds a node and the index
    /// of the next of its edges to follow.
    pub(super) fn of(graph: &Graph) -> Self {
        let nodes = graph.nodes();
        let mut tarjan = Tarjan {
            order: vec![usize::MAX; nodes],
            low: vec![0; nodes],
            on_stack: vec![false; nodes],
            stack: Vec::new(),
            of_node: vec![usize::MAX; nodes],
            members: Vec::new(),
            next: 0,
        };
        for start in 0..nodes {
            if !tarjan.unseen(start) {
                continue;
            }
            let mut frames = vec![(start, 0_usize)];
            tarjan.visit(start);
            while let Some((node, next)) = frames.last_mut() {
                let node = *node;
                if let Some(edge) = graph.edges_of(node).get(*next) {
                    *next += 1;
                    let successor = edge.to;
                    if tarjan.unseen(successor) {
                        tarjan.visit(successor);
                        frames.push((successor, 0));
                    } else if tarjan.on_stack.get(successor).copied().unwrap_or(false) {
                        let reached = tarjan.order.get(successor).copied().unwrap_or(usize::MAX);
                        tarjan.lower(node, reached);
                    }
                    continue;
                }
                frames.pop();
                if let Some((parent, _)) = frames.last() {
                    let reached = tarjan.low.get(node).copied().unwrap_or(usize::MAX);
                    tarjan.lower(*parent, reached);
                }
                tarjan.close(node);
            }
        }
        Self {
            members: tarjan.members,
            of_node: tarjan.of_node,
        }
    }
}

impl Components {
    /// Whether the nodes `one` and `other` are in one component.
    pub(super) fn same(&self, one: usize, other: usize) -> bool {
        let of = |node: usize| self.of_node.get(node).copied();
        of(one).is_some() && of(one) == of(other)
    }
}

impl Tarjan {
    fn unseen(&self, node: usize) -> bool {
        self.order.get(node).is_some_and(|&seen| seen == usize::MAX)
    }

    /// The first visit of `node`: numbered and stacked.
    fn visit(&mut self, node: usize) {
        if let (Some(order), Some(low), Some(flag)) = (
            self.order.get_mut(node),
            self.low.get_mut(node),
            self.on_stack.get_mut(node),
        ) {
            *order = self.next;
            *low = self.next;
            *flag = true;
        }
        self.next += 1;
        self.stack.push(node);
    }

    /// Lowers `node`'s low-link to `reached` when that is lower.
    fn lower(&mut self, node: usize, reached: usize) {
        if let Some(slot) = self.low.get_mut(node) {
            *slot = (*slot).min(reached);
        }
    }

    /// Closes the component `node` roots, when it roots one.
    fn close(&mut self, node: usize) {
        if self.low.get(node) != self.order.get(node) {
            return;
        }
        let component = self.members.len();
        let mut closed = Vec::new();
        while let Some(member) = self.stack.pop() {
            if let Some(flag) = self.on_stack.get_mut(member) {
                *flag = false;
            }
            if let Some(slot) = self.of_node.get_mut(member) {
                *slot = component;
            }
            closed.push(member);
            if member == node {
                break;
            }
        }
        self.members.push(closed);
    }
}

/// How deep `value` nests.
fn nesting(value: &Value) -> usize {
    let mut deepest = 0_usize;
    let mut pending = vec![(value, 0_usize)];
    while let Some((value, level)) = pending.pop() {
        deepest = deepest.max(level);
        match value {
            Value::Object(members) => {
                pending.extend(members.values().map(|member| (member, level + 1)));
            }
            Value::Array(items) => pending.extend(items.iter().map(|item| (item, level + 1))),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
    deepest
}

/// Whether a reading of `levels` runs on the caller's thread.
pub(super) fn inline(levels: usize) -> bool {
    levels <= INLINE
}

/// Runs `work`, which goes `levels` deep: on this thread when it fits,
/// else on a thread of its own with a stack for those levels ([`LEVEL`]
/// each), of which only the pages the reading touches are mapped.
///
/// # Errors
///
/// Why `work` did not run to its end there: no thread could be started
/// for it ([`Unread::NoThread`]), or it panicked.
pub(super) fn within<R: Send>(levels: usize, work: impl FnOnce() -> R + Send) -> Result<R, Unread> {
    if inline(levels) {
        return Ok(work());
    }
    #[cfg(test)]
    if REFUSE_THREADS.get() {
        return Err(Unread::NoThread);
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("roomkit-mcp-output-schema".to_owned())
            .stack_size(levels.saturating_mul(LEVEL).saturating_add(BASE))
            .spawn_scoped(scope, work)
            .map_err(|_| Unread::NoThread)?
            .join()
            .map_err(|_| Unread::Panicked)
    })
}

#[cfg(test)]
thread_local! {
    /// Whether no thread may be started on this thread's behalf.
    static REFUSE_THREADS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes this thread's deep readings find no thread to run on, as a host
/// out of threads or memory does; for a test.
#[cfg(test)]
pub(super) fn refuse_threads(refuse: bool) {
    REFUSE_THREADS.set(refuse);
}

/// Why a reading did not run to its end on a thread of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unread {
    /// No thread could be started for it: a passing want, which a later
    /// call may not meet.
    NoThread,
    /// It panicked.
    Panicked,
}

impl Unread {
    /// What a message says of it.
    pub(super) fn words(self) -> &'static str {
        match self {
            Self::NoThread => "no thread could be started to read it",
            Self::Panicked => "its reading panicked",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reading that panics on its own thread says so, not that the
    /// schema nests too deep.
    #[test]
    fn a_reading_that_panics_on_its_thread_says_so() {
        let failed: Result<(), _> = within(INLINE + 1, || panic!("the engine failed"));
        assert_eq!(failed, Err(Unread::Panicked));
    }
}
