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
//! applies itself again) count all their levels on a path; checking a
//! result against them goes through them again for each level the result
//! nests.

use serde_json::Value;

use super::reach::Graph;

/// The levels a reading, or a check, may take: past it the schema is
/// invalid, as it nests too deep to be read. A reference chain of 50,000
/// links takes 100,000; a 4 MiB message, the most a server sends, holds
/// about 120,000.
pub(super) const LIMIT: usize = 100_000;

/// Up to this many levels a reading runs on the caller's thread, whose
/// stack is the host's: well within a runtime's default thread.
const INLINE: usize = 1_000;

/// The stack of the thread a deeper reading runs on: [`LIMIT`] levels of
/// the engine, built without optimization, with room to spare. Only the
/// pages a reading touches are mapped.
const STACK: usize = 128 << 20;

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
    /// The most levels members that reach one another through references
    /// take, none when none do: what a check goes through again at each
    /// level of the result.
    cycle: usize,
    /// Whether a reference reaches a meta-schema or a document not held.
    elsewhere: bool,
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
            let mut weight = members.len();
            let mut cyclic = false;
            let mut beyond = 0_usize;
            let reach = |node: usize| components.of_node.get(node).copied().unwrap_or(component);
            for &node in members {
                for &child in graph.children.get(node).into_iter().flatten() {
                    let reached = reach(child);
                    if reached != component {
                        beyond = beyond.max(longest.get(reached).copied().unwrap_or(0));
                    }
                }
                for &target in graph.references.get(node).into_iter().flatten() {
                    let reached = reach(target);
                    if reached == component {
                        weight = weight.saturating_add(1);
                        cyclic = true;
                    } else {
                        let further = longest.get(reached).copied().unwrap_or(0);
                        beyond = beyond.max(further.saturating_add(1));
                    }
                }
            }
            if cyclic {
                cycle = cycle.max(weight);
            }
            if let Some(slot) = longest.get_mut(component) {
                *slot = weight.saturating_add(beyond);
            }
        }
        Self {
            levels: longest.iter().copied().max().unwrap_or(0),
            cycle,
            elsewhere: graph.elsewhere,
        }
    }

    /// The levels reading the schema takes at most.
    pub(super) fn reading(self) -> usize {
        if self.elsewhere {
            self.levels.saturating_add(ELSEWHERE)
        } else {
            self.levels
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

/// The strongly connected components of a graph: the members of each, in
/// the order Tarjan's algorithm closes them, each after those it reaches.
struct Components {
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
    /// the schema's references chain.
    fn of(graph: &Graph) -> Self {
        let nodes = graph.children.len();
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
            // Each frame: a node and the successors it has left to visit.
            let mut frames = vec![(start, successors(graph, start))];
            tarjan.visit(start);
            while let Some((node, pending)) = frames.last_mut() {
                let node = *node;
                if let Some(successor) = pending.pop() {
                    if tarjan.unseen(successor) {
                        tarjan.visit(successor);
                        frames.push((successor, successors(graph, successor)));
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

/// What `node` leads to: its children and what its references reach.
fn successors(graph: &Graph, node: usize) -> Vec<usize> {
    let children = graph.children.get(node).into_iter().flatten();
    let references = graph.references.get(node).into_iter().flatten();
    children.chain(references).copied().collect()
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
/// else on a thread of its own with a stack for [`LIMIT`] levels.
///
/// # Errors
///
/// Why `work` did not run to its end there: no thread could be started
/// for it, or it panicked.
pub(super) fn within<R: Send>(
    levels: usize,
    work: impl FnOnce() -> R + Send,
) -> Result<R, &'static str> {
    if inline(levels) {
        return Ok(work());
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("roomkit-mcp-output-schema".to_owned())
            .stack_size(STACK)
            .spawn_scoped(scope, work)
            .map_err(|_| "no thread could be started to read it")?
            .join()
            .map_err(|_| "its reading panicked")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reading that panics on its own thread says so, not that the
    /// schema nests too deep.
    #[test]
    fn a_reading_that_panics_on_its_thread_says_so() {
        let failed: Result<(), _> = within(INLINE + 1, || panic!("the engine failed"));
        assert_eq!(failed, Err("its reading panicked"));
    }
}
