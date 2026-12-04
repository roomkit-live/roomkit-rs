//! How deep the engine goes reading a schema and checking a result against
//! it, bounded before it goes there, on assumptions that hold whatever the
//! engine inlines. The engine builds a validator, checks a result and drops
//! the validator by recursion: a server's schema whose references chain
//! far, sent within a message's bound, would overflow the stack of the
//! thread reading it, which ends the process. The reference
//! implementation's reading fails such a schema as Python's stack runs out
//! (`RecursionError`); this one reads and checks on a thread of its own,
//! always, with a stack sized from what the schema writes and what its
//! references reach ([`super::reach`]), and refuses a schema whose stack
//! would pass [`CAP`].
//!
//! Levels are counted on the longest path through the schema's members and
//! what its references reach: one for each member on the path, one more for
//! each reference followed. Members that reach one another through
//! references form a cycle. Up a build, the engine enters a target of the
//! cycle once for each name its references give it (a JSON pointer, or
//! none) and each way the dynamic anchors bind, then gives a placeholder;
//! up a check on one place of the result, it follows each reference of the
//! cycle once: the markers of [`super::cycle`] fail a check that goes round,
//! and a reference no marker wraps is on no cycle the check follows. It
//! walks the members under each entry, so a cycle counts, on a path, the
//! members under where the path enters it plus, for each entry, the members
//! under what it enters and one.
//!
//! - A build goes the longest path of the whole schema, twice where a
//!   schema writes `unevaluatedProperties` or `unevaluatedItems`, which
//!   build a tree of their own by following every reference again.
//! - A check goes, at each place of the result, the longest path that stays
//!   at that place (no step into an object's member or an array's item),
//!   once for each level of the result.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::reach::Graph;

/// The stack a build level may take: measured on the engine, built as the
/// running profile is, its worst keyword with a margin. Without
/// optimization: 14.7 KiB for a level of nested `unevaluatedProperties`,
/// 10.5 for `unevaluatedItems`, 9.9 for `additionalProperties`, 4.6 for
/// `not` or `items`. With it: 8.9, 4.5, 3.1, 2.2 and 2.3.
#[cfg(debug_assertions)]
const BUILD_LEVEL: usize = 16 << 10;
#[cfg(not(debug_assertions))]
const BUILD_LEVEL: usize = 10 << 10;

/// The stack a check level may take: at most 1.9 KiB measured, without
/// optimization.
const CHECK_LEVEL: usize = 4 << 10;

/// What the engine takes on its thread besides its levels.
const BASE: usize = 4 << 20;

/// The most stack a reading or a check may reserve: past it the schema
/// nests too deep to be read. Only the pages it touches are mapped, but a
/// schema may touch them all: the cap bounds the memory one check takes.
/// The ordinary schemas measured reserve a few to 42 MiB, built without
/// optimization.
pub(super) const CAP: usize = 256 << 20;

/// What reading a meta-schema, or a placeholder, a schema references adds.
const ELSEWHERE: usize = 64;

/// What a meta-schema a schema references adds to each level of a result
/// checked against it: the 2020-12 meta-schema applies itself again at
/// each level, through a few of its own.
const META: usize = 32;

/// The keywords that build a tree of their own.
pub(super) const UNEVALUATED: [&str; 2] = ["unevaluatedProperties", "unevaluatedItems"];

/// How deep a schema's reading goes.
#[derive(Clone, Copy, Debug)]
pub(super) struct Depth {
    /// The levels a build takes.
    build: usize,
    /// The levels one place of the result takes in a check.
    place: usize,
    /// Whether a reference reaches a meta-schema or a document not held.
    elsewhere: bool,
}

impl Depth {
    /// The depth of the schema whose members and references `whole` holds,
    /// those that stay at one place of the result `place`; `unevaluated`
    /// whether it writes [`UNEVALUATED`].
    pub(super) fn of(whole: &Graph, place: &Graph, unevaluated: bool, bindings: usize) -> Self {
        let elsewhere = whole.elsewhere;
        let again = 1 + usize::from(unevaluated);
        let build = longest(whole, Entries::Targets(bindings)).saturating_mul(again);
        Self {
            build: if elsewhere {
                build.saturating_add(ELSEWHERE)
            } else {
                build
            },
            place: longest(place, Entries::References).saturating_mul(again),
            elsewhere,
        }
    }

    /// The stack building the validator takes, or `None` past [`CAP`].
    pub(super) fn build_stack(self) -> Option<usize> {
        stack(self.build, BUILD_LEVEL)
    }

    /// The stack checking `result` takes, or `None` past [`CAP`].
    pub(super) fn check_stack(self, result: &Value) -> Option<usize> {
        let levels = nesting(result).saturating_add(1);
        let mut check = levels.saturating_mul(self.place.saturating_add(1));
        if self.elsewhere {
            check = check.saturating_add(META.saturating_mul(levels));
        }
        stack(check, CHECK_LEVEL)
    }
}

/// The stack `levels` of `each` take, or `None` past [`CAP`].
fn stack(levels: usize, each: usize) -> Option<usize> {
    let stack = levels.saturating_mul(each).saturating_add(BASE);
    (stack <= CAP).then_some(stack)
}

/// What a path enters again in a cycle.
#[derive(Clone, Copy)]
enum Entries {
    /// Each target, once for each name the references give it and each of
    /// so many bindings: a build.
    Targets(usize),
    /// Each reference, once: a check on one place of the result.
    References,
}

/// The longest path through `graph`, in levels, a cycle's members entered
/// again as `entries` says.
fn longest(graph: &Graph, entries: Entries) -> usize {
    let components = Components::of(graph);
    let mut longest = vec![0_usize; components.members.len()];
    // Tarjan's algorithm closes each component after those it reaches.
    for (component, members) in components.members.iter().enumerate() {
        let weight = weight(graph, &components, component, members, entries);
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
    longest.iter().copied().max().unwrap_or(0)
}

/// The levels the component `component`, of `members`, takes on a path: a
/// member that reaches nothing of its own component one, a landing set
/// none; a cycle the most members under one of its members, plus, for each
/// entry `entries` counts, the members under what it enters and one.
fn weight(
    graph: &Graph,
    components: &Components,
    component: usize,
    members: &[usize],
    entries: Entries,
) -> usize {
    let within = |node: usize| components.of_node.get(node) == Some(&component);
    let cyclic = members.len() > 1
        || members
            .iter()
            .flat_map(|node| graph.edges_of(*node))
            .any(|edge| within(edge.to));
    if !cyclic {
        return members.iter().filter(|node| **node < graph.members).count();
    }
    let entry = members
        .iter()
        .map(|node| graph.height(*node))
        .max()
        .unwrap_or(0);
    let entered = match entries {
        Entries::Targets(bindings) => targets(graph, members, within).saturating_mul(bindings),
        Entries::References => references(graph, members, within),
    };
    entered.saturating_add(entry)
}

/// The members under each target a reference among `members` enters within
/// the cycle, and one, for each name the references give it.
fn targets(graph: &Graph, members: &[usize], within: impl Fn(usize) -> bool) -> usize {
    let targets: HashSet<(usize, usize)> = members
        .iter()
        .flat_map(|node| graph.edges_of(*node))
        .filter(|edge| edge.reference && within(edge.to))
        .map(|edge| (edge.to, edge.name))
        .collect();
    targets
        .iter()
        .map(|(target, _)| graph.height(*target).saturating_add(1))
        .fold(0, usize::saturating_add)
}

/// The members under what each reference of the schema's members among
/// `members` enters within the cycle, and one: a reference to a landing set
/// lands on the deepest of it.
fn references(graph: &Graph, members: &[usize], within: impl Fn(usize) -> bool) -> usize {
    members
        .iter()
        .filter(|node| **node < graph.members)
        .flat_map(|node| graph.edges_of(*node))
        .filter(|edge| within(edge.to))
        .filter_map(|edge| {
            if edge.reference {
                return Some(graph.height(edge.to));
            }
            (edge.to >= graph.members).then(|| {
                graph
                    .edges_of(edge.to)
                    .iter()
                    .map(|landing| graph.height(landing.to))
                    .max()
                    .unwrap_or(0)
            })
        })
        .map(|height| height.saturating_add(1))
        .fold(0, usize::saturating_add)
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
        Self::search(graph.nodes(), |node, index| {
            graph.edges_of(node).get(index).map(|edge| edge.to)
        })
    }

    /// The components of the graph of `nodes` nodes whose `successor` of a
    /// node at an index is the one it gives, until it gives none.
    pub(super) fn search(nodes: usize, successor: impl Fn(usize, usize) -> Option<usize>) -> Self {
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
                if let Some(successor) = successor(node, *next) {
                    *next += 1;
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
    /// The members of each component, each after those it reaches.
    pub(super) fn members(&self) -> &[Vec<usize>] {
        &self.members
    }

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

/// How many readings may run at once, in the whole process: as many as the
/// host runs threads at once.
pub(super) fn readers() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// The readings that may run at once ([`readers`]).
static READERS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(readers())));

/// Waits until a reading may run: the permit it holds while it does. A
/// caller dropped while it waits takes none.
///
/// # Errors
///
/// [`Unread::NoThread`] if the readings' bound is closed, which it never is.
pub(super) async fn reader() -> Result<OwnedSemaphorePermit, Unread> {
    Arc::clone(&READERS)
        .acquire_owned()
        .await
        .map_err(|_| Unread::NoThread)
}

/// Runs `work` on a thread of its own whose stack is `stack`, which the
/// handle joins.
///
/// # Errors
///
/// [`Unread::NoThread`] when no thread could be started.
pub(super) fn spawn(
    stack: usize,
    work: impl FnOnce() + Send + 'static,
) -> Result<std::thread::JoinHandle<()>, Unread> {
    #[cfg(test)]
    if REFUSE_THREADS.get() {
        return Err(Unread::NoThread);
    }
    #[cfg(test)]
    let work = held(stack, work);
    std::thread::Builder::new()
        .name("roomkit-mcp-output-schema".to_owned())
        .stack_size(stack)
        .spawn(work)
        .map_err(|_| Unread::NoThread)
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

#[cfg(test)]
thread_local! {
    /// The hold of the readings this thread starts, for a test.
    static HOLD: std::cell::RefCell<Option<Arc<Hold>>> =
        const { std::cell::RefCell::new(None) };
}

/// The readings a test's thread starts, held before they run: each counted
/// with its stack as its thread is started, which then waits until the hold
/// is released.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Hold {
    state: std::sync::Mutex<Held>,
    changed: std::sync::Condvar,
}

/// What a [`Hold`] has seen.
#[cfg(test)]
#[derive(Default)]
struct Held {
    /// The stack of each reading started.
    started: Vec<usize>,
    finished: usize,
    released: bool,
}

#[cfg(test)]
impl Hold {
    /// Holds the readings this thread starts from now on, until the guard
    /// returned is dropped.
    pub(super) fn readings() -> HoldGuard {
        let hold = Arc::new(Self::default());
        HOLD.set(Some(Arc::clone(&hold)));
        HoldGuard(hold)
    }

    /// The stack of each reading started so far.
    pub(super) fn started(&self) -> Vec<usize> {
        self.state.lock().unwrap().started.clone()
    }

    /// Lets the readings held run, and those started from now on.
    pub(super) fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.changed.notify_all();
    }

    /// Waits until every reading started has run, for at most ten seconds:
    /// how many did.
    pub(super) fn wait_finished(&self) -> usize {
        let state = self.state.lock().unwrap();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, std::time::Duration::from_secs(10), |state| {
                state.finished < state.started.len()
            })
            .unwrap();
        state.finished
    }

    fn start(&self, stack: usize) {
        self.state.lock().unwrap().started.push(stack);
    }

    fn enter(&self) {
        let state = self.state.lock().unwrap();
        drop(
            self.changed
                .wait_while(state, |state| !state.released)
                .unwrap(),
        );
    }

    fn leave(&self) {
        self.state.lock().unwrap().finished += 1;
        self.changed.notify_all();
    }
}

/// Releases its [`Hold`] when dropped, and stops holding this thread's
/// readings.
#[cfg(test)]
pub(super) struct HoldGuard(pub(super) Arc<Hold>);

#[cfg(test)]
impl Drop for HoldGuard {
    fn drop(&mut self) {
        HOLD.set(None);
        self.0.release();
    }
}

/// `work`, held by the hold of this thread, if any.
#[cfg(test)]
fn held(stack: usize, work: impl FnOnce() + Send + 'static) -> impl FnOnce() + Send + 'static {
    let hold = HOLD.with_borrow(Clone::clone);
    if let Some(hold) = &hold {
        hold.start(stack);
    }
    move || {
        if let Some(hold) = &hold {
            hold.enter();
        }
        work();
        if let Some(hold) = &hold {
            hold.leave();
        }
    }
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

    /// A reading's thread is the one [`spawn`] starts, with the stack asked.
    #[test]
    fn a_reading_runs_on_a_thread_of_its_own() {
        let (sender, receiver) = std::sync::mpsc::channel();
        spawn(BASE, move || {
            sender
                .send(std::thread::current().name().map(str::to_owned))
                .unwrap();
        })
        .unwrap();
        assert_eq!(
            receiver.recv().unwrap().as_deref(),
            Some("roomkit-mcp-output-schema")
        );
    }
}
