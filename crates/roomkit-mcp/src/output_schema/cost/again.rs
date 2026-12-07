//! What a gathering applies again at one value (RFC §21.2, RMK-2599).
//!
//! Before it looks into a subschema of `allOf`, `anyOf`, `oneOf` or `if`, a
//! gathering applies it to the value, whole, the gatherings written in it
//! included. Nested gatherings that each go through one multiply a check by
//! about 2.6 at each level, in both engines, while what they reach only
//! adds. So each subschema writing `unevaluatedProperties` or
//! `unevaluatedItems` counts what its gathering applies again at one value,
//! in place, where that gathers in its turn: the reference implementation's
//! `applied_again`, count for count. A subschema that neither gathers nor
//! reaches in place one that does is left out: variants sharing a composed
//! base, under one gathering, add to a check and do not multiply it.

use super::{Node, components, reached};

/// What one gathering may apply again, at one value: six nested ones above
/// an object stay under it. Seven pass it, and checking a result of some ten
/// members against them spends a check's budget in the reference
/// implementation.
pub(super) const AGAIN: u64 = 1_000;

/// What a node counts, after what it reaches in place.
#[derive(Clone, Copy)]
struct Counts {
    /// What applying it to a value applies, itself included, with what the
    /// gathering it writes looks into and applies again.
    applied: u64,
    /// What a gathering looking into it applies again: each target it tests
    /// that is `gathering`, whole, then what looking into each target
    /// applies again.
    again: u64,
    /// Whether it gathers, or reaches in place a subschema that does.
    gathering: bool,
}

/// A target that reaches nothing further.
const LEAF: Counts = Counts {
    applied: 1,
    again: 0,
    gathering: false,
};

/// The most one gathering of `nodes` applies again at a value, where none
/// reaches a cycle; past `limit`, any count past it. Each node is counted
/// once.
pub(super) fn applied_again(nodes: &[Node], limit: u64) -> u64 {
    if nodes.iter().all(|node| node.gathers == 0) {
        return 0;
    }
    let past = limit.saturating_add(1);
    let looked_into = reached(nodes, limit);
    let unread = Counts {
        applied: past,
        again: past,
        gathering: false,
    };
    let mut counts = vec![unread; nodes.len()];
    for members in components(nodes).members() {
        let Some(&at) = members.first() else {
            continue;
        };
        let (Some(node), Some(Some(into))) = (nodes.get(at), looked_into.get(at)) else {
            // In or reaching a cycle: no gathering reaches it.
            continue;
        };
        let counted = counted(node, *into, &counts, past);
        if let Some(slot) = counts.get_mut(at) {
            *slot = counted;
        }
    }
    nodes
        .iter()
        .zip(&counts)
        .filter(|(node, _)| node.gathers > 0)
        .map(|(_, counts)| counts.again)
        .max()
        .unwrap_or(0)
}

/// What `node` counts, those it reaches counted in `counts`, its gathering
/// looking into `into` subschemas; `past` for a count past the bound.
fn counted(node: &Node, into: u64, counts: &[Counts], past: u64) -> Counts {
    let of = |target: &Option<usize>| {
        target.map_or(LEAF, |target| counts.get(target).copied().unwrap_or(LEAF))
    };
    // Each group counts its costliest target.
    let costliest = |count: fn(Counts) -> u64| {
        node.groups
            .iter()
            .map(|group| group.iter().map(|each| count(of(each))).max().unwrap_or(0))
            .fold(0, u64::saturating_add)
    };
    let again = node
        .tested
        .iter()
        .map(of)
        .filter(|target| target.gathering)
        .map(|target| target.applied)
        .fold(costliest(|counts| counts.again), u64::saturating_add);
    let mut applied = costliest(|counts| counts.applied).saturating_add(u64::from(!node.landings));
    if node.gathers > 0 {
        // Once: a value is an object or an array, each with its keyword.
        applied = applied.saturating_add(into).saturating_add(again);
    }
    Counts {
        applied: applied.min(past),
        again: again.min(past),
        gathering: node.gathers > 0 || node.groups.iter().flatten().any(|each| of(each).gathering),
    }
}
