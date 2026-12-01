//! How deep the engine goes reading a schema and checking a result against
//! it, bounded before it goes there. The engine builds a validator, checks
//! a result and drops the validator by recursion: a server's schema whose
//! references chain far, sent within a message's bound, would overflow the
//! stack of the thread reading it, which ends the process. The reference
//! implementation's reading fails such a schema as Python's stack runs out
//! (`RecursionError`); this one bounds the depth from what the schema and
//! the result write, and runs a deep reading on a thread with a stack of
//! its own.
//!
//! The depth is counted in levels of nesting, from above: the schema's
//! deepest member, plus, for each reference it writes, the level it is
//! written at, since a reference compiles its target where it stands, each
//! target once along a path. Checking a result goes no deeper than that
//! for each level of the result, a schema that references itself applied
//! again at each.

use serde_json::Value;

/// The levels a reading, or a check, may take: past it the schema is
/// invalid, as it nests too deep to be read. A 4 MiB message, the most a
/// server sends, holds a reference chain of about 120,000 links, or
/// 240,000 levels.
pub(super) const LIMIT: usize = 100_000;

/// Up to this many levels a reading runs on the caller's thread, whose
/// stack is the host's: well within a runtime's default thread.
const INLINE: usize = 1_000;

/// The stack of the thread a deeper reading runs on: [`LIMIT`] levels of
/// the engine, built without optimization, with room to spare. Only the
/// pages a reading touches are mapped.
const STACK: usize = 128 << 20;

/// What a meta-schema a schema references adds to each level of a result
/// checked against it: the 2020-12 meta-schema applies itself again at
/// each level, through a few of its own.
const META: usize = 32;

/// The keywords that reference a schema, in any dialect read.
const REFERENCES: [&str; 3] = ["$ref", "$dynamicRef", "$recursiveRef"];

/// The levels reading `schema` takes at most.
pub(super) fn of_schema(schema: &Value) -> usize {
    let mut deepest = 0_usize;
    let mut references = 0_usize;
    let mut pending = vec![(schema, 0_usize)];
    while let Some((value, level)) = pending.pop() {
        deepest = deepest.max(level);
        match value {
            Value::Object(members) => {
                for (key, member) in members {
                    if member.is_string() && REFERENCES.contains(&key.as_str()) {
                        references = references.saturating_add(level + 1);
                    }
                    pending.push((member, level + 1));
                }
            }
            Value::Array(items) => pending.extend(items.iter().map(|item| (item, level + 1))),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
    deepest.saturating_add(references)
}

/// The levels checking `result` against a schema whose reading takes
/// `schema` levels takes at most.
pub(super) fn of_check(schema: usize, result: &Value) -> usize {
    schema
        .saturating_add(META)
        .saturating_mul(nesting(result).saturating_add(1))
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

/// Runs `work`, which goes `levels` deep: on this thread when it fits,
/// else on a thread of its own with a stack for [`LIMIT`] levels; `None`
/// when that thread cannot be started, or `work` panicked on it.
pub(super) fn within<R: Send>(levels: usize, work: impl FnOnce() -> R + Send) -> Option<R> {
    if levels <= INLINE {
        return Some(work());
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("roomkit-mcp-output-schema".to_owned())
            .stack_size(STACK)
            .spawn_scoped(scope, work)
            .ok()?
            .join()
            .ok()
    })
}
