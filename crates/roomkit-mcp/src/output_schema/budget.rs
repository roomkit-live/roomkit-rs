//! What checking a result against an output schema may cost (RFC §21.2,
//! RMK-2336). A server writes both the schema and the result, and some
//! schemas make the check very costly: thousands of branches tried at each
//! value, a meta-schema that lands back in the schema. So the engine counts
//! its own work as it checks, in steps, and stops at once past [`BASE`]
//! steps plus [`PER`] for each value the result holds (its members' and
//! items' values, not their names), never past [`CAP`]: the reference
//! implementation's budget, each engine counting in its own steps, which
//! agree far from the budget, not near it.
//!
//! This engine's step, about the work of one call it makes on the result:
//! - each read of a value: its type, its scalar, the object or array it is,
//!   a member looked up by name ([`super::metered`]);
//! - each member or item of a value walked, and each 256 characters
//!   ([`CHARS`]) of a string or a member's name read;
//! - each pair of values `enum`, `const` and `uniqueItems` compare, and each
//!   value `uniqueItems` hashes;
//! - each value an error holds, and each 256 characters of its strings and
//!   members' names: the engine copies the value into each error an `anyOf`
//!   or a `oneOf` keeps, and writes the items `unevaluatedItems` fails;
//! - each branch of an `anyOf` or a `oneOf` the engine is to apply: a meter
//!   ([`METER`]) last in the subschema's `allOf`, which the engine runs
//!   before those branches, whatever they hold.
//!
//! The copy of the schema the engine is given makes it read the value
//! before it applies a subschema's others to it ([`READ_FIRST`],
//! [`super::adapted`]): each subschema applied spends a step before the
//! engine works in it, but a boolean, or one that holds nothing, the
//! engine applies at no cost. Everything else the engine does is bounded
//! by these steps: what a keyword does with the value it read, the
//! gathering of what was evaluated (`unevaluatedProperties`,
//! `unevaluatedItems`), which reads the value's members and applies each
//! branch it visits.
//! The engine resolves every reference, a dynamic one included, as it
//! builds: a check walks no dynamic scope. It keeps, for the check, the
//! result of a subschema applied to an object or an array: one applied to
//! it again costs no steps, so that a model closed at each level by an
//! `anyOf`, a `oneOf`, an `if` or `unevaluatedItems` costs a check once per
//! level, not twice ([`super::metered`], RMK-2615). Only the first error's
//! text is written, once.
//!
//! The check stops by unwinding its thread's stack from the step past the
//! budget ([`within`]), which the check catches; the build of a crate using
//! this one must unwind on a panic (`panic = "unwind"`, Rust's default).

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use jsonschema::Keyword;
use serde_json::Value;

use super::metered::{Instance, Metered};

/// What any check may spend, in steps.
pub(super) const BASE: u64 = 50_000;

/// What each value of the result adds to what its check may spend.
pub(super) const PER: u64 = 100;

/// What no check may spend past, whatever the result holds.
pub(super) const CAP: u64 = 5_000_000;

/// How many characters of a string, or of a member's name, count as one:
/// a string as long as a message may hold, 4 MiB, read once, stays under a
/// third of [`BASE`], and a step stays under a microsecond of the engine's
/// work on it.
const CHARS: u64 = 256;

/// The meter's keyword. A schema that writes it itself reads as no
/// keyword: a meter carries the reading's secret.
pub(super) const METER: &str = "x-roomkit-meter";

/// The keyword, and its value, by which the copy the engine is given makes
/// it read a value before it applies subschemas to it: one no value
/// breaks, which the engine checks among the first.
pub(super) const READ_FIRST: (&str, u64) = ("maxProperties", u64::MAX);

thread_local! {
    /// The steps the check running on this thread spent, and its budget:
    /// none outside a check.
    static SPENT: Cell<(u64, u64)> = const { Cell::new((0, u64::MAX)) };
}

#[cfg(test)]
thread_local! {
    /// The steps the last check on this thread spent, for a measure.
    static LAST: Cell<u64> = const { Cell::new(0) };
}

/// The steps the last check on this thread spent.
#[cfg(test)]
pub(super) fn last_spent() -> u64 {
    LAST.get()
}

/// The budget of a check of `result`: [`BASE`] plus [`PER`] for each value
/// it holds, never past [`CAP`].
pub(super) fn limit(result: &Value) -> u64 {
    BASE.saturating_add(PER.saturating_mul(values(result)))
        .min(CAP)
}

/// How many values `value` holds, itself included: its members' and items'
/// values, not their names.
fn values(value: &Value) -> u64 {
    let mut count = 0_u64;
    let mut pending = vec![value];
    while let Some(each) = pending.pop() {
        count = count.saturating_add(1);
        match each {
            Value::Object(members) => pending.extend(members.values()),
            Value::Array(items) => pending.extend(items),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
    count
}

/// The steps past the budget: what the check's stack unwinds with.
struct Exceeded;

/// Runs `check` on this thread within `limit` steps: what it gives, or
/// `None` once it ran past them, stopped at the step past. A panic of its
/// own goes on.
pub(super) fn within<T>(limit: u64, check: impl FnOnce() -> T) -> Option<T> {
    SPENT.set((0, limit));
    let outcome = catch_unwind(AssertUnwindSafe(check));
    #[cfg(test)]
    LAST.set(SPENT.get().0);
    SPENT.set((0, u64::MAX));
    match outcome {
        Ok(checked) => Some(checked),
        Err(payload) if payload.is::<Exceeded>() => None,
        Err(payload) => resume_unwind(payload),
    }
}

/// Spends `steps` of the check running on this thread: past its budget,
/// unwinds its stack, without a panic's message.
pub(super) fn charge(steps: u64) {
    let (spent, limit) = SPENT.get();
    let spent = spent.saturating_add(steps);
    SPENT.set((spent, limit));
    if spent > limit {
        resume_unwind(Box::new(Exceeded));
    }
}

/// What reading `text` costs: a step, and [`length`].
pub(super) fn read(text: &str) -> u64 {
    1 + length(text)
}

/// A step for each [`CHARS`] characters of `text`, counted in bytes.
pub(super) fn length(text: &str) -> u64 {
    u64::try_from(text.len()).unwrap_or(u64::MAX) / CHARS
}

/// What [`METER`] holding `value` compiles to in a reading whose secret is
/// `secret`: the meter of the steps it holds, or no keyword when a schema
/// wrote it.
pub(super) fn keyword(secret: &str, value: &Value) -> Box<dyn for<'i> Keyword<'i, Metered>> {
    let steps = value
        .as_array()
        .filter(|meter| meter.len() == 2 && meter.first().and_then(Value::as_str) == Some(secret))
        .and_then(|meter| meter.get(1))
        .and_then(Value::as_u64);
    match steps {
        Some(steps) => Box::new(Meter(steps)),
        None => Box::new(super::NoKeyword),
    }
}

/// The meter of a subschema applying others to the same value: spends its
/// steps each time it is applied, before them.
struct Meter(u64);

impl<'i> Keyword<'i, Metered> for Meter {
    fn validate(&self, _instance: Instance<'i>) -> Result<(), jsonschema::ValidationError<'i>> {
        charge(self.0);
        Ok(())
    }

    fn is_valid(&self, _instance: Instance<'i>) -> bool {
        charge(self.0);
        true
    }
}
