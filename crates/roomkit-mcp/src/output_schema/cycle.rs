//! A cycle of references that comes back to the same place of the result:
//! a reference that, through references and the members that apply to the
//! same value (not an object's member's, an array's item's), leads back to
//! itself (RFC §21.2, RK-21.2-062; HITL 8a097c2f, B). Its check never ends
//! for the value it goes round, so the reference implementation fails a
//! result whose check goes round it (`RecursionError`), and checks a result
//! the cycle is never applied to, or that a condition keeps out of it, as
//! any other. The engine instead stops at the cycle's second turn as if it
//! held, and, where targets nest in one another, walks every path round them,
//! which can take time exponential in their number.
//!
//! Each reference of such a cycle is given to the engine wrapped in
//! markers, a keyword of their own: one entering its target for the value
//! checked, one leaving it when the target kept the value, one leaving it
//! when the target broke it; the entry fails when it finds that target
//! entered already for that value up the same check: the check has gone
//! round. From then on every entry fails at once, so the engine's walk ends
//! there, and the schema is invalid for that result.
//!
//! ```text
//! {"$ref": T}  ->  {"anyOf": [
//!     {"allOf": [{MARK: [secret, "enter", target]}, {"$ref": T},
//!                {MARK: [secret, "pass", target]}]},
//!     {MARK: [secret, "leave", target]}]}
//! ```
//!
//! Every dialect has `anyOf` and `allOf`. The engine evaluates `anyOf`'s
//! branches in order, stopping at the first that holds, and `allOf`'s
//! members in order; to report errors it may evaluate them again, all of
//! them. A leaving marker therefore leaves only the entry on top of the
//! check's entries when that entry is its own target's for the value:
//! leaving twice leaves once. Draft 4 to 7 ignore a `$ref`'s siblings, so
//! the reference's object becomes the wrapper; later dialects keep them,
//! the wrapper joining their `allOf`.

use std::cell::RefCell;

use jsonschema::{Draft, Keyword, ValidationError};
use serde_json::{Map, Value, json};

/// The markers' keyword. A schema that writes it itself reads as no
/// keyword: a marker carries the reading's secret.
pub(super) const KEYWORD: &str = "x-roomkit-cycle";

thread_local! {
    /// The targets entered up the check running on this thread, each with
    /// the value it was entered for; whether the check went round a cycle.
    static CHECK: RefCell<(Vec<(u64, usize)>, bool)> = const { RefCell::new((Vec::new(), false)) };
}

/// Runs `check`, and says whether it went round a cycle.
pub(super) fn watching(check: impl FnOnce()) -> bool {
    CHECK.with_borrow_mut(|(entered, round)| {
        entered.clear();
        *round = false;
    });
    check();
    CHECK.with_borrow_mut(|(entered, round)| {
        entered.clear();
        std::mem::take(round)
    })
}

/// Wraps the reference `keyword` of `subschema`, whose target is the
/// schema's member `target`, in the markers, in `draft`; whether it did.
pub(super) fn wrap(
    subschema: &mut Map<String, Value>,
    keyword: &str,
    target: usize,
    draft: Draft,
    secret: &str,
) -> bool {
    let Some(reference) = subschema
        .get(keyword)
        .filter(|reference| reference.is_string())
    else {
        return false;
    };
    let mark = |kind: &str| json!({ KEYWORD: [secret, kind, target] });
    let wrapper = json!({"anyOf": [
        {"allOf": [mark("enter"), { keyword: reference }, mark("pass")]},
        mark("leave"),
    ]});
    if matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7) {
        // Its siblings are not read: only a container of definitions,
        // which a pointer may name, stays.
        subschema.retain(|member, _| member == "definitions" || member == "$defs");
        subschema.insert("allOf".to_owned(), Value::Array(vec![wrapper]));
        return true;
    }
    let Value::Array(all) = subschema
        .entry("allOf")
        .or_insert_with(|| Value::Array(Vec::new()))
    else {
        // Any other value is no schema: the meta-schema refuses it.
        return false;
    };
    all.push(wrapper);
    subschema.shift_remove(keyword);
    true
}

/// What [`KEYWORD`] holding `value` compiles to in a reading whose secret
/// is `secret`: its marker, or no keyword when a schema wrote it.
pub(super) fn keyword(secret: &str, value: &Value) -> Box<dyn for<'i> Keyword<'i>> {
    let marker = value
        .as_array()
        .filter(|marker| marker.first().and_then(Value::as_str) == Some(secret))
        .and_then(|marker| {
            let target = marker.get(2).and_then(Value::as_u64)?;
            match marker.get(1).and_then(Value::as_str)? {
                "enter" => Some(Marker::Enter(target)),
                "pass" => Some(Marker::Leave(target, true)),
                "leave" => Some(Marker::Leave(target, false)),
                _ => None,
            }
        });
    match marker {
        Some(marker) => Box::new(marker),
        None => Box::new(super::NoKeyword),
    }
}

/// A marker round a reference of a cycle.
enum Marker {
    /// Enters the target for the value: fails when it is entered already
    /// up the check, or the check went round.
    Enter(u64),
    /// Leaves the target, holding as the bool says: whether the target
    /// kept the value.
    Leave(u64, bool),
}

impl Marker {
    fn holds(&self, instance: &Value) -> bool {
        let value = std::ptr::from_ref(instance) as usize;
        CHECK.with_borrow_mut(|(entered, round)| match *self {
            Self::Enter(target) => {
                if *round {
                    return false;
                }
                if entered.contains(&(target, value)) {
                    *round = true;
                    return false;
                }
                entered.push((target, value));
                true
            }
            Self::Leave(target, holds) => {
                if !*round && entered.last() == Some(&(target, value)) {
                    entered.pop();
                }
                holds
            }
        })
    }
}

impl<'i> Keyword<'i> for Marker {
    fn validate(&self, instance: &'i Value) -> Result<(), ValidationError<'i>> {
        if self.holds(instance) {
            Ok(())
        } else {
            Err(ValidationError::custom(
                "the subschema a reference of a cycle names does not hold",
            ))
        }
    }

    fn is_valid(&self, instance: &'i Value) -> bool {
        self.holds(instance)
    }
}
