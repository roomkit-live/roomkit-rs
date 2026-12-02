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
//! Each reference of such a cycle is given as the engine is given it
//! wrapped in markers, a keyword of their own: one entering its target for
//! the value checked, one leaving it, whatever the target's outcome, and one
//! failing when the entry finds that target entered already for that value,
//! up the same check: the check has gone round. From then on every entry
//! fails at once, so the engine's walk ends there, and the schema is invalid
//! for that result.
//!
//! ```text
//! {"$ref": T}  ->  {"allOf": [{
//!     "if":   {MARK: [secret, "enter", target]},
//!     "then": {"if": {"$ref": T}, "then": {MARK: [secret, "pass"]},
//!              "else": {MARK: [secret, "fail"]}},
//!     "else": {MARK: [secret, "round"]}}]}
//! ```
//!
//! An `if` evaluates exactly one of its branches in every mode the engine
//! has, so each entry is left once. Draft 7 ignores a `$ref`'s siblings, so
//! the reference's object becomes the wrapper; later dialects keep them,
//! the wrapper joining their `allOf`. Draft 4 and 6 have no `if`: a cycle
//! there is left to the engine.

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
    let wrapper = json!({
        "if": mark("enter"),
        "then": {"if": { keyword: reference }, "then": mark("pass"), "else": mark("fail")},
        "else": mark("round"),
    });
    if draft == Draft::Draft7 {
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
            let target = marker.get(2).and_then(Value::as_u64);
            match (marker.get(1).and_then(Value::as_str), target) {
                (Some("enter"), Some(target)) => Some(Marker::Enter(target)),
                (Some("pass"), _) => Some(Marker::Pass),
                (Some("fail"), _) => Some(Marker::Fail),
                (Some("round"), _) => Some(Marker::Round),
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
    /// Leaves the target, which kept the value.
    Pass,
    /// Leaves the target, which the value broke.
    Fail,
    /// The entry failed.
    Round,
}

impl Marker {
    fn holds(&self, instance: &Value) -> bool {
        let value = std::ptr::from_ref(instance) as usize;
        CHECK.with_borrow_mut(|(entered, round)| match self {
            Self::Enter(target) => {
                if *round {
                    return false;
                }
                if entered.contains(&(*target, value)) {
                    *round = true;
                    return false;
                }
                entered.push((*target, value));
                true
            }
            Self::Pass => {
                entered.pop();
                true
            }
            Self::Fail => {
                entered.pop();
                false
            }
            Self::Round => false,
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
