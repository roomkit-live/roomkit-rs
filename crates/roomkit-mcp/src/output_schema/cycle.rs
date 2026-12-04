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
//! Each reference of such a cycle, a site, is given to the engine wrapped
//! in markers, a keyword of their own: one entering the site for the value
//! checked, one leaving it when its target kept the value, one leaving it
//! when its target broke it; the entry fails when it finds the site entered
//! already for that value up the same check: the check has gone round,
//! since the reference names the same schema again, a dynamic one landing
//! where it landed (the resources it may land on only gain inner ones up
//! the check). From then on every entry fails at once, so the engine's walk
//! ends there, and the schema is invalid for that result. A site is told
//! apart from another naming the same target: a dynamic reference whose
//! static target was entered may land elsewhere.
//!
//! ```text
//! {"anyOf": [
//!     {"allOf": [{MARK: [secret, "enter", site]}, {"$ref": T},
//!                {MARK: [secret, "pass", site]}]},
//!     {MARK: [secret, "leave", site]}]}
//! ```
//!
//! Every dialect has `anyOf` and `allOf`. The engine evaluates `anyOf`'s
//! branches in order, stopping at the first that holds, and `allOf`'s
//! members in order; to report errors it may evaluate them again, all of
//! them. A leaving marker therefore leaves only the entry on top of the
//! check's entries when that entry is its own site's for the value:
//! leaving twice leaves once. Where the wrapper goes is [`super::adapted`]'s.

use std::cell::RefCell;

use jsonschema::{Keyword, ValidationError};
use serde_json::{Value, json};

use super::budget::charge;
use super::metered::{Instance, Metered};

/// The markers' keyword. A schema that writes it itself reads as no
/// keyword: a marker carries the reading's secret.
pub(super) const KEYWORD: &str = "x-roomkit-cycle";

thread_local! {
    /// The sites entered up the check running on this thread, each with the
    /// value it was entered for; whether the check went round a cycle.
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

/// The wrapper of the reference site `site`, whose keyword `keyword` names
/// `reference`, in a reading whose secret is `secret`.
pub(super) fn wrapper(keyword: &str, reference: &str, site: usize, secret: &str) -> Value {
    let mark = |kind: &str| json!({ KEYWORD: [secret, kind, site] });
    json!({"anyOf": [
        {"allOf": [mark("enter"), { keyword: reference }, mark("pass")]},
        mark("leave"),
    ]})
}

/// What [`KEYWORD`] holding `value` compiles to in a reading whose secret
/// is `secret`: its marker, or no keyword when a schema wrote it.
pub(super) fn keyword(secret: &str, value: &Value) -> Box<dyn for<'i> Keyword<'i, Metered>> {
    let marker = value
        .as_array()
        .filter(|marker| marker.first().and_then(Value::as_str) == Some(secret))
        .and_then(|marker| {
            let site = marker.get(2).and_then(Value::as_u64)?;
            match marker.get(1).and_then(Value::as_str)? {
                "enter" => Some(Marker::Enter(site)),
                "pass" => Some(Marker::Leave(site, true)),
                "leave" => Some(Marker::Leave(site, false)),
                _ => None,
            }
        });
    match marker {
        Some(marker) => Box::new(marker),
        None => Box::new(super::NoKeyword),
    }
}

/// A marker round a reference site of a cycle.
enum Marker {
    /// Enters the site for the value: fails when it is entered already up
    /// the check, or the check went round.
    Enter(u64),
    /// Leaves the site, holding as the bool says: whether its target kept
    /// the value.
    Leave(u64, bool),
}

impl Marker {
    fn holds(&self, instance: &Value) -> bool {
        charge(1);
        let value = std::ptr::from_ref(instance) as usize;
        CHECK.with_borrow_mut(|(entered, round)| match *self {
            Self::Enter(site) => {
                if *round {
                    return false;
                }
                if entered.contains(&(site, value)) {
                    *round = true;
                    return false;
                }
                entered.push((site, value));
                true
            }
            Self::Leave(site, holds) => {
                if !*round && entered.last() == Some(&(site, value)) {
                    entered.pop();
                }
                holds
            }
        })
    }
}

impl<'i> Keyword<'i, Metered> for Marker {
    fn validate(&self, instance: Instance<'i>) -> Result<(), ValidationError<'i>> {
        if self.holds(instance.0) {
            Ok(())
        } else {
            Err(ValidationError::custom(
                "the subschema a reference of a cycle names does not hold",
            ))
        }
    }

    fn is_valid(&self, instance: Instance<'i>) -> bool {
        self.holds(instance.0)
    }
}
