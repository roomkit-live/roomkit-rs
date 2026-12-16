//! The RFC's rules, as functions over the model.
//!
//! Nothing here performs I/O or reads a clock: each function answers one
//! question the pipeline asks, and the operations compose them. Two rules
//! keep what they count between calls, each as a value its owner holds: a
//! kit's hook registrations ([`hook_registry::HookRegistry`]) and a
//! cascade's reentry budget ([`chain_depth::ReentryBudget`], shared by the
//! calls that draw on it).
//!
//! | Module | RFC |
//! |---|---|
//! | `permissions` | §7.5, §10.2 step 2, §19.3: who reads, who writes, whom a broadcast reaches; [`visible_events`], what a channel may know of a room's history, and [`visibility_allows`] |
//! | [`attachment`] | §7.5 rule 7, §10.6.5: a detach's revocation, when the framework attaches a channel itself, and the room metadata the implementation reserves |
//! | [`addresses`] | §5.7, §10.1 step 1, §10.2 step 3d: an address in its channel's form, and a binding's recipient |
//! | [`organizations`] | §17.2: which rooms a caller reaches, by the organization it acts for |
//! | [`routing`] | §10.4, §10.1 step 2: the default routing strategy, and what step 2 records of a routed sender |
//! | [`transcoding`] | §6.6: what a channel receives for a content it cannot carry |
//! | [`chain_depth`] | §8.3: the chain-depth limit, its records, the reentry budget |
//! | [`hook_registry`] | §9.1, §9.2: hook registrations and which hooks an event fires |
//! | [`hook_chain`] | §9.3, §9.4: how a chain of SYNC hook outcomes decides |
//! | [`lifecycle`] | §5.1: which status each room transition leaves from, and what it writes |
//! | [`timers`] | §5.1: which timer transition falls due, and when |
//! | [`task_end`] | §23.3 step 6, §23.4: the closed list of why a delegated task did not complete, and the runtime's words for each reason |
//! | [`edits`] | §10.1 step 8a, §10.3, §6.4: whether an edit or a delete may change its target, what the commit writes on it, and which events, a change among them, open no agent turn |
//! | [`idempotency`] | §13.4: a blank idempotency key is no key |
//! | `host` | §10.5: who a post of the host's own voice may speak as |
//! | [`instructions`] | §10.1.1: what an instruction must be before anything is read, what a modify keeps of it, what its turn reads, and its responses' fingerprint |
//! | [`reports`] | §10.1.2: what a report must be before anything is read, what the pipeline stamps on its event and keeps of it through a modify, and what reads it |
//! | [`tool_intent`] | §6.4: a tool call's intent, the reserved property it rides in, how its value is normalized and how a replay shows it |
//! | [`transcript`] | §6.4, §10.1.1 rule 6: the conversation an intelligence channel's turn reads, each message in its author's role, labelled by its speaker when several speak, an instruction marked as the application's, and no copy of the runtime's marks; a block text from outside cannot close |
//! | [`verification`] | §10.1 step 5b, §11.7.3, §11.7.4: whose verification labels a message, a code reply's form, and how a message is held |
//!
//! The crate's own `threads` (§5.2, §10.1 step 8) gives the thread root an
//! event's parent is rooted to, and its own `records` (§5.1 Lifecycle
//! records) what a lifecycle record says of its change; the pipeline alone
//! applies them.
//!
//! Visibility itself (§7.3) is a model type: see
//! [`Visibility::admits`](crate::model::Visibility::admits) and
//! `Visibility::intersect`. So is
//! rule 6 of §7.5, which every write to an existing binding goes through:
//! [`BindingUpdate::apply`](crate::model::BindingUpdate::apply).

pub mod addresses;
pub mod attachment;
pub(crate) mod authors;
#[doc(hidden)]
pub use authors::{named_on, speaking_person};
pub mod chain_depth;
pub mod discussion;
pub mod edits;
pub mod hook_chain;
pub mod hook_registry;
pub(crate) mod host;
pub mod idempotency;
pub mod instructions;
pub mod lifecycle;
mod lookalike;
pub(crate) mod native_changes;
#[doc(hidden)]
pub use lookalike::{person_name, reads_as};
pub mod organizations;
pub(crate) mod permissions;
pub mod publications;
pub(crate) mod records;
pub mod regeneration;
pub mod reports;
#[doc(hidden)]
pub mod roles;
pub mod routing;
pub mod task_end;
pub(crate) mod threads;
pub mod timers;
pub mod tool_intent;
pub mod transcoding;
pub mod transcript;
pub mod turn_end;
mod unicode;
mod unicode_data;
pub mod verification;

pub use self::permissions::{received_events, visibility_allows, visible_events, withheld_history};
#[doc(hidden)]
pub use self::unicode::{casefold, is_alnum, python_repr};

/// Whether `value` reads as true, as Python's `bool()` reads it.
fn json_truthy(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(members) => !members.is_empty(),
    }
}
