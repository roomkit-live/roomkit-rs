//! How an MCP tool's output schema is read, and a successful result's
//! structured content checked against it (RFC §21.2, RK-21.2-062): the
//! reference implementation's `_mcp_output_schema` and
//! `check_structured_content`.
//!
//! The rule, which both implementations keep:
//! - the dialect is the one whose URI `$schema` names exactly (an empty
//!   fragment allowed), Draft 4 to 2020-12; none, or any other URI, reads
//!   as 2020-12, with a warning; Draft 3 is not read: a schema naming it, at
//!   its root or in a subschema, or writing a reference to its meta-schema,
//!   is invalid;
//! - formats are not checked, neither in the result nor in the schema;
//! - references resolve within the schema and the meta-schemas of the
//!   dialects read, nothing fetched. One whose fragment (a JSON pointer, an
//!   anchor) names nothing, in the schema or in a document not held,
//!   invalidates the schema whether a result reaches it or not, wherever the
//!   dialect applies a subschema to a result; one that is no URI reference
//!   invalidates it wherever a subschema writes it; one naming a whole
//!   document not held fails only a result that reaches it.
//!
//! Three readings the rule leaves to each engine (HITL 1e1a9117): a format
//! the Draft 4 to 7 meta-schemas give `$id` or a nested `$schema`, which
//! this engine checks; a subschema or an embedded resource naming another
//! dialect than the root's; whether a document not held is reached under
//! `not`, `anyOf` or `contains`.
//!
//! The engine is `jsonschema`, which resolves every reference it compiles
//! as it builds a validator, so a fragment naming nothing fails the build.
//! Adapters bring it to the rule:
//! - a document not held is retrieved as a placeholder, whose keyword marks
//!   the schema invalid for the result that visits it ([`unresolvable`]);
//! - what the engine does not refuse itself (Draft 3 in a subschema, a
//!   reference it does not crawl) is read first ([`written`]), in every
//!   subschema the dialect writes and those the references reach, which the
//!   engine's own resolver finds ([`reach`]);
//! - where the engine reads a keyword otherwise than the rule (an `if`
//!   alone, a 2019-09 `$recursiveRef`, a 2020-12 `$dynamicRef` naming a
//!   document), it is given a copy that reads the same ([`adapted`]); the
//!   members the rule reads as annotations
//!   (`dependencies` since 2019-09, Draft 7's `contentMediaType` and
//!   `contentEncoding`) are no keyword to it.
//!
//! A tool's schema is read once per listing, at its first result, and the
//! validator kept with the listing: nothing is built again per call, the
//! visit of a placeholder being recorded per validation, on its thread. The
//! engine reads by recursion: every build and check runs on a thread of its
//! own, with a stack sized from what the schema and the result hold, which
//! the caller awaits; a schema it would go too deep in is invalid
//! ([`depth`]).

mod adapted;
mod cycle;
mod depth;
mod plan;
mod reach;
mod subschemas;
mod unresolvable;
mod written;

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};

use depth::Unread;
use jsonschema::{Draft, Keyword, ValidationError, Validator};
use plan::Plan;
use roomkit_core::rules::python_repr;
use serde_json::Value;

/// The Draft 3 meta-schema's URI, which `$schema` or a reference may end
/// with an empty fragment.
const DRAFT_3: &str = "http://json-schema.org/draft-03/schema";

/// The dialects read, by the URI `$schema` names them with (an empty
/// fragment, `#`, allowed); any other is unknown.
const DIALECTS: [(&str, Draft); 5] = [
    ("http://json-schema.org/draft-04/schema", Draft::Draft4),
    ("http://json-schema.org/draft-06/schema", Draft::Draft6),
    ("http://json-schema.org/draft-07/schema", Draft::Draft7),
    (
        "https://json-schema.org/draft/2019-09/schema",
        Draft::Draft201909,
    ),
    (
        "https://json-schema.org/draft/2020-12/schema",
        Draft::Draft202012,
    ),
];

/// How much of a reference, a dialect or the engine's word on a schema a
/// message or a warning shows, in characters.
const SHOWN: usize = 256;

/// Why a schema the engine would go too deep in is invalid
/// ([`depth::CAP`]): the reference implementation's words for a schema
/// past its stack.
const TOO_DEEP: &str = "it nests too deep to be read";

/// What a reading that could not run says, before why.
const UNREAD: &str = "it could not be read";

/// A tool's output schema as its listing gave it, read at the tool's first
/// result and kept with the listing (Python's `SchemaReading`, kept per
/// tool by the provider): made ready for the engine on the caller's
/// thread, built and checked on a thread of its own.
#[derive(Debug)]
pub(crate) struct OutputSchema {
    schema: Value,
    plan: OnceLock<Plan>,
    validator: OnceLock<Result<Box<Validator>, String>>,
}

impl Drop for OutputSchema {
    /// A validator is dropped by recursion as deep as it was built: on a
    /// thread with the stack it was built with. One whose drop cannot run
    /// there is leaked, never dropped on a stack it would overflow.
    fn drop(&mut self) {
        let Some(Ok(validator)) = self.validator.take() else {
            return;
        };
        let stack = match self.plan.get() {
            Some(Plan::Ready(ready)) => ready.depth.build_stack(),
            Some(Plan::Invalid(_)) | None => None,
        };
        let Some(stack) = stack else {
            std::mem::forget(validator);
            return;
        };
        let (sender, receiver) = std::sync::mpsc::channel();
        let dropping = depth::spawn(stack, move || {
            let validator = receiver.recv();
            drop(validator);
        });
        let Ok(dropping) = dropping else {
            tracing::warn!(
                target: "roomkit::mcp",
                "an output schema's validator is left undropped"
            );
            std::mem::forget(validator);
            return;
        };
        drop(sender.send(validator));
        // A test waits for the drop, which overflows the stack if the
        // bound is wrong; the host never waits.
        #[cfg(test)]
        drop(dropping.join());
        #[cfg(not(test))]
        drop(dropping);
    }
}

impl OutputSchema {
    /// The output schema `schema`, not read yet.
    pub(crate) fn new(schema: Value) -> Self {
        Self {
            schema,
            plan: OnceLock::new(),
            validator: OnceLock::new(),
        }
    }

    /// Checks `structured`, the structured content of a successful result
    /// of the tool `name`, against this schema, read at the first check, on
    /// a thread of its own: the caller awaits it, holding no thread of its
    /// runtime.
    ///
    /// # Errors
    ///
    /// Returns the words of the MCP SDK's `RuntimeError`: a result without
    /// structured content (absent or `null`), a schema that is invalid, or
    /// a result that breaks it.
    pub(crate) async fn check(
        self: &Arc<Self>,
        name: &str,
        structured: Option<&Value>,
    ) -> Result<(), String> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.begin(name, structured, move |checked| drop(sender.send(checked)))?;
        receiver.await.unwrap_or_else(|_| {
            Err(format!(
                "Invalid schema for tool {name}: {UNREAD}: {}",
                Unread::Panicked.words()
            ))
        })
    }

    /// Starts checking `structured` as [`check`](Self::check) does, the
    /// thread giving its outcome to `answer`.
    ///
    /// # Errors
    ///
    /// The outcome when it is known before a thread starts, `answer` then
    /// never called: no structured content, a schema that is invalid or too
    /// deep for this result, no thread to check on (a want that passes:
    /// nothing is kept, a later call tries again).
    fn begin(
        self: &Arc<Self>,
        name: &str,
        structured: Option<&Value>,
        answer: impl FnOnce(Result<(), String>) + Send + 'static,
    ) -> Result<(), String> {
        let Some(structured) = structured.filter(|content| !content.is_null()) else {
            return Err(format!(
                "Tool {name} has an output schema but did not return structured content"
            ));
        };
        let invalid = |why: &str| format!("Invalid schema for tool {name}: {why}");
        let ready = match self.plan.get_or_init(|| plan::plan(name, &self.schema)) {
            Plan::Invalid(why) => return Err(invalid(why)),
            Plan::Ready(ready) => ready,
        };
        if let Some(Err(why)) = self.validator.get() {
            return Err(invalid(why));
        }
        let build = if self.validator.get().is_some() {
            Some(0)
        } else {
            ready.depth.build_stack()
        };
        let stack = build
            .zip(ready.depth.check_stack(structured))
            .map(|(build, check)| build.max(check))
            .ok_or_else(|| invalid(TOO_DEEP))?;
        let (this, name, structured) = (Arc::clone(self), name.to_owned(), structured.clone());
        depth::spawn(stack, move || answer(this.check_here(&name, &structured)))
            .map(drop)
            .map_err(|why| invalid(&format!("{UNREAD}: {}", why.words())))
    }

    /// Checks `structured` on this thread, building the validator first if
    /// no call has.
    fn check_here(&self, name: &str, structured: &Value) -> Result<(), String> {
        let Some(Plan::Ready(ready)) = self.plan.get() else {
            return Err(format!("Invalid schema for tool {name}: {UNREAD}"));
        };
        let built = || {
            std::panic::catch_unwind(AssertUnwindSafe(|| ready.built(&self.schema)))
                .unwrap_or_else(|_| Err(format!("{UNREAD}: {}", Unread::Panicked.words())))
                .map(Box::new)
        };
        match self.validator.get_or_init(built) {
            Ok(validator) => checked(name, validator, structured),
            Err(why) => Err(format!("Invalid schema for tool {name}: {why}")),
        }
    }
}

#[cfg(test)]
impl OutputSchema {
    /// [`check`](Self::check) for a test without a runtime: waits for the
    /// thread.
    pub(crate) fn check_now(
        self: &Arc<Self>,
        name: &str,
        structured: Option<&Value>,
    ) -> Result<(), String> {
        let (sender, receiver) = std::sync::mpsc::channel();
        self.begin(name, structured, move |checked| drop(sender.send(checked)))?;
        receiver.recv().unwrap_or_else(|_| {
            Err(format!(
                "Invalid schema for tool {name}: {UNREAD}: {}",
                Unread::Panicked.words()
            ))
        })
    }
}

/// `structured` checked against `validator`, every error of it read: a
/// document not held that it reaches makes the schema invalid for it,
/// whatever else it breaks, as the reference implementation's reading
/// fails as it reaches one; so does a check that goes round a cycle of
/// references ([`cycle`]).
fn checked(name: &str, validator: &Validator, structured: &Value) -> Result<(), String> {
    let mut first = None;
    let mut round = false;
    let reached = unresolvable::watching(|| {
        round = cycle::watching(|| {
            for error in validator.iter_errors(structured) {
                first.get_or_insert_with(|| error.to_string());
            }
        });
    });
    if round {
        return Err(format!(
            "Invalid schema for tool {name}: a cycle of references comes back to the same place \
             of the result"
        ));
    }
    if let Some(document) = reached {
        return Err(format!(
            "Invalid schema for tool {name}: a reference names a document not held ({})",
            shown(&document)
        ));
    }
    match first {
        None => Ok(()),
        Some(error) => Err(format!(
            "Invalid structured content returned by tool {name}: {error}"
        )),
    }
}

/// A member a dialect reads as no keyword: an annotation, which every
/// result keeps.
struct NoKeyword;

impl<'i> Keyword<'i> for NoKeyword {
    fn validate(&self, _instance: &'i Value) -> Result<(), ValidationError<'i>> {
        Ok(())
    }

    fn is_valid(&self, _instance: &'i Value) -> bool {
        true
    }
}

/// Whether `uri` names the Draft 3 meta-schema, an empty fragment allowed.
fn is_draft_3(uri: &str) -> bool {
    uri.strip_suffix('#').unwrap_or(uri) == DRAFT_3
}

/// `text` as a message quotes it: Python's `repr` of its first [`SHOWN`]
/// characters.
fn shown(text: &str) -> String {
    python_repr(&text.chars().take(SHOWN).collect::<String>())
}

/// `text` within [`SHOWN`] characters.
fn bounded(text: &str) -> String {
    text.chars().take(SHOWN).collect()
}

#[cfg(test)]
mod stress;
#[cfg(test)]
mod tests;
