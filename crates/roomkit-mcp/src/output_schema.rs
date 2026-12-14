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
//!   as written or resolved against the resource writing it, is invalid;
//! - formats are not checked, neither in the result nor in the schema;
//! - references resolve within the schema and the meta-schemas of the
//!   dialects read, nothing fetched. One whose fragment (a JSON pointer, an
//!   anchor) names nothing, in the schema or in a document not held,
//!   invalidates the schema whether a result reaches it or not, wherever the
//!   dialect applies a subschema to a result, and so does one reaching a
//!   value that is no schema there; one that is no URI reference, or an
//!   identifier or a reference its base cannot resolve (a relative one
//!   under a URN), invalidates it wherever a subschema writes it; one naming
//!   a whole document not held fails only a result that reaches it.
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
//! What reading a schema, and checking a result, may cost is bounded: a
//! schema whose gatherings of what was evaluated would cost past a bound is
//! refused as it is read ([`cost`]), and a check counts its own work and
//! stops at once past its budget ([`budget`]).
//!
//! A tool's schema is read once per listing, at its first result, and the
//! validator kept with the listing: nothing is built again per call, the
//! visit of a placeholder being recorded per validation, on its thread. A
//! form a server asks the host to fill in is read and checked the same way
//! (`crate::questions`), its schema read before the form is asked. The
//! engine reads by recursion: every build and check runs on a thread of its
//! own, with a stack sized from what the schema and the result hold, which
//! the caller awaits; a schema it would go too deep in is invalid
//! ([`depth`]). At most [`depth::readers`] such threads run at once in the
//! process, and concurrent first checks of a schema share its build. A
//! thread cannot be stopped: one a dropped call started runs to its end.

mod adapted;
mod budget;
mod cost;
mod cycle;
mod declarations;
mod depth;
mod metered;
mod patterns;
mod plan;
mod reach;
mod subschemas;
mod unresolvable;
mod urljoin;
mod walk;
mod written;

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use depth::Unread;
use jsonschema::error::ValidationErrorKind;
use jsonschema::{Draft, Keyword, ValidationError, Validator};
use metered::{Instance, Metered};
use plan::{Plan, Ready};
use roomkit_core::rules::python_repr;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};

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
/// thread, built once and checked on threads of their own.
#[derive(Debug)]
pub(crate) struct OutputSchema {
    schema: Value,
    plan: OnceLock<Plan>,
    validator: OnceLock<Result<Box<Validator<Metered>>, String>>,
    /// The build under way, once one started: it says `true` when the
    /// validator is kept.
    building: Mutex<Option<watch::Receiver<bool>>>,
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
            building: Mutex::new(None),
        }
    }

    /// Checks `structured`, the structured content of a successful result
    /// of the tool `name`, against this schema, built at the first check:
    /// the build and the check each run on a thread of their own, which the
    /// caller awaits, holding no thread of its runtime.
    ///
    /// Concurrent first checks share one build. A reading waits for one of
    /// the process's [`depth::readers`] before its thread starts: a call
    /// dropped while it waits starts none. A thread already running is not
    /// stopped by the call's drop: it runs to its end, its outcome dropped.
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
        let Some(structured) = structured.filter(|content| !content.is_null()) else {
            return Err(format!(
                "Tool {name} has an output schema but did not return structured content"
            ));
        };
        self.fits(name, structured, "result")
            .await
            .map_err(|unfit| unfit.of_result(name))
    }

    /// Reads the schema now, for `name` (a tool, or what a server's question
    /// is about), as its first check would.
    ///
    /// # Errors
    ///
    /// Why the schema is invalid.
    pub(crate) async fn read(self: &Arc<Self>, name: &str) -> Result<(), String> {
        self.ready(name).await.map(drop)
    }

    /// Checks `value`, which an error calls a `checked`, against this
    /// schema, read for `name`: as [`check`](Self::check) runs it, without
    /// its words.
    ///
    /// # Errors
    ///
    /// How `value` does not pass the schema.
    pub(crate) async fn fits(
        self: &Arc<Self>,
        name: &str,
        value: &Value,
        checked: &'static str,
    ) -> Result<(), Unfit> {
        let ready = self.ready(name).await.map_err(Unfit::Invalid)?;
        let stack = ready
            .depth
            .check_stack(value)
            .ok_or_else(|| Unfit::Invalid(TOO_DEEP.to_owned()))?;
        let permit = depth::reader().await.map_err(Unfit::unread)?;
        let (sender, receiver) = oneshot::channel();
        let (this, value) = (Arc::clone(self), value.clone());
        depth::spawn(stack, move || {
            let outcome = this.check_here(&value, checked);
            drop(permit);
            drop(sender.send(outcome));
        })
        .map_err(Unfit::unread)?;
        receiver
            .await
            .unwrap_or_else(|_| Err(Unfit::unread(Unread::Panicked)))
    }

    /// The schema made ready, its validator built.
    ///
    /// # Errors
    ///
    /// Why the schema is invalid, or could not be read.
    async fn ready(self: &Arc<Self>, name: &str) -> Result<&Ready, String> {
        let ready = match self.plan.get_or_init(|| plan::plan(name, &self.schema)) {
            Plan::Invalid(why) => return Err(why.clone()),
            Plan::Ready(ready) => ready,
        };
        self.built(ready).await?;
        Ok(ready)
    }

    /// Waits until the validator is built, building it if no call is: the
    /// words of why the schema is invalid, if it is.
    ///
    /// # Errors
    ///
    /// Why the schema is invalid, or could not be read: no thread could be
    /// started to build it (a want that passes: nothing is kept, a later
    /// call tries again).
    async fn built(self: &Arc<Self>, ready: &Ready) -> Result<(), String> {
        loop {
            if let Some(built) = self.validator.get() {
                return built.as_ref().map(drop).map_err(Clone::clone);
            }
            if let Some(mut building) = self.under_way() {
                drop(building.wait_for(|kept| *kept).await);
                if self.validator.get().is_none() {
                    return Err(format!("{UNREAD}: {}", Unread::Panicked.words()));
                }
                continue;
            }
            let permit = depth::reader()
                .await
                .map_err(|why| format!("{UNREAD}: {}", why.words()))?;
            self.start_building(ready, permit)?;
        }
    }

    /// The build under way, if one started.
    fn under_way(&self) -> Option<watch::Receiver<bool>> {
        self.building
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Starts the build on a thread of its own, holding `permit`, unless
    /// one is under way or done.
    ///
    /// # Errors
    ///
    /// No thread could be started to build it.
    fn start_building(
        self: &Arc<Self>,
        ready: &Ready,
        permit: OwnedSemaphorePermit,
    ) -> Result<(), String> {
        let mut building = self.building.lock().unwrap_or_else(PoisonError::into_inner);
        if building.is_some() || self.validator.get().is_some() {
            return Ok(());
        }
        let Some(stack) = ready.depth.build_stack() else {
            return Err(TOO_DEEP.to_owned());
        };
        let (sender, receiver) = watch::channel(false);
        let this = Arc::clone(self);
        depth::spawn(stack, move || {
            this.build_here();
            drop(permit);
            sender.send_replace(true);
        })
        .map_err(|why| format!("{UNREAD}: {}", why.words()))?;
        *building = Some(receiver);
        Ok(())
    }

    /// Builds the validator on this thread, unless it is built.
    fn build_here(&self) {
        let Some(Plan::Ready(ready)) = self.plan.get() else {
            return;
        };
        self.validator.get_or_init(|| {
            std::panic::catch_unwind(AssertUnwindSafe(|| ready.built(&self.schema)))
                .unwrap_or_else(|_| Err(format!("{UNREAD}: {}", Unread::Panicked.words())))
                .map(Box::new)
        });
    }

    /// Checks `value`, a `checked`, on this thread against the validator
    /// built.
    fn check_here(&self, value: &Value, checked: &str) -> Result<(), Unfit> {
        match self.validator.get() {
            Some(Ok(validator)) => checked_within(validator, value, checked, budget::limit(value)),
            Some(Err(why)) => Err(Unfit::Invalid(why.clone())),
            None => Err(Unfit::Invalid(UNREAD.to_owned())),
        }
    }
}

/// How a value does not pass a schema.
#[derive(Debug)]
pub(crate) enum Unfit {
    /// The schema is invalid, or cannot be applied to the value: why.
    Invalid(String),
    /// The value breaks the schema.
    Broken(Broken),
}

/// How a value breaks a schema.
#[derive(Debug)]
pub(crate) struct Broken {
    /// The engine's words for the first error it finds, the value in them.
    words: String,
    /// Where the error nearest to the value's root is: the member it is in,
    /// or the one left out; `None` for the value as a whole.
    pub(crate) member: Option<String>,
    /// The keyword that error breaks.
    pub(crate) keyword: String,
}

impl Unfit {
    /// A reading that did not run to its end.
    fn unread(why: Unread) -> Self {
        Self::Invalid(format!("{UNREAD}: {}", why.words()))
    }

    /// The words of the MCP SDK's `RuntimeError` for the structured content
    /// of a result of the tool `name`.
    fn of_result(self, name: &str) -> String {
        match self {
            Self::Invalid(why) => format!("Invalid schema for tool {name}: {why}"),
            Self::Broken(broken) => format!(
                "Invalid structured content returned by tool {name}: {}",
                broken.words
            ),
        }
    }
}

/// The error of a value that tells best how it breaks its schema, its words
/// aside: the nearest to the root and, among members, the last by name, as
/// the reference implementation's `best_match` picks it. The keyword it
/// breaks is the engine's first there, and an `anyOf` or a `oneOf` itself,
/// where the reference implementation may name one of its branches'.
struct Nearest {
    depth: usize,
    member: Option<String>,
    /// The member a `required` misses.
    missing: Option<String>,
    keyword: String,
}

impl Nearest {
    fn of(error: &ValidationError<'_>) -> Self {
        let mut segments = error.instance_path().as_str().split('/').skip(1);
        let member = segments
            .next()
            .map(|first| first.replace("~1", "/").replace("~0", "~"));
        let missing = if let ValidationErrorKind::Required { property } = error.kind() {
            property.as_str().map(str::to_owned)
        } else {
            None
        };
        Self {
            depth: usize::from(member.is_some()) + segments.count(),
            member,
            missing,
            keyword: error.kind().keyword().to_owned(),
        }
    }

    /// Whether it tells better than `other`.
    fn beats(&self, other: &Self) -> bool {
        (other.depth, &self.member) > (self.depth, &other.member)
    }
}

#[cfg(test)]
impl OutputSchema {
    /// [`check`](Self::check) for a test without a runtime: runs it on one
    /// of its own.
    pub(crate) fn check_now(
        self: &Arc<Self>,
        name: &str,
        structured: Option<&Value>,
    ) -> Result<(), String> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(self.check(name, structured))
    }
}

/// `value`, which an error calls a `checked`, checked against `validator`
/// within `limit` steps, every error of it read: a document not held that it
/// reaches makes the schema invalid for it, whatever else it breaks, as the
/// reference implementation's reading fails as it reaches one; so does a
/// check that goes round a cycle of references ([`cycle`]), and one that runs
/// past its budget ([`budget`]).
fn checked_within(
    validator: &Validator<Metered>,
    value: &Value,
    checked: &str,
    limit: u64,
) -> Result<(), Unfit> {
    let mut first = None;
    let mut nearest: Option<Nearest> = None;
    let mut round = false;
    let mut reached = None;
    let within = budget::within(limit, || {
        reached = unresolvable::watching(|| {
            round = cycle::watching(|| {
                for error in validator.iter_errors(Instance(value)) {
                    first.get_or_insert_with(|| words(&error));
                    let found = Nearest::of(&error);
                    if nearest.as_ref().is_none_or(|held| found.beats(held)) {
                        nearest = Some(found);
                    }
                }
            });
        });
    });
    if within.is_none() {
        return Err(Unfit::Invalid(format!(
            "checking this {checked} is too costly (more than {limit} validation steps)"
        )));
    }
    if round {
        return Err(Unfit::Invalid(format!(
            "a cycle of references comes back to the same place of the {checked}"
        )));
    }
    if let Some(document) = reached {
        // A schema naming no base URI: its reference as the reference
        // implementation resolves it.
        let document = document
            .strip_prefix(reach::DEFAULT_BASE)
            .unwrap_or(&document);
        return Err(Unfit::Invalid(format!(
            "a reference names a document not held ({})",
            shown(document)
        )));
    }
    match first.zip(nearest) {
        None => Ok(()),
        Some((words, nearest)) => Err(Unfit::Broken(Broken {
            words,
            member: nearest.member.or(nearest.missing),
            keyword: nearest.keyword,
        })),
    }
}

/// What an invalid result's error says: the engine's words, the subschema
/// a `not` shows as the schema wrote it ([`adapted::unmetered`]).
fn words(error: &ValidationError<'_>) -> String {
    if let ValidationErrorKind::Not { schema } = error.kind() {
        format!(
            "{} is not allowed for {}",
            adapted::unmetered(schema),
            error.instance()
        )
    } else {
        error.to_string()
    }
}

/// A member a dialect reads as no keyword: an annotation, which every
/// result keeps.
struct NoKeyword;

impl<'i> Keyword<'i, Metered> for NoKeyword {
    fn validate(&self, _instance: Instance<'i>) -> Result<(), ValidationError<'i>> {
        Ok(())
    }

    fn is_valid(&self, _instance: Instance<'i>) -> bool {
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
mod budget_tests;
#[cfg(test)]
mod cost_tests;
#[cfg(test)]
mod stress;
#[cfg(test)]
mod tests;
