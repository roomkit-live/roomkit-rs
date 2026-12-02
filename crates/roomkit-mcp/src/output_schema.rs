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
//! engine reads by recursion: a schema it would go too deep in is invalid,
//! and a deep reading runs on a thread with a stack of its own ([`depth`]).

mod adapted;
mod cycle;
mod depth;
mod reach;
mod subschemas;
mod unresolvable;
mod written;

use std::sync::OnceLock;

use depth::{Depth, Unread};
use jsonschema::error::ValidationErrorKind;
use jsonschema::{Draft, Keyword, ReferencingError, ValidationError, Validator};
use reach::Reach;
use roomkit_core::rules::python_repr;
use serde_json::Value;
use subschemas::Keywords;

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
/// ([`depth::LIMIT`]): the reference implementation's words for a schema
/// past its stack.
const TOO_DEEP: &str = "it nests too deep to be read";

/// What a reading that could not run says, before why.
const UNREAD: &str = "it could not be read";

/// A tool's output schema as its listing gave it, read at the tool's first
/// result and kept with the listing (Python's `SchemaReading`, kept per
/// tool by the provider).
#[derive(Debug)]
pub(crate) struct OutputSchema {
    schema: Value,
    reading: OnceLock<Reading>,
}

/// An output schema as read: the validator a result is checked with and
/// how deep the engine goes, or why the schema is invalid.
enum Reading {
    Read {
        validator: Box<Validator>,
        depth: Depth,
    },
    Invalid(String),
}

impl std::fmt::Debug for Reading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { depth, .. } => f.debug_struct("Read").field("depth", depth).finish(),
            Self::Invalid(why) => f.debug_tuple("Invalid").field(why).finish(),
        }
    }
}

impl Drop for OutputSchema {
    fn drop(&mut self) {
        if let Some(reading) = self.reading.take() {
            dropped(reading);
        }
    }
}

impl OutputSchema {
    /// The output schema `schema`, not read yet.
    pub(crate) fn new(schema: Value) -> Self {
        Self {
            schema,
            reading: OnceLock::new(),
        }
    }

    /// Checks `structured`, the structured content of a successful result
    /// of the tool `name`, against this schema, read at the first check.
    ///
    /// # Errors
    ///
    /// Returns the words of the MCP SDK's `RuntimeError`: a result without
    /// structured content (absent or `null`), a schema that is invalid, or
    /// a result that breaks it.
    pub(crate) fn check(&self, name: &str, structured: Option<&Value>) -> Result<(), String> {
        let Some(structured) = structured.filter(|content| !content.is_null()) else {
            return Err(format!(
                "Tool {name} has an output schema but did not return structured content"
            ));
        };
        let invalid = |why: &str| format!("Invalid schema for tool {name}: {why}");
        match self.reading(name).map_err(|why| invalid(&why))? {
            Reading::Invalid(why) => Err(invalid(why)),
            Reading::Read { validator, depth } => {
                let levels = depth.check(structured);
                if levels > depth::LIMIT {
                    return Err(invalid(TOO_DEEP));
                }
                depth::within(levels, || checked(name, validator, structured))
                    .unwrap_or_else(|why| Err(invalid(&format!("{UNREAD}: {}", why.words()))))
            }
        }
    }

    /// This schema as read, the first call reading it for the tool `name`
    /// and keeping it.
    ///
    /// # Errors
    ///
    /// Why it could not be read this time, which a later call reads again:
    /// no thread could be started for a deep reading.
    fn reading(&self, name: &str) -> Result<&Reading, String> {
        if let Some(reading) = self.reading.get() {
            return Ok(reading);
        }
        if let Err(read_meanwhile) = self.reading.set(read(name, &self.schema)?) {
            dropped(read_meanwhile);
        }
        self.reading
            .get()
            .ok_or_else(|| format!("{UNREAD}: it was not kept"))
    }
}

/// Drops `reading`: a validator is dropped by recursion as deep as it was
/// built, so a deep one on a thread with the stack it was built with. One
/// whose drop cannot run there is leaked, never dropped on a stack it
/// would overflow.
fn dropped(reading: Reading) {
    if let Reading::Read { validator, depth } = reading
        && depth::within(depth.reading(), move || drop(validator)).is_err()
    {
        tracing::warn!(
            target: "roomkit::mcp",
            "an output schema's validator is left undropped"
        );
    }
}

/// `structured` checked against `validator`, every error of it read: a
/// document not held that it reaches makes the schema invalid for it,
/// whatever else it breaks, as the reference implementation's reading
/// fails as it reaches one.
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

/// `schema`, the output schema the tool `name` was listed with, as read:
/// the subschemas it writes and those its references reach checked, then
/// built by the engine, on a thread of its own when it goes deep.
///
/// # Errors
///
/// Why it could not be read this time: no thread could be started for it,
/// a want that passes, so the reading is not kept.
fn read(name: &str, schema: &Value) -> Result<Reading, String> {
    let reading = dialect(name, schema)
        .map_err(Unkept::Invalid)
        .and_then(|draft| {
            let reach = Reach::of(draft, schema);
            let keywords = Keywords::of(draft);
            let subschemas = reach.subschemas(&keywords);
            let written = subschemas
                .iter()
                .filter_map(|node| reach.value(*node).and_then(Value::as_object));
            written::check(written, keywords.references)?;
            let secret = unresolvable::secret();
            let adapted = adapt(draft, schema, &reach, &subschemas, &secret);
            let given = adapted.as_ref().unwrap_or(schema);
            let depth = if adapted.is_some() {
                Depth::of(&Reach::of(draft, given).graph())
            } else {
                Depth::of(&reach.graph())
            };
            if depth.too_deep() {
                return Err(Unkept::Invalid(TOO_DEEP.to_owned()));
            }
            let built = depth::within(depth.reading(), || built(draft, given, &secret))?;
            let validator = built.map_err(|error| invalid(&error, &reach))?;
            Ok((validator, depth))
        });
    match reading {
        Ok((validator, depth)) => Ok(Reading::Read {
            validator: Box::new(validator),
            depth,
        }),
        Err(Unkept::Invalid(why)) => Ok(Reading::Invalid(why)),
        Err(Unkept::Unread(Unread::Panicked)) => Ok(Reading::Invalid(format!(
            "{UNREAD}: {}",
            Unread::Panicked.words()
        ))),
        Err(Unkept::Unread(why @ Unread::NoThread)) => Err(format!("{UNREAD}: {}", why.words())),
    }
}

/// Why a reading gave no validator: the schema is invalid, or the reading
/// did not run to its end.
enum Unkept {
    Invalid(String),
    Unread(Unread),
}

impl From<String> for Unkept {
    fn from(why: String) -> Self {
        Self::Invalid(why)
    }
}

impl From<Unread> for Unkept {
    fn from(why: Unread) -> Self {
        Self::Unread(why)
    }
}

/// The dialect `schema` is read in, by the URI its `$schema` names exactly:
/// none, or an unknown one, read as 2020-12, the unknown one with a
/// warning naming the tool `name`.
///
/// # Errors
///
/// Why the schema is invalid: it names Draft 3.
fn dialect(name: &str, schema: &Value) -> Result<Draft, String> {
    let Some(named) = schema.get("$schema").and_then(Value::as_str) else {
        return Ok(Draft::Draft202012);
    };
    let uri = named.strip_suffix('#').unwrap_or(named);
    if uri == DRAFT_3 {
        return Err(format!(
            "JSON Schema Draft 3 is not read ({})",
            shown(named)
        ));
    }
    if let Some((_, draft)) = DIALECTS.iter().find(|(dialect, _)| *dialect == uri) {
        return Ok(*draft);
    }
    tracing::warn!(
        target: "roomkit::mcp",
        tool = %python_repr(name),
        "MCP tool {}: its output schema names an unknown dialect ({}); read as 2020-12",
        python_repr(name),
        shown(named)
    );
    Ok(Draft::Draft202012)
}

/// The validator `schema` reads as in `draft`: formats unchecked, each
/// document not held a placeholder, the members the reference
/// implementation reads as annotations no keyword ([`ANNOTATIONS`]),
/// adapted where the engine reads it otherwise than the rule
/// ([`adapted`]).
///
/// # Errors
///
/// Why the schema is invalid, in words naming what made it so.
fn built(
    draft: Draft,
    schema: &Value,
    secret: &str,
) -> Result<Validator, ValidationError<'static>> {
    let (placeholders, markers) = (secret.to_owned(), secret.to_owned());
    let mut options = jsonschema::options()
        .with_draft(draft)
        .should_validate_formats(false)
        .with_retriever(unresolvable::Placeholder::new(secret.to_owned()))
        .with_keyword(unresolvable::KEYWORD, move |_, value, _| {
            Ok(unresolvable::keyword(&placeholders, value))
        })
        .with_keyword(cycle::KEYWORD, move |_, value, _| {
            Ok(cycle::keyword(&markers, value))
        });
    for (member, drafts) in ANNOTATIONS {
        if drafts.contains(&draft) {
            options = options.with_keyword(member, |_, _, _| {
                let keyword: Box<dyn for<'i> Keyword<'i>> = Box::new(NoKeyword);
                Ok(keyword)
            });
        }
    }
    options.build(schema)
}

/// `schema` as the engine is given it ([`adapted`]): each subschema the
/// reading reads, `subschemas` in `reach`, and each reference of a cycle at
/// one place of a result; `None` when the engine reads it as written.
fn adapt(
    draft: Draft,
    schema: &Value,
    reach: &Reach<'_>,
    subschemas: &[usize],
    secret: &str,
) -> Option<Value> {
    let keywords = Keywords::of(draft);
    let pointers: Vec<String> = subschemas.iter().map(|node| reach.pointer(*node)).collect();
    let cycles: Vec<adapted::Site> = reach
        .cycle_sites(subschemas, keywords.references)
        .into_iter()
        .map(|(node, keyword, target)| adapted::Site {
            pointer: reach.pointer(node),
            keyword,
            target,
        })
        .collect();
    adapted::adapted(draft, schema, &pointers, &cycles, secret)
}

/// The members the engine checks a result against where the reference
/// implementation reads them as annotations, and the dialects read in
/// which it does: `dependencies`, no keyword since 2019-09; Draft 7's
/// `contentMediaType` and `contentEncoding`, which the engine asserts.
const ANNOTATIONS: [(&str, &[Draft]); 3] = [
    ("dependencies", &[Draft::Draft201909, Draft::Draft202012]),
    ("contentMediaType", &[Draft::Draft7]),
    ("contentEncoding", &[Draft::Draft7]),
];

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

/// Why the engine refused a schema, in the reference implementation's
/// words where it names a reference, the reference as written when `reach`
/// met its failure, bounded.
fn invalid(error: &ValidationError<'_>, reach: &Reach<'_>) -> String {
    let ValidationErrorKind::Referencing(error) = error.kind() else {
        return bounded(&error.to_string());
    };
    let written = reach.failed_reference(&error.to_string());
    let named = |fallback: String| shown(written.map_or(&fallback, |reference| reference));
    match error {
        ReferencingError::Unretrievable { uri, .. } if is_draft_3(uri) => {
            format!("JSON Schema Draft 3 is not read ({})", shown(uri))
        }
        ReferencingError::PointerToNowhere { pointer }
        | ReferencingError::InvalidPercentEncoding { pointer, .. }
        | ReferencingError::InvalidArrayIndex { pointer, .. } => {
            format!(
                "a reference names nothing ({})",
                named(format!("#{pointer}"))
            )
        }
        ReferencingError::NoSuchAnchor { anchor } | ReferencingError::InvalidAnchor { anchor } => {
            format!(
                "a reference names nothing ({})",
                named(format!("#{anchor}"))
            )
        }
        ReferencingError::InvalidUri(_) => {
            format!(
                "a reference is no URI reference ({})",
                bounded(&error.to_string())
            )
        }
        ReferencingError::Unretrievable { .. }
        | ReferencingError::UnknownSpecification { .. }
        | ReferencingError::CircularMetaschema { .. } => {
            format!(
                "a reference cannot be read ({})",
                bounded(&error.to_string())
            )
        }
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
mod tests;
