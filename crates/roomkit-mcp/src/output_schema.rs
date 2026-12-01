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
//! The engine is `jsonschema`, which resolves every reference it compiles
//! as it builds a validator, so a fragment naming nothing fails the build.
//! Adapters bring it to the rule:
//! - a document not held is retrieved as a placeholder, whose keyword marks
//!   the schema invalid for the result that visits it ([`unresolvable`]);
//! - what the engine does not refuse itself (Draft 3 in a subschema, a
//!   reference it does not crawl) is read first ([`written`]);
//! - where the engine reads a keyword otherwise than the rule (an `if`
//!   alone, a 2019-09 `$recursiveRef`), it is given a copy that reads the
//!   same ([`adapted`]); the members the rule reads as annotations
//!   (`dependencies` since 2019-09, Draft 7's `contentMediaType` and
//!   `contentEncoding`) are no keyword to it.
//!
//! A tool's schema is read once per listing, at its first result, and the
//! validator kept with the listing: nothing is built again per call, the
//! visit of a placeholder being recorded per validation, on its thread. The
//! engine reads by recursion: a schema it would go too deep in is invalid,
//! and a deep reading runs on a thread with a stack of its own ([`depth`]).

mod adapted;
mod depth;
mod subschemas;
mod unresolvable;
mod written;

use std::sync::OnceLock;

use jsonschema::error::ValidationErrorKind;
use jsonschema::{Draft, Keyword, ReferencingError, ValidationError, Validator};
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
/// ([`depth::LIMIT`]): the reference implementation's words for a schema
/// past its stack.
const TOO_DEEP: &str = "it nests too deep to be read";

/// A tool's output schema as its listing gave it, read at the tool's first
/// result and kept with the listing (Python's `SchemaReading`, kept per
/// tool by the provider).
#[derive(Debug)]
pub(crate) struct OutputSchema {
    schema: Value,
    reading: OnceLock<Reading>,
}

/// An output schema as read: the validator a result is checked with and
/// how deep its reading went, or why the schema is invalid.
enum Reading {
    Read {
        validator: Box<Validator>,
        levels: usize,
    },
    Invalid(String),
}

impl std::fmt::Debug for Reading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read { levels, .. } => f.debug_struct("Read").field("levels", levels).finish(),
            Self::Invalid(why) => f.debug_tuple("Invalid").field(why).finish(),
        }
    }
}

impl Drop for OutputSchema {
    /// A validator is dropped by recursion as deep as it was built: a deep
    /// one on a thread with the stack it was built with.
    fn drop(&mut self) {
        if let Some(Reading::Read { validator, levels }) = self.reading.take() {
            depth::within(levels, move || drop(validator));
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
        match self.reading.get_or_init(|| read(name, &self.schema)) {
            Reading::Invalid(why) => Err(format!("Invalid schema for tool {name}: {why}")),
            Reading::Read { validator, levels } => {
                let levels = depth::of_check(*levels, structured);
                if levels > depth::LIMIT {
                    return Err(format!("Invalid schema for tool {name}: {TOO_DEEP}"));
                }
                depth::within(levels, || checked(name, validator, structured))
                    .unwrap_or_else(|| Err(format!("Invalid schema for tool {name}: {TOO_DEEP}")))
            }
        }
    }
}

/// `structured` checked against `validator`, every error of it read: a
/// document not held that it reaches makes the schema invalid for it,
/// whatever else it breaks, as the reference implementation's reading
/// fails as it reaches one.
fn checked(name: &str, validator: &Validator, structured: &Value) -> Result<(), String> {
    let mut first = None;
    let reached = unresolvable::watching(|| {
        for error in validator.iter_errors(structured) {
            first.get_or_insert_with(|| error.to_string());
        }
    });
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
/// the engine's build on a thread of its own when it goes deep.
fn read(name: &str, schema: &Value) -> Reading {
    let levels = depth::of_schema(schema);
    let reading = dialect(name, schema).and_then(|draft| {
        written::check(draft, schema)?;
        if levels > depth::LIMIT {
            return Err(TOO_DEEP.to_owned());
        }
        depth::within(levels, || built(draft, schema)).unwrap_or_else(|| Err(TOO_DEEP.to_owned()))
    });
    match reading {
        Ok(validator) => Reading::Read {
            validator: Box::new(validator),
            levels,
        },
        Err(why) => Reading::Invalid(why),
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
fn built(draft: Draft, schema: &Value) -> Result<Validator, String> {
    let secret = unresolvable::secret();
    let adapted = adapted::adapted(draft, schema, &secret);
    let schema = adapted.as_ref().unwrap_or(schema);
    let mut options = jsonschema::options()
        .with_draft(draft)
        .should_validate_formats(false)
        .with_retriever(unresolvable::Placeholder::new(secret.clone()))
        .with_keyword(unresolvable::KEYWORD, move |_, value, _| {
            Ok(unresolvable::keyword(&secret, value))
        });
    for (member, drafts) in ANNOTATIONS {
        if drafts.contains(&draft) {
            options = options.with_keyword(member, |_, _, _| {
                let keyword: Box<dyn for<'i> Keyword<'i>> = Box::new(NoKeyword);
                Ok(keyword)
            });
        }
    }
    options.build(schema).map_err(|error| invalid(&error))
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
/// words where it names a reference, bounded.
fn invalid(error: &ValidationError<'_>) -> String {
    let ValidationErrorKind::Referencing(error) = error.kind() else {
        return bounded(&error.to_string());
    };
    match error {
        ReferencingError::Unretrievable { uri, .. } if is_draft_3(uri) => {
            format!("JSON Schema Draft 3 is not read ({})", shown(uri))
        }
        ReferencingError::PointerToNowhere { pointer }
        | ReferencingError::InvalidPercentEncoding { pointer, .. }
        | ReferencingError::InvalidArrayIndex { pointer, .. } => {
            format!(
                "a reference names nothing ({})",
                shown(&format!("#{pointer}"))
            )
        }
        ReferencingError::NoSuchAnchor { anchor } | ReferencingError::InvalidAnchor { anchor } => {
            format!(
                "a reference names nothing ({})",
                shown(&format!("#{anchor}"))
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
