//! An output schema made ready for the engine, once per listing, on the
//! caller's thread: what this code reads of it never recurses, so any
//! thread does. Its dialect, the subschemas it writes and those its
//! references reach checked, the copy the engine is given ([`super::adapted`]),
//! and how deep the engine goes ([`super::depth`]); the validator is built
//! later, on a thread of its own ([`Ready::built`]).

use jsonschema::error::ValidationErrorKind;
use jsonschema::{Draft, Keyword, ReferencingError, ValidationError, Validator};
use roomkit_core::rules::python_repr;
use serde_json::Value;

use super::depth::{Depth, UNEVALUATED};
use super::reach::Reach;
use super::subschemas::Keywords;
use super::{
    DIALECTS, DRAFT_3, NoKeyword, TOO_DEEP, adapted, bounded, cycle, is_draft_3, shown,
    unresolvable, written,
};

/// An output schema made ready for the engine, or why it is invalid.
#[derive(Debug)]
pub(super) enum Plan {
    Invalid(String),
    Ready(Ready),
}

/// An output schema the engine can build.
#[derive(Debug)]
pub(super) struct Ready {
    draft: Draft,
    /// The copy the engine is given, when it is not given the schema.
    given: Option<Value>,
    /// The reading's secret, which its placeholders and markers carry.
    secret: String,
    pub(super) depth: Depth,
    /// Each reference that names nothing, by the words the engine says of
    /// it, and the reference as written.
    failures: Vec<(String, String)>,
}

/// `schema`, the output schema the tool `name` was listed with, made ready.
pub(super) fn plan(name: &str, schema: &Value) -> Plan {
    let draft = match dialect(name, schema) {
        Ok(draft) => draft,
        Err(why) => return Plan::Invalid(why),
    };
    let reach = Reach::of(draft, schema);
    let keywords = Keywords::of(draft);
    let subschemas = reach.subschemas(&keywords);
    let written = subschemas
        .iter()
        .filter_map(|node| reach.value(*node).and_then(Value::as_object));
    if let Err(why) = written::check(written, keywords.references) {
        return Plan::Invalid(why);
    }
    let secret = unresolvable::secret();
    let given = adapt(draft, schema, &reach, &subschemas, &secret);
    let depth = match &given {
        Some(given) => depth_of(&Reach::of(draft, given), &keywords),
        None => depth_of(&reach, &keywords),
    };
    if depth.build_stack().is_none() {
        return Plan::Invalid(TOO_DEEP.to_owned());
    }
    Plan::Ready(Ready {
        draft,
        given,
        secret,
        depth,
        failures: reach.failures(),
    })
}

/// How deep the engine goes in the schema `reach` holds.
fn depth_of(reach: &Reach<'_>, keywords: &Keywords) -> Depth {
    let subschemas = reach.subschemas(keywords);
    Depth::of(
        &reach.graph(),
        &reach.same_place_graph(&subschemas),
        reach.writes_any(&UNEVALUATED),
        reach.bindings(),
    )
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

impl Ready {
    /// The validator the schema, `schema` as listed, reads as: formats
    /// unchecked, each document not held a placeholder, the members the
    /// reference implementation reads as annotations no keyword
    /// ([`ANNOTATIONS`]), the copy the engine is given where it reads the
    /// schema otherwise than the rule.
    ///
    /// # Errors
    ///
    /// Why the schema is invalid, in words naming what made it so.
    pub(super) fn built(&self, schema: &Value) -> Result<Validator, String> {
        let schema = self.given.as_ref().unwrap_or(schema);
        let (placeholders, markers) = (self.secret.clone(), self.secret.clone());
        let mut options = jsonschema::options()
            .with_draft(self.draft)
            .should_validate_formats(false)
            .with_retriever(unresolvable::Placeholder::new(self.secret.clone()))
            .with_keyword(unresolvable::KEYWORD, move |_, value, _| {
                Ok(unresolvable::keyword(&placeholders, value))
            })
            .with_keyword(cycle::KEYWORD, move |_, value, _| {
                Ok(cycle::keyword(&markers, value))
            });
        for (member, drafts) in ANNOTATIONS {
            if drafts.contains(&self.draft) {
                options = options.with_keyword(member, |_, _, _| {
                    let keyword: Box<dyn for<'i> Keyword<'i>> = Box::new(NoKeyword);
                    Ok(keyword)
                });
            }
        }
        options
            .build(schema)
            .map_err(|error| invalid(&error, &self.failures))
    }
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
        .map(|(node, keyword, named)| adapted::Site {
            pointer: reach.pointer(node),
            keyword,
            named,
        })
        .collect();
    adapted::adapted(draft, schema, &pointers, &cycles, reach.base(), secret)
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

/// Why the engine refused a schema, in the reference implementation's
/// words where it names a reference, the reference as written when the
/// reach met its failure (`failures`), bounded.
fn invalid(error: &ValidationError<'_>, failures: &[(String, String)]) -> String {
    let ValidationErrorKind::Referencing(error) = error.kind() else {
        return bounded(&error.to_string());
    };
    let words = error.to_string();
    let written = failures
        .iter()
        .find(|(failure, _)| *failure == words)
        .map(|(_, reference)| reference.as_str());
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
