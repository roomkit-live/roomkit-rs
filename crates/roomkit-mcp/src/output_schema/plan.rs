//! An output schema made ready for the engine, once per listing, on the
//! caller's thread: what this code reads of it never recurses, so any
//! thread does. Its dialect, the subschemas it writes and those its
//! references reach checked, what reading it costs ([`super::cost`]), the
//! copy the engine is given ([`super::adapted`]), and how deep the engine
//! goes ([`super::depth`]); the validator is built later, on a thread of
//! its own ([`Ready::built`]). A schema two engines would resolve apart is
//! refused ([`declarations`]), and one too costly to check, for its
//! meta-schema first, then for a reference naming nothing, as the reference
//! implementation checks them in that order; the engine is given a copy
//! declaring nothing where the reference implementation's crawl declares
//! nothing, and what reading costs is counted on the schema as listed, its
//! references resolved as in that copy.

use std::collections::HashSet;

use jsonschema::error::ValidationErrorKind;
use jsonschema::{Draft, Keyword, ReferencingError, ValidationError, Validator};
use roomkit_core::rules::python_repr;
use serde_json::Value;

use super::depth::{Depth, UNEVALUATED};
use super::metered::Metered;
use super::reach::{Reach, Reached};
use super::subschemas::Keywords;
use super::{
    DIALECTS, DRAFT_3, NoKeyword, TOO_DEEP, adapted, bounded, budget, cost, cycle, declarations,
    is_draft_3, patterns, shown, unresolvable, written,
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
    /// Why the schema is invalid when it is read so before it is built:
    /// nothing is built, the schema only checked against its dialect's
    /// meta-schema first ([`Ready::built`]).
    refused: Option<String>,
    /// Whether the engine is given a copy declaring nothing where the
    /// reference implementation's crawl declares nothing
    /// ([`declarations::undeclared`]): the schema as listed is checked
    /// against its dialect's meta-schema first, as that implementation
    /// checks it.
    undeclared: bool,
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
    if let Err(why) = written::check(written, keywords.references)
        .and_then(|()| written::check_resolvable(draft, schema, &keywords))
    {
        return Plan::Invalid(why);
    }
    let copy = declarations::undeclared(draft, schema, &reach);
    // The schema as listed, its references resolved as in the copy, which
    // the reference implementation's crawl reads alike.
    let resolved = copy
        .as_ref()
        .and_then(|copy| Reach::of(draft, copy).with_objects_of(&reach));
    let resolved = resolved.as_ref().unwrap_or(&reach);
    if let Some(why) = apart(draft, schema, resolved) {
        return refused(draft, &reach, &keywords, why);
    }
    // What reading costs is counted on the schema as listed, as the
    // reference implementation resolves it: the copy is the engine's.
    let costly = cost::too_costly(draft, schema, resolved);
    match copy {
        Some(copy) => {
            let copied = Reach::of(draft, &copy);
            ready(draft, &copy, &copied, &keywords, costly, true)
        }
        None => ready(draft, schema, &reach, &keywords, costly, false),
    }
}

/// `schema`, read in `draft`, its references resolved in `reach`, made
/// ready for the engine, or to say why it is invalid where reading it is
/// too costly (`costly`) or where a reference the root's dialect applies
/// reaches no schema; `copied` where it is a copy of the schema as listed, which
/// the engine is given.
fn ready(
    draft: Draft,
    schema: &Value,
    reach: &Reach<'_>,
    keywords: &Keywords,
    costly: Option<String>,
    copied: bool,
) -> Plan {
    if let Some(why) = costly {
        return too_costly(draft, schema, reach, keywords, why);
    }
    // Where a reference misses, or a pattern is written: the reference
    // implementation reads one only where the root's dialect applies it,
    // as written, and a 2019-09 `$recursiveRef` through its resource's root
    // too; the engine fails on the references it compiles, and on those
    // the copy it is given makes it compile as written.
    let applied = if reach.misses() || reach.writes_any(&patterns::PATTERNS) {
        cost::applied(draft, schema, reach)
    } else {
        HashSet::new()
    };
    let compiled = if reach.misses() {
        cost::compiled(draft, schema, reach)
    } else {
        HashSet::new()
    };
    if let Err(why) = patterns::check(draft, reach, &applied) {
        return refused(draft, reach, keywords, why);
    }
    if let Some(written) = reach.no_schema_among(&applied, keywords.references) {
        let why = format!("a reference names no schema ({})", shown(written));
        return refused(draft, reach, keywords, why);
    }
    let secret = unresolvable::secret();
    let adapted = adapt(draft, schema, reach, &reach.subschemas(keywords), &secret);
    let depth = match &adapted {
        Some(given) => depth_of(&Reach::of(draft, given), keywords),
        None => depth_of(reach, keywords),
    };
    if depth.build_stack().is_none() {
        return Plan::Invalid(TOO_DEEP.to_owned());
    }
    Plan::Ready(Ready {
        draft,
        given: adapted.or_else(|| copied.then(|| schema.clone())),
        secret,
        depth,
        failures: reach.failures_among(&(&compiled | &applied), keywords.references),
        refused: None,
        undeclared: copied,
    })
}

/// Why two engines would resolve the references of `schema`, read in
/// `draft`, apart, if they would: one anchor name two subschemas of one
/// resource declare, then an identifier outside the subschemas in a
/// subschema applied to a result, its references resolved in `reach`
/// ([`declarations`]).
fn apart(draft: Draft, schema: &Value, reach: &Reach<'_>) -> Option<String> {
    if let Some(anchor) = declarations::declared_twice(draft, schema) {
        return Some(format!(
            "an anchor is declared twice in one resource ({})",
            shown(&anchor)
        ));
    }
    declarations::applied_outside(draft, schema, reach).map(|via| {
        format!(
            "a reference reaches an identifier outside the subschemas ({})",
            shown(&via)
        )
    })
}

/// `schema`, read in `draft`, too costly to check (`why`), made ready to
/// say why it is invalid in the reference implementation's order: by its
/// dialect's meta-schema, then by a reference naming nothing where the
/// engine compiles it, then by its cost.
fn too_costly(
    draft: Draft,
    schema: &Value,
    reach: &Reach<'_>,
    keywords: &Keywords,
    why: String,
) -> Plan {
    let compiled = cost::compiled(draft, schema, reach);
    let why = reach
        .failure_among(&compiled, keywords.references)
        .map_or(why, |failure| {
            unresolved(&failure.error, Some(&failure.written))
        });
    refused(draft, reach, keywords, why)
}

/// The schema `reach` holds, read in `draft`, invalid for `why`, made ready
/// to say so after its dialect's meta-schema, which the reference
/// implementation checks first: by recursion, on the build's thread
/// ([`Ready::built`]); nothing is built.
fn refused(draft: Draft, reach: &Reach<'_>, keywords: &Keywords, why: String) -> Plan {
    let depth = depth_of(reach, keywords);
    if depth.build_stack().is_none() {
        return Plan::Invalid(TOO_DEEP.to_owned());
    }
    Plan::Ready(Ready {
        draft,
        given: None,
        secret: String::new(),
        depth,
        failures: Vec::new(),
        refused: Some(why),
        undeclared: false,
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

#[cfg(test)]
impl Ready {
    /// What the engine is given for `schema`, the schema as listed.
    pub(super) fn given<'v>(&'v self, schema: &'v Value) -> &'v Value {
        self.given.as_ref().unwrap_or(schema)
    }
}

impl Ready {
    /// The validator the schema, `schema` as listed, reads as: formats
    /// unchecked, each document not held a placeholder, the members the
    /// reference implementation reads as annotations no keyword
    /// ([`ANNOTATIONS`]), the copy the engine is given where it reads the
    /// schema otherwise than the rule. A schema refused before it is built
    /// ([`refused`](Self::refused)) is only checked against its dialect's
    /// meta-schema, which a build does first.
    ///
    /// # Errors
    ///
    /// Why the schema is invalid, in words naming what made it so.
    pub(super) fn built(&self, schema: &Value) -> Result<Validator<Metered>, String> {
        if self.refused.is_some() || self.undeclared {
            // The schema as listed, as the reference implementation checks it.
            if let Some(why) = meta_schema_check(self.draft, schema) {
                return Err(why);
            }
        }
        if let Some(refused) = &self.refused {
            return Err(refused.clone());
        }
        let schema = self.given.as_ref().unwrap_or(schema);
        let (placeholders, markers, meters) = (
            self.secret.clone(),
            self.secret.clone(),
            self.secret.clone(),
        );
        let mut options = jsonschema::options_for::<Metered>()
            .with_draft(self.draft)
            .should_validate_formats(false)
            .with_retriever(unresolvable::Placeholder::new(self.secret.clone()))
            .with_keyword(unresolvable::KEYWORD, move |_, value, _| {
                Ok(unresolvable::keyword(&placeholders, value))
            })
            .with_keyword(cycle::KEYWORD, move |_, value, _| {
                Ok(cycle::keyword(&markers, value))
            })
            .with_keyword(budget::METER, move |_, value, _| {
                Ok(budget::keyword(&meters, value))
            });
        for (member, drafts) in ANNOTATIONS {
            if drafts.contains(&self.draft) {
                options = options.with_keyword(member, |_, _, _| {
                    let keyword: Box<dyn for<'i> Keyword<'i, Metered>> = Box::new(NoKeyword);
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
    let sites = reach.cycle_sites(subschemas, keywords.references);
    let chains = chains(draft, reach, subschemas, &sites);
    let cycles: Vec<adapted::Site> = sites
        .into_iter()
        .map(|(node, keyword, named)| adapted::Site {
            pointer: reach.pointer(node),
            keyword,
            named,
        })
        .collect();
    let metered: Vec<String> = if reach.names_a_dialect_below() {
        reach
            .subschemas(&Keywords::every())
            .iter()
            .map(|node| reach.pointer(*node))
            .collect()
    } else {
        pointers.clone()
    };
    let changes = adapted::Changes {
        subschemas: &pointers,
        metered: &metered,
        chains: &chains,
        cycles: &cycles,
    };
    adapted::adapted(draft, schema, &changes, reach.base(), secret)
}

/// Each Draft 4 to 7 `$ref` among `subschemas` naming a subschema that is
/// nothing but a `$ref`, by its JSON pointer, and the URI naming the end of
/// that chain; none in a schema naming a dialect below its root, where a
/// subschema may read the siblings of its `$ref`. A chain stops before a
/// reference of a cycle (`sites`), which is wrapped in its markers.
fn chains(
    draft: Draft,
    reach: &Reach<'_>,
    subschemas: &[usize],
    sites: &[(usize, &'static str, String)],
) -> Vec<(String, String)> {
    let legacy = matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7);
    if !legacy || reach.names_a_dialect_below() {
        return Vec::new();
    }
    let sites: HashSet<usize> = sites.iter().map(|(node, _, _)| *node).collect();
    let mut chains = Vec::new();
    for &node in subschemas {
        let Some(Reached::Node(mut next)) = reach.reference(node, "$ref") else {
            continue;
        };
        if sites.contains(&node) {
            continue;
        }
        let mut seen = HashSet::from([node]);
        let mut end = None;
        while seen.insert(next) && !sites.contains(&next) {
            let (Some(Reached::Node(after)), Some(named)) =
                (reach.reference(next, "$ref"), reach.named(next, "$ref"))
            else {
                break;
            };
            end = Some(named.to_owned());
            next = after;
        }
        if let Some(end) = end {
            chains.push((reach.pointer(node), end));
        }
    }
    chains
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

/// Why `schema` breaks the meta-schema of `draft`, in the words the
/// engine's build gives, which checks it first; `None` where it does not.
fn meta_schema_check(draft: Draft, schema: &Value) -> Option<String> {
    let validator = match draft {
        Draft::Draft4 => jsonschema::draft4::meta::validator(),
        Draft::Draft6 => jsonschema::draft6::meta::validator(),
        Draft::Draft7 => jsonschema::draft7::meta::validator(),
        Draft::Draft201909 => jsonschema::draft201909::meta::validator(),
        // 2020-12, and any dialect read as it.
        Draft::Draft202012 | Draft::Unknown | _ => jsonschema::draft202012::meta::validator(),
    };
    validator
        .validate(schema)
        .err()
        .map(|error| bounded(&error.to_string()))
}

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
    unresolved(error, written)
}

/// Why a reference the engine could not resolve (`error`) makes a schema
/// invalid, in the reference implementation's words, naming the reference
/// as `written` where it is known, bounded.
fn unresolved(error: &ReferencingError, written: Option<&str>) -> String {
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
        // The last three are about Open API documents, which an output
        // schema never registers.
        ReferencingError::Unretrievable { .. }
        | ReferencingError::UnknownSpecification { .. }
        | ReferencingError::CircularMetaschema { .. }
        | ReferencingError::DuplicateUri { .. }
        | ReferencingError::OpenApiDocumentInBundle { .. }
        | ReferencingError::OutsideSchemaObjects { .. } => {
            format!(
                "a reference cannot be read ({})",
                bounded(&error.to_string())
            )
        }
    }
}
