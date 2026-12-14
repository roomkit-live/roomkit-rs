//! The patterns an output schema applies, read as JSON Schema writes them
//! (RFC §21.2, RK-21.2-062): ECMA-262 regular expressions with the u flag.
//!
//! The engine translates a pattern for fancy-regex, which reads some that
//! ECMA-262 refuses: an inline flag (`(?i)`), a named group written
//! `(?P<n>…)`, `\A`, a possessive quantifier (`a++`), `\-` outside a class.
//! So each pattern the dialect applies, and each name of
//! `patternProperties`, is read here by the regress crate, an ECMA-262
//! engine, as the reference implementation's `regress` binding reads it:
//! one it refuses invalidates the schema, whether a result reaches it or
//! not. How large a repetition an engine compiles is its own: the engine's
//! limits stay.
//!
//! regress compiles by recursion, once for each alternative and each group
//! a pattern nests, and keeps a property escape (`\p{L}`) as a few KiB of
//! ranges: a pattern of 5,000 alternatives overflows a thread's stack of 2
//! MiB built without optimization, which ends the process; one nesting
//! 5,000 groups around named groups takes a minute to be refused; 64 KiB of
//! `\p{L}` compile to 78 MB. So a pattern is read within the limits the
//! reference implementation keeps alike, counted before regress reads it:
//! at most [`NESTED_AT_MOST`] groups nested, [`ALTERNATIVES_AT_MOST`] `|`
//! between alternatives and [`PROPERTIES_AT_MOST`] property escapes. Within
//! them a compile takes at most 64 KiB of stack, 320 KiB built without
//! optimization.

use std::collections::HashSet;

use jsonschema::Draft;
use serde_json::Value;

use super::reach::Reach;
use super::shown;

/// The keywords that write patterns.
pub(super) const PATTERNS: [&str; 2] = ["pattern", "patternProperties"];

/// The groups a pattern read nests at most.
const NESTED_AT_MOST: usize = 32;

/// The `|` outside a class a pattern read writes at most: one fewer than
/// the alternatives of a disjunction.
const ALTERNATIVES_AT_MOST: usize = 256;

/// The property escapes, `\p{…}` and `\P{…}`, a pattern read writes at
/// most, in a class or not.
const PROPERTIES_AT_MOST: usize = 64;

/// What a pattern writes that its compile grows with.
#[derive(Clone, Copy, Debug, Default)]
struct Shape {
    /// The groups nested at the deepest, parentheses outside a class.
    nested: usize,
    /// The `|` outside a class.
    alternatives: usize,
    /// The property escapes, in a class or not.
    properties: usize,
}

/// Checks the patterns the nodes `applied` of `reach`, read in `draft`,
/// write: each `pattern`, and each name of `patternProperties`; a `$ref`'s
/// siblings are not read in drafts 4 to 7.
///
/// # Errors
///
/// Why the schema is invalid: the first pattern ECMA-262 does not read, or
/// that is no string, in the order the nodes are numbered.
pub(super) fn check(
    draft: Draft,
    reach: &Reach<'_>,
    applied: &HashSet<usize>,
) -> Result<(), String> {
    let ref_alone = matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7);
    let mut nodes: Vec<usize> = applied.iter().copied().collect();
    nodes.sort_unstable();
    for node in nodes {
        let Some(Value::Object(subschema)) = reach.value(node) else {
            continue;
        };
        if ref_alone && subschema.contains_key("$ref") {
            continue;
        }
        match subschema.get("pattern") {
            Some(Value::String(pattern)) => check_one(pattern)?,
            Some(other) => {
                return Err(format!("a pattern is no string ({})", python_type(other)));
            }
            None => {}
        }
        if let Some(Value::Object(named)) = subschema.get("patternProperties") {
            for name in named.keys() {
                check_one(name)?;
            }
        }
    }
    Ok(())
}

/// Checks that ECMA-262 reads `pattern`, with the u flag, within the
/// engine's limits.
fn check_one(pattern: &str) -> Result<(), String> {
    let written = shape(pattern);
    if written.nested > NESTED_AT_MOST
        || written.alternatives > ALTERNATIVES_AT_MOST
        || written.properties > PROPERTIES_AT_MOST
    {
        return Err(format!(
            "a pattern is past what the engine compiles ({})",
            shown(pattern)
        ));
    }
    regress::Regex::with_flags(pattern, "u")
        .map(drop)
        .map_err(|_| {
            format!(
                "a pattern is no ECMA-262 regular expression ({})",
                shown(pattern)
            )
        })
}

/// What `pattern` writes that its compile grows with, counted as the
/// reference implementation counts it: a class ends at its first `]` not
/// escaped; a `)` with no group open closes none.
fn shape(pattern: &str) -> Shape {
    let mut shape = Shape::default();
    let (mut nested, mut in_class) = (0_usize, false);
    let mut characters = pattern.chars();
    while let Some(character) = characters.next() {
        if character == '\\' {
            if matches!(characters.next(), Some('p' | 'P')) {
                shape.properties += 1;
            }
        } else if in_class {
            in_class = character != ']';
        } else {
            match character {
                '[' => in_class = true,
                '|' => shape.alternatives += 1,
                '(' => {
                    nested += 1;
                    shape.nested = shape.nested.max(nested);
                }
                ')' => nested = nested.saturating_sub(1),
                _ => {}
            }
        }
    }
    shape
}

/// The name of the Python type the reference implementation reads `value`
/// as, which its message names.
fn python_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(number) if number.is_f64() => "float",
        Value::Number(_) => "int",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}
