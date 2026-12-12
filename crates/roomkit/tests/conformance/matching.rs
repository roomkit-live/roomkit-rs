//! How a scenario's expectation matches what a run produced: roomkit-specs
//! `conformance/README.md`, "Matching". An object names the members it
//! checks, a list matches element by element, and a few operators
//! (`"$any"`, `$unordered`, `$absent`, `$present`, `$contains`, `$starts_with`, `$lacks`)
//! loosen a member. `$as` names a value, which every `$as` of that name in
//! the scenario matches ([`Names`]).

use serde_json::{Map, Value};

/// The values the `$as` of one scenario's comparison named so far: a name
/// holds the first value it matched, and two names never hold equal values
/// (README, "Matching").
#[derive(Clone, Debug, Default)]
pub(crate) struct Names(Vec<(String, Value)>);

impl Names {
    fn matches(&mut self, name: &str, actual: Option<&Value>, path: &str) -> Vec<String> {
        let Some(actual) = actual.filter(|actual| !actual.is_null()) else {
            return vec![format!("{path}: absent")];
        };
        if let Some((_, held)) = self.0.iter().find(|(held, _)| held == name) {
            return if equal(held, actual) {
                Vec::new()
            } else {
                vec![format!(
                    "{path}: {} is not ${name}, {}",
                    short(actual),
                    short(held)
                )]
            };
        }
        if let Some((other, _)) = self.0.iter().find(|(_, held)| equal(held, actual)) {
            return vec![format!(
                "{path}: {} is ${other} already, not ${name}",
                short(actual)
            )];
        }
        self.0.push((name.to_owned(), actual.clone()));
        Vec::new()
    }
}

/// Whether two values a run gave are the same: scalars as matching compares
/// them, a list or an object member by member.
fn equal(held: &Value, actual: &Value) -> bool {
    match (held, actual) {
        (Value::Array(_) | Value::Object(_), _) | (_, Value::Array(_) | Value::Object(_)) => {
            held == actual
        }
        _ => same_scalar(held, actual),
    }
}

/// Every place where `actual` (`None`: a member the actual object does not
/// hold) does not match `expected`, as `path: why`; `names` holds what the
/// comparison's `$as` named so far.
pub(crate) fn mismatches(
    expected: &Value,
    actual: Option<&Value>,
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    match expected {
        Value::String(text) if text == "$any" => Vec::new(),
        Value::Object(object) => object_mismatches(object, actual, path, names),
        Value::Array(items) => list_mismatches(items, actual, path, names),
        Value::Null => match actual {
            None | Some(Value::Null) => Vec::new(),
            Some(other) => vec![format!("{path}: {other} is not null")],
        },
        scalar @ (Value::Bool(_) | Value::Number(_) | Value::String(_)) => {
            if actual.is_some_and(|actual| same_scalar(scalar, actual)) {
                Vec::new()
            } else {
                vec![format!("{path}: expected {scalar}, got {}", shown(actual))]
            }
        }
    }
}

/// A value as a mismatch shows it, cut to a readable length.
fn shown(actual: Option<&Value>) -> String {
    actual.map_or_else(|| "<missing>".to_owned(), short)
}

fn short(value: &Value) -> String {
    let shown = value.to_string();
    match shown.char_indices().nth(240) {
        Some((cut, _)) => format!("{}...", shown.get(..cut).unwrap_or_default()),
        None => shown,
    }
}

fn same_scalar(expected: &Value, actual: &Value) -> bool {
    if let (Value::Number(want), Value::Number(got)) = (expected, actual) {
        return want.as_f64() == got.as_f64();
    }
    expected == actual
}

fn absent(actual: Option<&Value>) -> bool {
    matches!(actual, None | Some(Value::Null))
}

fn object_mismatches(
    expected: &Map<String, Value>,
    actual: Option<&Value>,
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    if let Some(Value::Array(items)) = expected.get("$unordered") {
        return unordered_mismatches(items, actual, path, names);
    }
    if let Some(Value::String(name)) = expected.get("$as") {
        return names.matches(name, actual, path);
    }
    if expected.get("$absent") == Some(&Value::Bool(true)) {
        return if absent(actual) {
            Vec::new()
        } else {
            vec![format!("{path}: {} is present", shown(actual))]
        };
    }
    if expected.get("$present") == Some(&Value::Bool(true)) {
        return if absent(actual) {
            vec![format!("{path}: absent")]
        } else {
            Vec::new()
        };
    }
    if let Some(Value::String(prefix)) = expected.get("$starts_with") {
        return starts_with(prefix, actual, path);
    }
    if let Some(Value::String(needle)) = expected.get("$lacks") {
        return match actual {
            Some(Value::String(text)) if !text.contains(needle.as_str()) => Vec::new(),
            other => vec![format!("{path}: {} contains {needle:?}", shown(other))],
        };
    }
    if let Some(texts) = expected.get("$contains") {
        return contains(texts, actual, path);
    }
    let Some(Value::Object(actual)) = actual else {
        return vec![format!("{path}: expected an object, got {}", shown(actual))];
    };
    expected
        .iter()
        .flat_map(|(key, value)| {
            mismatches(value, actual.get(key), &format!("{path}.{key}"), names)
        })
        .collect()
}

fn list_mismatches(
    expected: &[Value],
    actual: Option<&Value>,
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    let Some(Value::Array(actual)) = actual else {
        return vec![format!("{path}: expected a list, got {}", shown(actual))];
    };
    if expected.len() != actual.len() {
        return vec![format!(
            "{path}: expected {} items, got {}: {}",
            expected.len(),
            actual.len(),
            short(&Value::Array(actual.clone()))
        )];
    }
    expected
        .iter()
        .zip(actual)
        .enumerate()
        .flat_map(|(position, (want, got))| {
            mismatches(want, Some(got), &format!("{path}[{position}]"), names)
        })
        .collect()
}

/// Whether `actual` is a string holding `texts`: a text, or each text of a
/// non-empty list of texts in its order, one after the end of the one
/// before; any other `texts` is a scenario's mistake.
fn contains(texts: &Value, actual: Option<&Value>, path: &str) -> Vec<String> {
    let texts: Option<Vec<&str>> = texts.as_array().map_or_else(
        || texts.as_str().map(|text| vec![text]),
        |items| items.iter().map(Value::as_str).collect(),
    );
    let Some(texts) = texts.filter(|texts| !texts.is_empty()) else {
        return vec![format!(
            "{path}: $contains takes a text or a non-empty list of texts"
        )];
    };
    let Some(Value::String(held)) = actual else {
        return vec![format!("{path}: {} is not a string", shown(actual))];
    };
    let mut at = 0;
    for text in texts {
        let Some(found) = held.get(at..).and_then(|rest| rest.find(text)) else {
            let after = if at > 0 {
                " after the text before it"
            } else {
                ""
            };
            return vec![format!(
                "{path}: {} does not contain {text:?}{after}",
                shown(actual)
            )];
        };
        at += found + text.len();
    }
    Vec::new()
}

#[test]
fn contains_a_list_holds_each_text_in_its_order() {
    let expected =
        serde_json::json!({"$contains": ["running for ", " s; at “12/20 s” (", " s ago)"]});
    for (actual, matches) in [
        (
            Some(serde_json::json!("running for 3 s; at “12/20 s” (1 s ago)")),
            true,
        ),
        (
            Some(serde_json::json!("running for 3 s; at “12/20 s”")),
            false,
        ),
        (
            Some(serde_json::json!("at “12/20 s” (1 s ago); running for 3 s")),
            false,
        ),
        (Some(serde_json::json!("running for; at")), false),
        (None, false),
    ] {
        assert_eq!(
            mismatches(&expected, actual.as_ref(), "$", &mut Names::default()).is_empty(),
            matches,
            "{actual:?}"
        );
    }
    let anything = Some(serde_json::json!("anything"));
    for malformed in [
        serde_json::json!([]),
        serde_json::json!(["a", 1]),
        serde_json::json!(1),
    ] {
        let expected = serde_json::json!({ "$contains": malformed });
        let found = mismatches(&expected, anything.as_ref(), "$", &mut Names::default());
        assert!(!found.is_empty(), "{malformed}");
    }
}

fn starts_with(prefix: &str, actual: Option<&Value>, path: &str) -> Vec<String> {
    match actual {
        Some(Value::String(text)) if text.starts_with(prefix) => Vec::new(),
        other => vec![format!(
            "{path}: {} does not start with {prefix:?}",
            shown(other)
        )],
    }
}

#[test]
fn starts_with_requires_text_at_the_start() {
    let expected = serde_json::json!({"$starts_with": "Résultat"});
    for (actual, matches) in [
        (Some(serde_json::json!("Résultat")), true),
        (Some(serde_json::json!("Résultat plus notes")), true),
        (Some(serde_json::json!("prefix Résultat")), false),
        (Some(serde_json::json!("")), false),
        (Some(Value::Null), false),
        (None, false),
        (Some(serde_json::json!({"text": "Résultat"})), false),
    ] {
        assert_eq!(
            mismatches(&expected, actual.as_ref(), "$", &mut Names::default()).is_empty(),
            matches,
            "{actual:?}"
        );
    }
}

fn unordered_mismatches(
    expected: &[Value],
    actual: Option<&Value>,
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    let Some(Value::Array(actual)) = actual else {
        return vec![format!("{path}: expected a list, got {}", shown(actual))];
    };
    unordered_items(expected, actual, path, names)
}

fn unordered_items(
    expected: &[Value],
    actual: &[Value],
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    if expected.len() != actual.len() {
        return vec![format!(
            "{path}: expected {} items in any order, got {}",
            expected.len(),
            short(&Value::Array(actual.to_vec()))
        )];
    }
    let mut used = vec![false; actual.len()];
    if let Some(matched) = assign(expected, actual, &mut used, names.clone()) {
        *names = matched;
        Vec::new()
    } else {
        vec![format!(
            "{path}: no order of {} matches {}",
            short(&Value::Array(actual.to_vec())),
            short(&Value::Array(expected.to_vec()))
        )]
    }
}

/// The names an order matching `expected` holds, or `None` when no order
/// matches: each try names on a copy of `names`.
fn assign(expected: &[Value], actual: &[Value], used: &mut [bool], names: Names) -> Option<Names> {
    let Some((first, rest)) = expected.split_first() else {
        return Some(names);
    };
    for (index, item) in actual.iter().enumerate() {
        if used[index] {
            continue;
        }
        let mut trial = names.clone();
        if !mismatches(first, Some(item), "", &mut trial).is_empty() {
            continue;
        }
        used[index] = true;
        if let Some(matched) = assign(rest, actual, used, trial) {
            return Some(matched);
        }
        used[index] = false;
    }
    None
}

/// A room's framework events: in order, a `$unordered` group matching as
/// many consecutive events in any order, a bare string naming the type.
pub(crate) fn framework_mismatches(
    expected: &[Value],
    actual: &[Value],
    path: &str,
    names: &mut Names,
) -> Vec<String> {
    let mut found = Vec::new();
    let mut cursor = 0;
    for (position, item) in expected.iter().enumerate() {
        let here = format!("{path}[{position}]");
        if let Some(Value::Array(group)) = item.get("$unordered") {
            let group: Vec<Value> = group.iter().map(as_event).collect();
            let remaining = actual.get(cursor..).unwrap_or_default();
            let end = group.len().min(remaining.len());
            found.extend(unordered_items(&group, &remaining[..end], &here, names));
            cursor += group.len();
            continue;
        }
        match actual.get(cursor) {
            Some(event) => found.extend(mismatches(&as_event(item), Some(event), &here, names)),
            None => found.push(format!("{here}: expected {item}, got nothing more")),
        }
        cursor += 1;
    }
    if cursor < actual.len() {
        found.push(format!(
            "{path}: unexpected events {}",
            short(&Value::Array(actual[cursor..].to_vec()))
        ));
    }
    found
}

#[test]
fn a_missing_event_before_an_unordered_group_reports_both_mismatches() {
    let expected = [
        serde_json::json!("first"),
        serde_json::json!({"$unordered":["next"]}),
    ];
    let errors = framework_mismatches(&expected, &[], "events", &mut Names::default());
    assert_eq!(errors.len(), 2);
}

fn as_event(item: &Value) -> Value {
    match item {
        Value::String(name) => serde_json::json!({ "event": name }),
        other @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::Array(_)
        | Value::Object(_)) => other.clone(),
    }
}
