//! Read spoken values using the declared schema and keep extra keys for validation.
use roomkit::model::Metadata;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) fn parse(raw: &str, schema: &Value) -> Metadata {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return Metadata::new();
    };
    if properties.is_empty() || raw.is_empty() {
        return Metadata::new();
    }
    let mut keys = BTreeMap::new();
    for name in properties.keys().filter(|name| !name.is_empty()) {
        if let Some((start, after)) = declared_key(raw, name) {
            keys.insert(start, (name.as_str(), after));
        }
    }
    let mut suffix = Some(raw);
    while let Some(rest) = suffix {
        suffix = rest.split_once(',').map(|(_, tail)| tail);
        let rest = rest.trim_start();
        let start = raw.len() - rest.len();
        if let Some((name, after)) = extra_key(rest)
            && !properties.contains_key(name)
        {
            keys.entry(start).or_insert((name, start + after));
        }
    }
    let mut arguments = Metadata::new();
    let mut keys = keys.into_iter().peekable();
    while let Some((_, (name, after))) = keys.next() {
        let end = keys.peek().map_or(raw.len(), |(start, _)| *start);
        if let Some(raw_value) = raw.get(after..end) {
            let value = raw_value
                .trim()
                .trim_end_matches(',')
                .trim_end_matches('}')
                .trim_end_matches(',')
                .trim();
            if !value.is_empty() {
                let kind = properties
                    .get(name)
                    .and_then(|p| p.get("type"))
                    .and_then(Value::as_str);
                arguments.insert(name.to_owned(), coerce(value, kind));
            }
        }
    }
    arguments
}

fn declared_key(raw: &str, name: &str) -> Option<(usize, usize)> {
    raw.match_indices(name).find_map(|(start, _)| {
        if raw
            .get(..start)?
            .chars()
            .next_back()
            .is_some_and(|c| c != ',' && !c.is_whitespace())
        {
            return None;
        }
        let tail = raw
            .get(start + name.len()..)?
            .trim_start()
            .strip_prefix(':')?;
        Some((start, raw.len() - tail.len()))
    })
}

fn extra_key(rest: &str) -> Option<(&str, usize)> {
    let first = rest.chars().next()?;
    if first != '_' && !first.is_ascii_alphabetic() {
        return None;
    }
    let end = rest
        .find(|c: char| c != '_' && !c.is_alphanumeric())
        .unwrap_or(rest.len());
    let (name, tail) = rest.split_at_checked(end)?;
    let tail = tail.trim_start().strip_prefix(':')?;
    Some((name, rest.len() - tail.len()))
}

fn coerce(value: &str, kind: Option<&str>) -> Value {
    match kind {
        Some("boolean") => {
            return Value::Bool(
                value.eq_ignore_ascii_case("true")
                    || value == "1"
                    || value.eq_ignore_ascii_case("yes"),
            );
        }
        Some("integer" | "number") => {
            if let Some(literal) = roomkit_ai::numeric_literal(value)
                && let Some(number) = number(&literal, kind == Some("integer"))
            {
                return Value::Number(number);
            }
        }
        _ => {}
    }
    Value::String(value.to_owned())
}

fn number(literal: &str, integer: bool) -> Option<serde_json::Number> {
    if integer {
        if let Ok(n) = literal.parse::<i64>() {
            return Some(n.into());
        }
        if let Ok(n) = literal.parse::<u64>() {
            return Some(n.into());
        }
        let digits = literal.strip_prefix(['+', '-']).unwrap_or(literal);
        if !digits.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
    }
    serde_json::Number::from_f64(literal.parse().ok()?)
}
