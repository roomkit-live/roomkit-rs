//! What reading an output schema counts (RFC §21.2, RMK-2336): the
//! reference implementation's `tests/tools/test_mcp_schema_cost.py`, row
//! for row, with the same numbers.

use std::sync::Arc;

use jsonschema::Draft;
use serde_json::{Value, json};

use super::OutputSchema;
use super::budget::{CAP, limit};
use super::cost::{BASE, PER, counted, too_costly};
use super::reach::Reach;

const D7: &str = "http://json-schema.org/draft-07/schema#";
const D2019: &str = "https://json-schema.org/draft/2019-09/schema";
const D2020: &str = "https://json-schema.org/draft/2020-12/schema";

/// The dialect `schema` is read in.
fn draft(schema: &Value) -> Draft {
    match schema.get("$schema").and_then(Value::as_str) {
        Some(D7) => Draft::Draft7,
        Some(D2019) => Draft::Draft201909,
        _ => Draft::Draft202012,
    }
}

/// What reading `schema` counts, unbounded: `None` for a cycle.
fn count(schema: &Value) -> Option<u64> {
    counted(draft(schema), schema).0
}

/// Why reading `schema` finds it too costly to check, if it does.
fn refused(schema: &Value) -> Option<String> {
    too_costly(draft(schema), schema, &Reach::of(draft(schema), schema))
}

/// `levels` subschemas, each reaching the next twice in place.
fn diamond(levels: usize) -> Value {
    let mut inner = json!({});
    for _ in 0..levels {
        inner = json!({"anyOf": [inner, inner]});
    }
    inner
}

/// `schema`'s members and `more`'s.
fn with(schema: &Value, more: &Value) -> Value {
    let mut merged = schema.as_object().cloned().unwrap_or_default();
    merged.extend(more.as_object().cloned().unwrap_or_default());
    Value::Object(merged)
}

/// Each schema, and what reading it counts: each subschema writing an
/// unevaluated keyword, the subschemas it reaches in place, path by path;
/// `None` where one reaches a cycle. Python's `_COUNTS`.
#[expect(clippy::too_many_lines, reason = "a table of cases")]
fn counts() -> Vec<(&'static str, Value, Option<u64>)> {
    vec![
        ("no-gatherer", json!({"allOf": [{}, {}]}), Some(0)),
        (
            "a-gatherer-itself-and-what-it-reaches",
            json!({"properties": {"p": {"allOf": [{}, true], "unevaluatedProperties": false}}}),
            Some(3),
        ),
        (
            "each-keyword-counts",
            json!({"allOf": [{}], "unevaluatedProperties": false, "unevaluatedItems": false}),
            Some(4),
        ),
        (
            "each-path-counts",
            with(&diamond(3), &json!({"unevaluatedItems": false})),
            Some(15),
        ),
        (
            "then-and-else-both-beside-an-if",
            json!({"if": {}, "then": {"allOf": [{}, {}]}, "else": {}, "unevaluatedProperties": false}),
            Some(6),
        ),
        (
            "then-without-an-if-unread",
            json!({"then": {"allOf": [{}]}, "unevaluatedProperties": false}),
            Some(1),
        ),
        (
            "every-dependent-schema",
            json!({"dependentSchemas": {"a": {}, "b": {"allOf": [{}]}}, "unevaluatedProperties": false}),
            Some(4),
        ),
        (
            "not-unfollowed",
            json!({"not": {"allOf": [{}, {}]}, "unevaluatedProperties": false}),
            Some(1),
        ),
        (
            "what-applies-to-members-unfollowed",
            json!({"properties": {"a": {"allOf": [{}]}}, "unevaluatedProperties": {"allOf": [{}]}}),
            Some(1),
        ),
        (
            "a-reference-its-target",
            json!({"$defs": {"x": {"allOf": [{}]}}, "$ref": "#/$defs/x", "unevaluatedProperties": false}),
            Some(3),
        ),
        (
            "a-document-held-one",
            json!({"$ref": D2020, "unevaluatedProperties": false}),
            Some(2),
        ),
        // #n resolves to the root, which declares n, or lands on t, a
        // document of its own declaring it too: the costlier, t.
        (
            "a-dynamic-ref-the-costliest-landing",
            json!({
                "$dynamicAnchor": "n",
                "$defs": {"t": {
                    "$id": "https://schemas.invalid/t",
                    "$dynamicAnchor": "n",
                    "allOf": [{}, {}, {}],
                }},
                "properties": {"c": {"$dynamicRef": "#n", "unevaluatedProperties": false}},
            }),
            Some(5),
        ),
        // t, under a keyword no dialect knows, is no declarer: 1 + 1, not 5.
        (
            "a-declarer-under-an-unknown-keyword-unsearched",
            json!({
                "$dynamicAnchor": "n",
                "x-hidden": {"t": {
                    "$id": "https://schemas.invalid/t",
                    "$dynamicAnchor": "n",
                    "allOf": [{}, {}, {}],
                }},
                "properties": {"c": {"$dynamicRef": "#n", "unevaluatedProperties": false}},
            }),
            Some(2),
        ),
        (
            "a-ref-to-an-anchor-its-target-only",
            json!({
                "$defs": {
                    "o": {"$id": "https://schemas.invalid/o", "$anchor": "n"},
                    "t": {
                        "$id": "https://schemas.invalid/t",
                        "$dynamicAnchor": "n",
                        "allOf": [{}, {}],
                    },
                },
                "$ref": "https://schemas.invalid/o#n",
                "unevaluatedProperties": false,
            }),
            Some(2),
        ),
        (
            "a-recursive-ref-the-costliest-landing",
            json!({
                "$schema": D2019,
                "$recursiveAnchor": true,
                "allOf": [{}, {}],
                "properties": {"c": {"$recursiveRef": "#", "unevaluatedProperties": false}},
            }),
            Some(4),
        ),
        // Read as Draft 7, the root has no gatherer; the engine checks p
        // as 2020-12.
        (
            "a-nested-dialect-read-with-every-dialect",
            json!({
                "$schema": D7,
                "properties": {"p": with(
                    &diamond(2),
                    &json!({"$schema": D2020, "unevaluatedProperties": false}),
                )},
            }),
            Some(7),
        ),
        // Whatever keyword holds it: a dialect the engine may switch to.
        (
            "a-dialect-written-anywhere-read-with-every-dialect",
            json!({
                "$schema": D7,
                "x-dialect": {"$schema": D2020},
                "properties": {"p": with(&diamond(2), &json!({"unevaluatedProperties": false}))},
            }),
            Some(7),
        ),
        // No gathering follows dependencies, read with every dialect or not.
        (
            "dependencies-unfollowed",
            json!({
                "properties": {"z": {"$schema": D7}},
                "dependencies": {"a": {"allOf": [{}, {}]}},
                "unevaluatedProperties": false,
            }),
            Some(1),
        ),
        (
            "a-cycle-reached-in-place",
            json!({
                "$defs": {"a": {"allOf": [{"$ref": "#/$defs/a"}]}},
                "properties": {"p": {"$ref": "#/$defs/a", "unevaluatedProperties": false}},
            }),
            None,
        ),
        (
            "a-cycle-through-dependent-schemas",
            json!({
                "$defs": {"a": {"dependentSchemas": {"x": {"$ref": "#/$defs/a"}}}},
                "properties": {"p": {"$ref": "#/$defs/a", "unevaluatedProperties": false}},
            }),
            None,
        ),
        (
            "a-cycle-through-else",
            json!({
                "$defs": {"a": {"if": {}, "else": {"$ref": "#/$defs/a"}}},
                "allOf": [{"$ref": "#/$defs/a"}],
                "unevaluatedItems": false,
            }),
            None,
        ),
        (
            "else-without-an-if-no-cycle",
            json!({
                "$defs": {"a": {"else": {"$ref": "#/$defs/a"}}},
                "allOf": [{"$ref": "#/$defs/a"}],
                "unevaluatedItems": false,
            }),
            Some(3),
        ),
        // The reference's target is o; it may land on the root, the
        // gatherer.
        (
            "a-cycle-through-a-landing",
            json!({
                "$defs": {"o": {"$id": "https://schemas.invalid/o", "$dynamicAnchor": "n"}},
                "$dynamicAnchor": "n",
                "allOf": [{"$dynamicRef": "https://schemas.invalid/o#n"}],
                "unevaluatedProperties": false,
            }),
            None,
        ),
        (
            "a-cycle-no-gatherer-reaches",
            json!({
                "$defs": {"a": {"allOf": [{"$ref": "#/$defs/a"}]}},
                "properties": {"p": {"$ref": "#/$defs/a"}, "q": {"unevaluatedProperties": false}},
            }),
            Some(1),
        ),
    ]
}

#[test]
fn a_reading_counts_what_its_gatherers_reach() {
    let mut wrong = Vec::new();
    for (name, schema, expected) in counts() {
        let count = count(&schema);
        if count != expected {
            wrong.push(format!("{name}: {count:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each schema, refused for its gatherer reaching a cycle, and the
/// subschemas it reads: the root, the gatherer, the cycle and its member,
/// then the rest. Python's `_READ`.
fn read() -> Vec<(&'static str, Value, u64)> {
    vec![
        ("the-subschemas-applied", json!({}), 4),
        (
            "not-a-definition",
            json!({"$defs": {"unused": {"allOf": [{}]}}}),
            4,
        ),
        (
            "not-content-schema",
            json!({"contentSchema": {"allOf": [{}, {}]}}),
            4,
        ),
        (
            "not-then-or-else-without-if",
            json!({"then": {}, "else": {}}),
            4,
        ),
        (
            "not-and-what-applies-to-members",
            json!({"not": {}, "items": {}, "unevaluatedItems": {"type": "string"}}),
            7,
        ),
        (
            "a-landing",
            json!({
                "$dynamicAnchor": "n",
                "$defs": {"t": {"$dynamicAnchor": "n"}},
                "properties": {"d": {"$dynamicRef": "#n"}},
            }),
            6,
        ),
    ]
}

#[test]
fn a_reading_is_bounded_by_the_subschemas_applied() {
    for (name, written, read) in read() {
        let mut defs = written.get("$defs").cloned().unwrap_or_else(|| json!({}));
        defs["cycle"] = json!({"allOf": [{"$ref": "#/$defs/cycle"}]});
        let mut properties = written
            .get("properties")
            .cloned()
            .unwrap_or_else(|| json!({}));
        properties["c"] = json!({"$ref": "#/$defs/cycle", "unevaluatedProperties": false});
        let schema = with(&written, &json!({"$defs": defs, "properties": properties}));
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
        assert_eq!(
            checked.unwrap_err(),
            format!(
                "Invalid schema for tool count: it is too costly to check (more than {} \
                 subschema applications)",
                BASE + PER * read
            ),
            "{name}"
        );
    }
}

/// A gatherer under a property no result holds, read in 94 subschemas: the
/// root, the gatherer, its 39 references to `many`, `many`, its 45
/// references to `one`, `one`, and the gatherer's `if`, `then`, `else`,
/// two `dependentSchemas` and `not`. It counts 128,200, the bound; `past`
/// writes a second `true`: 128,201. An `aspect` of the rule is written
/// beside, with as many more `true` as keep the count on the bound.
/// Python's `_read_pair`.
pub(super) fn read_pair(past: bool, aspect: Option<&Aspect>) -> Value {
    let (entries, defs, root, read, count) = aspect.map_or_else(
        || (Vec::new(), json!({}), json!({}), 0, 0),
        |aspect| {
            (
                aspect.entries.clone(),
                aspect.defs.clone(),
                aspect.root.clone(),
                aspect.read,
                aspect.count,
            )
        },
    );
    let trues = 1 + PER * read - count + u64::from(past);
    let mut all: Vec<Value> = (0..39).map(|_| json!({"$ref": "#/$defs/many"})).collect();
    all.extend(entries);
    all.extend((0..trues).map(|_| json!(true)));
    let gatherer = json!({
        "allOf": all,
        "if": {},
        "then": {},
        "else": {},
        "dependentSchemas": {"a": {}, "b": {}},
        "not": {},
        "contentSchema": {},
        "unevaluatedProperties": false,
    });
    let mut definitions = json!({
        "many": {"allOf": (0..45).map(|_| json!({"$ref": "#/$defs/one"})).collect::<Vec<_>>()},
        "one": {"anyOf": vec![json!(true); 71]},
    });
    if let (Some(definitions), Some(more)) = (definitions.as_object_mut(), defs.as_object()) {
        definitions.extend(more.clone());
    }
    with(
        &root,
        &json!({"$defs": definitions, "properties": {"p": gatherer}}),
    )
}

/// An aspect of the rule: what it writes in the gatherer's `allOf`, in
/// `$defs` and at the root, then the subschemas it adds to those read, and
/// what it adds to the count. Python's `_ASPECTS`.
pub(super) struct Aspect {
    pub(super) name: &'static str,
    entries: Vec<Value>,
    defs: Value,
    root: Value,
    pub(super) read: u64,
    count: u64,
}

pub(super) fn aspects() -> Vec<Aspect> {
    vec![
        // The reference, o its target and t, where it may land:
        // 1 + max(1, 1 + 50).
        Aspect {
            name: "a-dynamic-ref-its-costliest-landing",
            entries: vec![json!({"$dynamicRef": "https://schemas.invalid/o#n"})],
            defs: json!({
                "o": {"$id": "https://schemas.invalid/o", "$dynamicAnchor": "n"},
                "t": {
                    "$id": "https://schemas.invalid/t",
                    "$dynamicAnchor": "n",
                    "anyOf": vec![json!(true); 50],
                },
            }),
            root: json!({}),
            read: 3,
            count: 52,
        },
        // Read as Draft 7, nothing would gather: a $schema below the root,
        // in a keyword no dialect knows, has the whole schema read with
        // every one.
        Aspect {
            name: "a-dialect-below-the-root",
            entries: Vec::new(),
            defs: json!({}),
            root: json!({"$schema": D7, "x-dialect": {"$schema": D2020}}),
            read: 0,
            count: 0,
        },
        // The same, $schema only a member of enum's data.
        Aspect {
            name: "a-dialect-in-data",
            entries: Vec::new(),
            defs: json!({"data": {"enum": [{"$schema": "data"}]}}),
            root: json!({"$schema": D7}),
            read: 0,
            count: 0,
        },
        // The same, $schema only the name of a property.
        Aspect {
            name: "a-property-named-schema",
            entries: Vec::new(),
            defs: json!({"named": {"properties": {"$schema": {"type": "string"}}}}),
            root: json!({"$schema": D7}),
            read: 0,
            count: 0,
        },
        // The subschema alone: its then and else, without an if, unread.
        Aspect {
            name: "then-and-else-without-an-if",
            entries: vec![json!({
                "then": {"anyOf": vec![json!(true); 50]},
                "else": {"anyOf": vec![json!(true); 50]},
            })],
            defs: json!({}),
            root: json!({}),
            read: 1,
            count: 1,
        },
        // The reference and o, its target: t, under a keyword no dialect
        // knows, is no declarer: 1 + 1, not 52.
        Aspect {
            name: "a-declarer-under-an-unknown-keyword",
            entries: vec![json!({"$dynamicRef": "https://schemas.invalid/o#n"})],
            defs: json!({"o": {"$id": "https://schemas.invalid/o", "$dynamicAnchor": "n"}}),
            root: json!({"x-hidden": {"t": {
                "$id": "https://schemas.invalid/t",
                "$dynamicAnchor": "n",
                "anyOf": vec![json!(true); 50],
            }}}),
            read: 2,
            count: 2,
        },
    ]
}

#[test]
fn a_reading_at_its_bound_passes_and_one_past_it_fails_the_call() {
    let refused_past = |bound: u64| {
        format!("it is too costly to check (more than {bound} subschema applications)")
    };
    for past in [false, true] {
        let schema = read_pair(past, None);
        let bound = BASE + PER * 94;
        assert_eq!(count(&schema), Some(bound + u64::from(past)));
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
        if past {
            assert_eq!(
                checked.unwrap_err(),
                format!("Invalid schema for tool count: {}", refused_past(bound))
            );
        } else {
            checked.unwrap();
        }
        for aspect in aspects() {
            let schema = read_pair(past, Some(&aspect));
            let bound = BASE + PER * (94 + aspect.read);
            assert_eq!(
                count(&schema),
                Some(bound + u64::from(past)),
                "{}",
                aspect.name
            );
            assert_eq!(
                refused(&schema),
                past.then(|| refused_past(bound)),
                "{}",
                aspect.name
            );
        }
    }
}

/// Gatherers `g0` to `levels`, each applying the next twice in place: the
/// engine builds each gatherer's tree of what it evaluates anew at each
/// path, twice as many at each level.
fn gatherers(levels: usize) -> Value {
    let mut defs: serde_json::Map<String, Value> = (0..levels)
        .map(|i| {
            let next = format!("#/$defs/g{}", i + 1);
            (
                format!("g{i}"),
                json!({"allOf": [{"$ref": next}, {"$ref": next}], "unevaluatedProperties": false}),
            )
        })
        .collect();
    defs.insert(
        format!("g{levels}"),
        json!({"unevaluatedProperties": false}),
    );
    json!({"$defs": defs, "$ref": "#/$defs/g0"})
}

/// What reading and building costs: gatherers applying the next twice, up
/// to the bound and past it, then the costliest readings the bound accepts.
/// Run by hand, in a release build, with `--ignored --nocapture`.
#[test]
#[ignore = "a measure: run by hand"]
fn measure_builds() {
    let mut rows: Vec<(String, Value)> = (1..=14)
        .map(|levels| (format!("gatherers k={levels}"), gatherers(levels)))
        .collect();
    rows.push(("read at its bound".to_owned(), read_pair(false, None)));
    for aspect in aspects() {
        rows.push((
            format!("{} at its bound", aspect.name),
            read_pair(false, Some(&aspect)),
        ));
    }
    for (name, schema) in rows {
        let (count, read) = counted(draft(&schema), &schema);
        let result = json!({});
        let measured = super::budget_tests::measured(&schema, &result, Some(CAP));
        let outcome = match &measured.outcome {
            Ok(()) => "checked".to_owned(),
            Err(error) => error.chars().skip(31).take(50).collect(),
        };
        println!(
            "{name}: count {count:?} of {}; {outcome}; build {:?}; check of {{}}: {} steps of \
             its budget {}, {:?}",
            BASE + PER * read,
            measured.build,
            measured.steps,
            limit(&result),
            measured.check,
        );
    }
}

/// What the engine's own build costs, on the schema as written and its
/// plain representation: the reading's copy and meters set aside.
#[test]
#[ignore = "a measure: run by hand"]
#[expect(
    clippy::disallowed_methods,
    reason = "a measure says how long the engine took"
)]
fn measure_plain_builds() {
    let mut rows: Vec<(String, Value)> = (10..=13)
        .map(|levels| (format!("gatherers k={levels}"), gatherers(levels)))
        .collect();
    rows.push(("read at its bound".to_owned(), read_pair(false, None)));
    for (name, schema) in rows {
        let started = std::time::Instant::now();
        let built = jsonschema::options()
            .with_draft(draft(&schema))
            .build(&schema)
            .is_ok();
        println!("{name}: plain build {built}, {:?}", started.elapsed());
    }
}
