//! What reading an output schema counts (RFC §21.2, RMK-2336): the
//! reference implementation's `tests/tools/test_mcp_schema_cost.py`, row
//! for row, with the same numbers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use jsonschema::Draft;
use serde_json::{Value, json};

use super::budget::{CAP, limit};
use super::cost::{BASE, PER, counted, too_costly};
use super::metered::Metered;
use super::reach::Reach;
use super::{NoKeyword, OutputSchema};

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
        // document of its own declaring it too: the costlier, t (2 for the
        // root alone). 1 + max(1, 1 + 3), then the walk's 2: the anchor
        // name the root's scope binds, and the resource searched resolving
        // the reference.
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
            Some(7),
        ),
        // t, under a keyword no dialect knows, is no declarer: 1 + 1, not 5;
        // then the walk's 2, as above.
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
            Some(4),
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
            Some(5),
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

/// `https://schemas.invalid/` and `name`.
fn r(name: &str) -> String {
    format!("https://schemas.invalid/{name}")
}

/// A resource for each name, each referencing those `pairs` relate it to;
/// the root references the first. Python's `_related`.
fn related(pairs: &[(&str, &str)]) -> Value {
    let mut names: Vec<&str> = Vec::new();
    for name in pairs.iter().flat_map(|(of, to)| [*of, *to]) {
        if !names.contains(&name) {
            names.push(name);
        }
    }
    let defs: serde_json::Map<String, Value> = names
        .iter()
        .map(|name| {
            let properties: serde_json::Map<String, Value> = pairs
                .iter()
                .filter(|(of, _)| of == name)
                .map(|(_, to)| ((*to).to_owned(), json!({"$ref": to})))
                .collect();
            (
                (*name).to_owned(),
                json!({"$id": r(name), "properties": properties}),
            )
        })
        .collect();
    json!({"$id": r("root"), "$ref": names.first(), "$defs": defs})
}

/// Each schema, and what compiling its subschemas more than once costs, as
/// the engine does: each compile beyond a subschema's first, and what its
/// gathering counts. Without dynamic anchors, the count is the engine's own
/// number of compiles less one for each subschema it compiles. Python's
/// `_COMPILES`.
fn recompiled() -> Vec<(&'static str, Value, u64)> {
    let wxyz = ["w", "x", "y", "z"];
    let each_other: Vec<(&str, &str)> = wxyz
        .iter()
        .flat_map(|of| wxyz.iter().map(move |to| (*of, *to)))
        .filter(|(of, to)| of != to)
        .collect();
    vec![
        // a2 and b2, each compiled from a1 and from b1.
        ("a-diamond-of-resources", resources(2, None), 2),
        (
            "a-chain-of-resources",
            json!({
                "$id": r("root"),
                "$ref": "a",
                "$defs": {
                    "a": {"$id": r("a"), "$ref": "b"},
                    "b": {"$id": r("b"), "$ref": "c"},
                    "c": {"$id": r("c")},
                },
            }),
            0,
        ),
        // Customers, their orders, and the orders' products: each scope
        // reaching a resource again closes a cycle on it, none compiles it
        // twice.
        (
            "three-resources-reaching-one-another",
            related(&[
                ("customer", "order"),
                ("order", "customer"),
                ("order", "product"),
                ("product", "order"),
            ]),
            0,
        ),
        // Each compiled once for each path without a repeat from the first.
        (
            "four-resources-each-reaching-the-others",
            related(&each_other),
            48,
        ),
        // Named by its $id, then by a pointer from the root: two targets, t
        // and both its properties compiled twice.
        (
            "one-target-named-two-ways",
            json!({
                "$id": r("root"),
                "$defs": {"t": {"$id": r("t"), "properties": {"a": {}, "b": {}}}},
                "properties": {"named": {"$ref": "t"}, "pointed": {"$ref": "#/$defs/t"}},
            }),
            3,
        ),
        // The gatherings' 25, then a2 and b2 compiled twice, each weighing
        // 1 and its gathering's 1: 25 + 2 x 2.
        (
            "a-gathering-resource-in-two-scopes",
            resources(2, Some("unevaluatedProperties")),
            29,
        ),
        // e, applied in place by the root, then referenced by it: e and up
        // twice.
        (
            "a-resource-applied-in-place",
            json!({
                "$id": r("root"),
                "allOf": [{"$id": "e", "properties": {"up": {"$ref": "root"}}}],
                "properties": {"x": {"$ref": "e"}},
            }),
            2,
        ),
        // The specification's: the gathering's 4, then the anchor name the
        // root's scope binds. The engine compiles nothing twice.
        (
            "the-strict-tree",
            json!({
                "$id": r("strict-tree"),
                "$dynamicAnchor": "node",
                "$ref": "tree",
                "unevaluatedProperties": false,
                "$defs": {
                    "tree": {
                        "$id": r("tree"),
                        "$dynamicAnchor": "node",
                        "type": "object",
                        "properties": {
                            "data": true,
                            "children": {"type": "array", "items": {"$dynamicRef": "#node"}},
                        },
                    },
                },
            }),
            5,
        ),
    ]
}

#[test]
fn a_reading_counts_each_compile_beyond_a_subschemas_first() {
    let mut wrong = Vec::new();
    for (name, schema, expected) in recompiled() {
        let count = count(&schema);
        if count != Some(expected) {
            wrong.push(format!("{name}: {count:?}, not {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn resources_compiled_once_per_scope_fail_the_call_past_the_bound() {
    // 12 levels: the engine compiles 16,382 times, no subschema gathering.
    let schema = resources(12, None);
    let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
    let message = checked.unwrap_err();
    assert!(
        message.starts_with("Invalid schema for tool count: it is too costly to check (more than "),
        "{message}"
    );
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
/// root, the gatherer, its 57 references to `many`, `many`, its 27
/// references to `one`, `one`, and the gatherer's `if`, `then`, `else`,
/// two `dependentSchemas` and `not`. It counts itself, 57 x (1 + 1 + 27 x
/// (1 + 1 + 5)) through `many`, 47 for its `true`, then `if`, `then`,
/// `else` and both dependent schemas: 10,940, the bound; `past` writes one
/// `true` more: 10,941. An `aspect` of the rule is written beside, with as
/// many more `true` as keep the count on the bound. Python's `_read_pair`.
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
    let trues = 47 + PER * read - count + u64::from(past);
    let mut all: Vec<Value> = (0..57).map(|_| json!({"$ref": "#/$defs/many"})).collect();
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
        "many": {"allOf": (0..27).map(|_| json!({"$ref": "#/$defs/one"})).collect::<Vec<_>>()},
        "one": {"anyOf": vec![json!(true); 5]},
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
        // 1 + max(1, 1 + 50); then the walk's 1, the resource searched
        // resolving the reference.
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
            count: 53,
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
        // knows, is no declarer: 1 + 1, not 52; then the walk's 1, as above.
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
            count: 3,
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

/// An ordinary bundle: an API's schemas, each a resource of its own,
/// referencing one another; with `cycle`, a customer lists its orders too.
fn bundle(cycle: bool) -> Value {
    let mut customer = json!({
        "type": "object",
        "properties": {
            "id": {"$ref": "common#/$defs/Id"},
            "name": {"type": "string"},
            "billing": {"$ref": "common#/$defs/Address"},
            "shipping": {"$ref": "common#/$defs/Address"},
        },
        "required": ["id"],
    });
    if cycle {
        customer["properties"]["orders"] =
            json!({"type": "array", "items": {"$ref": "orders#/$defs/Order"}});
    }
    let money = json!({
        "type": "object",
        "properties": {
            "amount": {"type": "string"},
            "currency": {"type": "string", "minLength": 3, "maxLength": 3},
        },
        "required": ["amount", "currency"],
    });
    let address = json!({
        "type": "object",
        "properties": {
            "street": {"type": "string"},
            "city": {"type": "string"},
            "country": {"type": "string"},
        },
    });
    json!({
        "$id": "https://api.invalid/result",
        "type": "object",
        "properties": {
            "orders": {"type": "array", "items": {"$ref": "orders#/$defs/Order"}},
            "customer": {"$ref": "customers#/$defs/Customer"},
            "next": {"$ref": "common#/$defs/Cursor"},
        },
        "$defs": {
            "common": {"$id": "https://api.invalid/common", "$defs": {
                "Id": {"type": "string", "pattern": "^[a-z0-9-]+$"},
                "Money": money,
                "Address": address,
                "Cursor": {"type": ["string", "null"]},
            }},
            "customers": {"$id": "https://api.invalid/customers", "$defs": {"Customer": customer}},
            "products": {"$id": "https://api.invalid/products", "$defs": {"Product": {
                "type": "object",
                "properties": {
                    "id": {"$ref": "common#/$defs/Id"},
                    "price": {"$ref": "common#/$defs/Money"},
                    "tags": {"type": "array", "items": {"type": "string"}},
                },
            }}},
            "orders": {"$id": "https://api.invalid/orders", "$defs": {
                "Order": {
                    "type": "object",
                    "properties": {
                        "id": {"$ref": "common#/$defs/Id"},
                        "customer": {"$ref": "customers#/$defs/Customer"},
                        "lines": {"type": "array", "items": {"$ref": "#/$defs/Line"}},
                        "total": {"$ref": "common#/$defs/Money"},
                    },
                    "unevaluatedProperties": false,
                },
                "Line": {
                    "type": "object",
                    "properties": {
                        "product": {"$ref": "products#/$defs/Product"},
                        "quantity": {"type": "integer", "minimum": 1},
                        "price": {"$ref": "common#/$defs/Money"},
                    },
                },
            }},
        },
    })
}

#[test]
fn an_ordinary_bundle_counts_far_under_its_bound() {
    for cycle in [false, true] {
        let schema = bundle(cycle);
        let (count, read) = counted(draft(&schema), &schema);
        assert!(
            count.is_some_and(|count| count < BASE / 10),
            "{count:?} of {read}"
        );
    }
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
    for levels in 8..=14 {
        rows.push((format!("resources k={levels}"), resources(levels, None)));
    }
    for levels in 5..=12 {
        rows.push((
            format!("gathering resources k={levels}"),
            resources(levels, Some("unevaluatedProperties")),
        ));
    }
    rows.push(("bundle".to_owned(), bundle(false)));
    rows.push(("bundle with a cycle".to_owned(), bundle(true)));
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
    for levels in [12, 14] {
        rows.push((format!("resources k={levels}"), resources(levels, None)));
    }
    for (name, schema) in rows {
        let started = std::time::Instant::now();
        let built = jsonschema::options()
            .with_draft(draft(&schema))
            .build(&schema)
            .is_ok();
        println!("{name}: plain build {built}, {:?}", started.elapsed());
    }
}

/// Definitions `l0` to `levels`, each applying the next twice by `keyword`,
/// the levels `gathering` names writing `unevaluatedProperties: false`.
fn chain(levels: usize, keyword: &str, gathering: impl Fn(usize) -> bool) -> Value {
    let mut defs: serde_json::Map<String, Value> = (0..levels)
        .map(|i| {
            let next = json!({"$ref": format!("#/$defs/l{}", i + 1)});
            let mut level = serde_json::Map::new();
            if keyword == "if" {
                level.insert("if".to_owned(), next.clone());
                level.insert("then".to_owned(), next.clone());
                level.insert("else".to_owned(), next);
            } else {
                level.insert(keyword.to_owned(), json!([next, next]));
            }
            if gathering(i) {
                level.insert("unevaluatedProperties".to_owned(), json!(false));
            }
            (format!("l{i}"), Value::Object(level))
        })
        .collect();
    let mut leaf = serde_json::Map::new();
    if gathering(levels) {
        leaf.insert("unevaluatedProperties".to_owned(), json!(false));
    }
    defs.insert(format!("l{levels}"), Value::Object(leaf));
    json!({"$defs": defs, "$ref": "#/$defs/l0"})
}

/// Gatherers nested inline, each applying two copies of the next.
fn inline(levels: usize) -> Value {
    (0..levels).fold(
        json!({"unevaluatedProperties": false}),
        |inner, _| json!({"allOf": [inner, inner], "unevaluatedProperties": false}),
    )
}

/// One gatherer applying `breadth` references to a subschema with one
/// `allOf` entry: the engine compiles that entry at `breadth` locations.
fn one_entry(breadth: usize) -> Value {
    json!({
        "$defs": {"t": {"allOf": [{"type": "object"}]}},
        "allOf": vec![json!({"$ref": "#/$defs/t"}); breadth],
        "unevaluatedProperties": false,
    })
}

/// A family of shapes: its name, its sizes, and the shape at a size.
type Family = (&'static str, &'static [usize], fn(usize) -> Value);

/// Two resources at each of `levels` levels, each applying both of the
/// next level's by `$ref`, each writing `gathering` when it is given. A
/// `$ref` that leaves a resource adds it to the dynamic scope, and the
/// engine compiles a target once per dynamic scope that reaches it.
fn resources(levels: usize, gathering: Option<&str>) -> Value {
    let mut defs = serde_json::Map::new();
    for i in 0..=levels {
        for side in ["a", "b"] {
            let mut resource = serde_json::Map::new();
            resource.insert(
                "$id".to_owned(),
                json!(format!("https://schemas.invalid/{side}{i}")),
            );
            if i < levels {
                resource.insert(
                    "allOf".to_owned(),
                    json!([{"$ref": format!("a{}", i + 1)}, {"$ref": format!("b{}", i + 1)}]),
                );
            }
            if let Some(gathering) = gathering {
                resource.insert(gathering.to_owned(), json!(false));
            }
            defs.insert(format!("{side}{i}"), Value::Object(resource));
        }
    }
    json!({"$id": "https://schemas.invalid/root", "$defs": defs, "$ref": "a0"})
}

/// What the engine's build costs, shape by shape, beside the reading's
/// count: how many times it compiles an object whole, and the sum over
/// objects of that number squared. Run by hand, in a release build, with
/// `--ignored --nocapture`; a family stops past 0.7 s.
#[test]
#[ignore = "a measure: run by hand"]
fn measure_engine_builds() {
    const LEVELS: [usize; 7] = [8, 9, 10, 11, 12, 13, 14];
    const BREADTHS: [usize; 5] = [1_000, 2_000, 4_000, 8_000, 16_000];
    const RESOURCES: [usize; 5] = [6, 8, 10, 12, 14];
    let families: [Family; 10] = [
        ("all gatherers", &LEVELS, |k| chain(k, "allOf", |_| true)),
        ("top gatherer", &LEVELS, |k| chain(k, "allOf", |i| i == 0)),
        ("two top", &LEVELS, |k| chain(k, "allOf", |i| i < 2)),
        ("alternate", &LEVELS, |k| chain(k, "allOf", |i| i % 2 == 0)),
        ("all anyOf", &LEVELS, |k| chain(k, "anyOf", |_| true)),
        ("all if", &LEVELS, |k| chain(k, "if", |_| true)),
        ("inline", &LEVELS, inline),
        ("one entry", &BREADTHS, one_entry),
        ("resources", &RESOURCES, |k| resources(k, None)),
        ("gathering resources", &RESOURCES, |k| {
            resources(k, Some("unevaluatedProperties"))
        }),
    ];
    for (name, sizes, family) in families {
        for &size in sizes {
            let schema = family(size);
            let (count, read) = counted(draft(&schema), &schema);
            let (compiles, squares, elapsed) = compiles(&schema);
            println!(
                "{name} {size}: count {count:?} of {}, compiles {compiles}, squares {squares}, \
                 {elapsed:?}",
                BASE + PER * read
            );
            if elapsed.as_millis() > 700 {
                break;
            }
        }
    }
}

/// `value` with `x-probe` in each of its objects.
fn probed(value: &Value) -> Value {
    match value {
        Value::Object(members) => {
            let mut members: serde_json::Map<String, Value> = members
                .iter()
                .map(|(name, member)| (name.clone(), probed(member)))
                .collect();
            members.insert("x-probe".to_owned(), json!(true));
            Value::Object(members)
        }
        Value::Array(items) => Value::Array(items.iter().map(probed).collect()),
        other @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => {
            other.clone()
        }
    }
}

/// How the engine builds `schema`: how many times it compiles an object
/// whole, the sum over objects of that number squared, and how long the
/// build takes.
#[expect(
    clippy::disallowed_methods,
    reason = "a measure says how long the engine took"
)]
fn compiles(schema: &Value) -> (u64, u64, std::time::Duration) {
    let compiled: Arc<Mutex<HashMap<usize, u64>>> = Arc::default();
    let seen = Arc::clone(&compiled);
    let schema = probed(schema);
    let started = std::time::Instant::now();
    let built = jsonschema::options_for::<Metered>()
        .with_draft(draft(&schema))
        .with_keyword("x-probe", move |parent, _, _| {
            *seen
                .lock()
                .expect("a measure's lock")
                .entry(std::ptr::from_ref(parent) as usize)
                .or_default() += 1;
            let keyword: Box<dyn for<'i> jsonschema::Keyword<'i, Metered>> = Box::new(NoKeyword);
            Ok(keyword)
        })
        .build(&schema);
    let elapsed = started.elapsed();
    drop(built);
    let compiled = compiled.lock().expect("a measure's lock");
    (
        compiled.values().sum(),
        compiled.values().map(|count| count * count).sum(),
        elapsed,
    )
}
