//! What checking a result may spend (RFC §21.2, RMK-2336): the reference
//! implementation's `tests/tools/test_mcp_check_budget.py`, in this
//! engine's steps. Each engine counts its own: the two agree far from the
//! budget, not near it. Past one formula test, the attack shapes run on a
//! budget of 2,000 steps plus 10 per value, as Python's do.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value, json};

use super::metered::Instance;
use super::plan::{self, Plan};
use super::{OutputSchema, budget, checked_within};

const D4: &str = "http://json-schema.org/draft-04/schema#";
const D7: &str = "http://json-schema.org/draft-07/schema#";
const D2019: &str = "https://json-schema.org/draft/2019-09/schema";
const D2020: &str = "https://json-schema.org/draft/2020-12/schema";
const TOO_COSTLY: &str = "Invalid schema for tool count: checking this result is too costly";
const BROKEN: &str = "Invalid structured content returned by tool count: ";

/// Definitions `l0` to `levels`, each applying the next twice.
fn diamonds(levels: usize, key: &str) -> Value {
    let mut defs: Map<String, Value> = (0..levels)
        .map(|i| {
            let next = format!("#/{key}/l{}", i + 1);
            (
                format!("l{i}"),
                json!({"allOf": [{"$ref": next}, {"$ref": next}]}),
            )
        })
        .collect();
    defs.insert(format!("l{levels}"), json!({"type": "object"}));
    Value::Object(defs)
}

/// An `anyOf` of `branches` constants no value is, then the integers, and
/// a result of `values` integers: each value tries every branch, a check
/// past its budget in every engine when wide enough (the scenario's
/// `branches_tried_at_each_value`).
fn wide(branches: i64, values: usize) -> (Value, Value) {
    let mut tried: Vec<Value> = (1..=branches).map(|k| json!({"const": -k})).collect();
    tried.push(json!({"type": "integer"}));
    let schema = json!({"properties": {"items": {"items": {"anyOf": tried}}}});
    (schema, json!({"items": (0..values).collect::<Vec<_>>()}))
}

/// Objects nested `depth` deep, each under `b`: a pointer's segments.
fn nested_defs(depth: usize) -> Value {
    (0..depth).fold(json!({}), |inner, _| json!({"b": inner}))
}

/// Two resources each referencing the other: the dynamic scope grows by
/// one at each, and each item's `$dynamicRef` would walk all of it.
fn scope_walk(item: &Value) -> Value {
    json!({
        "$id": "https://schemas.invalid/a",
        "$dynamicAnchor": "n",
        "properties": {
            "x": {"$ref": "https://schemas.invalid/c"},
            "items": {"items": item},
        },
        "$defs": {"c": {
            "$id": "https://schemas.invalid/c",
            "properties": {"x": {"$ref": "https://schemas.invalid/a"}},
        }},
    })
}

/// The same in 2019-09, each item checked against `item`.
fn recursive_scope_walk(item: &Value, more: &Value) -> Value {
    let mut defs = json!({"c": {
        "$id": "https://schemas.invalid/c",
        "$recursiveAnchor": true,
        "properties": {"x": {"$ref": "https://schemas.invalid/a"}},
    }});
    if let (Some(defs), Some(more)) = (defs.as_object_mut(), more.as_object()) {
        defs.extend(more.clone());
    }
    json!({
        "$schema": D2019,
        "$id": "https://schemas.invalid/a",
        "$recursiveAnchor": true,
        "properties": {
            "x": {"$ref": "https://schemas.invalid/c"},
            "items": {"items": item},
        },
        "$defs": defs,
    })
}

/// The 2019-09 walk, each item reaching `levels` gatherers down a chain of
/// `$ref` to one `$recursiveRef`.
fn recursive_gathering(levels: usize) -> Value {
    let mut chain = json!({"u0": {"$recursiveRef": "#"}});
    for level in 1..=levels {
        chain[format!("u{level}")] = json!({
            "$ref": format!("#/$defs/u{}", level - 1),
            "unevaluatedProperties": false,
        });
    }
    recursive_scope_walk(&json!({"$ref": format!("#/$defs/u{levels}")}), &chain)
}

/// `items` items, `depth` resources deep.
fn scope_result(depth: usize, items: usize) -> Value {
    let mut result = json!({"items": vec![json!({}); items]});
    for _ in 0..depth {
        result = json!({"x": result});
    }
    result
}

/// A root applying 2 ** 9 subschemas, which its dialect's meta-schema,
/// applied to a member, lands back on at each subschema the member holds.
fn landing_back(dialect: &str, anchor: &Value) -> Value {
    let mut root = json!({
        "$schema": dialect,
        "$id": "https://schemas.invalid/tool",
        "$defs": diamonds(8, "$defs"),
        "allOf": [{"$ref": "#/$defs/l0"}],
        "properties": {"s": {"$ref": dialect}},
    });
    if let (Some(root), Some(anchor)) = (root.as_object_mut(), anchor.as_object()) {
        root.extend(anchor.clone());
    }
    root
}

/// Each attack shape, its sizes times `scale`, and a result its check
/// runs long on: Python's `_PAST_ITS_BUDGET`, then the reviews' probes.
#[expect(clippy::too_many_lines, reason = "a table of cases")]
fn shapes(scale: usize) -> Vec<(&'static str, Value, Value)> {
    let n = |size: usize| size * scale;
    let many = |count: usize, each: &Value| Value::Array(vec![each.clone(); count]);
    vec![
        (
            "an-in-place-cycle",
            json!({
                "$defs": {
                    "a": {"allOf": [{"$ref": "#/$defs/b"}, {"$ref": "#/$defs/a"}]},
                    "b": {"items": {"type": "integer", "minimum": 0}},
                },
                "$ref": "#/$defs/a",
            }),
            json!((0..n(300)).collect::<Vec<_>>()),
        ),
        (
            "a-nested-draft-07-dependencies",
            json!({
                "$defs": diamonds(14 + scale, "$defs"),
                "properties": {"p": {"$schema": D7, "dependencies": {"a": {"$ref": "#/$defs/l0"}}}},
            }),
            json!({"p": {"a": 1}}),
        ),
        (
            "a-nested-2020-12-gatherer",
            json!({
                "$schema": D7,
                "definitions": diamonds(14 + scale, "definitions"),
                "properties": {"p": {
                    "$schema": D2020,
                    "unevaluatedProperties": {"$ref": "#/definitions/l0"},
                }},
            }),
            json!({"p": {"a": {}}}),
        ),
        (
            "a-nested-2020-12-prefix-items",
            json!({
                "$schema": D4,
                "definitions": diamonds(14 + scale, "definitions"),
                "properties": {"p": {"$schema": D2020, "prefixItems": [{"$ref": "#/definitions/l0"}]}},
            }),
            json!({"p": [{}]}),
        ),
        (
            "a-meta-schema-landing-back-by-dynamic-anchor",
            landing_back(D2020, &json!({"$dynamicAnchor": "meta"})),
            json!({"s": {"allOf": many(n(100), &json!({}))}}),
        ),
        (
            "a-meta-schema-landing-back-by-recursive-anchor",
            landing_back(D2019, &json!({"$recursiveAnchor": true})),
            json!({"s": {"allOf": many(n(100), &json!({}))}}),
        ),
        (
            "unique-items-compared-pair-by-pair",
            json!({"uniqueItems": true}),
            json!((0..n(1000)).map(|i| json!({"a": i})).collect::<Vec<_>>()),
        ),
        (
            "enum-compared-entry-by-entry",
            json!({"items": {"enum": (1..=n(2000))
                .map(|i| json!({"a": -i64::try_from(i).unwrap()}))
                .chain([json!({"a": 0})])
                .collect::<Vec<_>>()}}),
            many(n(30), &json!({"a": 0})),
        ),
        (
            "a-gathering-walking-every-member-at-each-subschema",
            json!({
                "allOf": many(n(100), &json!({"additionalProperties": true})),
                "unevaluatedProperties": false,
            }),
            Value::Object((0..n(1000)).map(|i| (format!("k{i}"), json!(0))).collect()),
        ),
        (
            "errors-each-showing-the-whole-value",
            json!({"$schema": D7, "anyOf": many(n(700), &json!({"type": "string"}))}),
            Value::Object((0..n(1000)).map(|i| (format!("k{i}"), json!(i))).collect()),
        ),
        (
            "a-subschema-walked-whole-at-each-item",
            json!({"$schema": D7, "items": Value::Object(
                (0..n(800)).map(|i| (format!("x-{i}"), json!(0))).collect(),
            )}),
            many(n(100), &json!(0)),
        ),
        (
            "enum-compared-by-size",
            json!({"$schema": D7, "enum": (1..=n(50))
                .map(|j| {
                    let mut k: Vec<Value> = (0..n(200) - 1).map(|i| json!(i)).collect();
                    k.push(json!(-i64::try_from(j).unwrap()));
                    json!({"k": k})
                })
                .chain([json!({"k": (0..n(200)).collect::<Vec<_>>()})])
                .collect::<Vec<_>>()}),
            json!({"k": (0..n(200)).collect::<Vec<_>>()}),
        ),
        (
            "errors-written-by-the-length-of-their-message",
            json!({"$schema": D7, "items": {"anyOf": many(n(100), &json!({"type": "string"}))}}),
            json!([many(n(100), &json!("x".repeat(200)))]),
        ),
        (
            "a-false-subschema-showing-the-value-at-each-branch",
            json!({"$schema": D7, "anyOf": many(n(100), &json!(false))}),
            json!((0..n(2000)).collect::<Vec<_>>()),
        ),
        (
            "an-if-false-showing-the-value-at-each-branch",
            json!({"$schema": D7, "allOf": many(n(100), &json!({"if": false}))}),
            json!((0..n(2000)).collect::<Vec<_>>()),
        ),
        (
            "property-dependencies-walked-at-each-item",
            json!({"$schema": D7, "items": {"dependencies": Value::Object(
                (0..n(100))
                    .map(|i| (format!("p{i}"), json!((0..50).map(|j| format!("a{j}")).collect::<Vec<_>>())))
                    .collect(),
            )}}),
            many(n(50), &json!({})),
        ),
        (
            "patterns-matched-against-each-member",
            json!({"$schema": D7, "items": {"patternProperties": Value::Object(
                (0..n(100)).map(|i| (format!("^p{i}$"), json!(true))).collect(),
            )}}),
            many(
                n(50),
                &Value::Object((0..20).map(|j| (format!("k{j}"), json!(0))).collect()),
            ),
        ),
        (
            "a-pointer-followed-segment-by-segment-at-each-item",
            json!({
                "$defs": {"a": nested_defs(50)},
                "items": {"$ref": format!("#/$defs/a{}", "/b".repeat(50))},
            }),
            many(n(100), &json!(0)),
        ),
        (
            "a-dynamic-scope-walked-at-each-item",
            scope_walk(&json!({"$dynamicRef": "#n"})),
            scope_result(20, n(100)),
        ),
        (
            "a-recursive-scope-walked-at-each-item",
            recursive_scope_walk(&json!({"$recursiveRef": "#"}), &json!({})),
            scope_result(20, n(100)),
        ),
        (
            "a-gathering-following-a-pointer-at-each-item",
            json!({
                "$defs": {"a": nested_defs(50)},
                "items": {
                    "$ref": format!("#/$defs/a{}", "/b".repeat(50)),
                    "unevaluatedProperties": false,
                },
            }),
            many(n(10), &json!({})),
        ),
        (
            "a-gathering-walking-the-dynamic-scope-at-each-item",
            scope_walk(&json!({"$dynamicRef": "#n", "unevaluatedProperties": false})),
            scope_result(20, n(10)),
        ),
        (
            "a-gathering-following-a-recursive-ref-at-each-item",
            recursive_gathering(19),
            scope_result(120, n(10)),
        ),
        (
            "empty-subschemas-applied-at-each-item",
            json!({"$schema": D7, "items": {"allOf": many(n(200), &json!({}))}}),
            many(n(10), &json!(0)),
        ),
        (
            "more-patterns-than-re-keeps",
            json!({"$schema": D7, "items": {"patternProperties": Value::Object(
                (0..n(600))
                    .map(|i| (format!("^{i:06}{}$", "a".repeat(200)), json!(true)))
                    .collect(),
            )}}),
            json!([{"k": 0}]),
        ),
        // The reviews' probes: 19 nested gatherers reaching one
        // $recursiveRef at each of 1,400 items; a $ref to #n, 120 resources
        // deep over 40,000 items; a 3.3 MB string failing `type`.
        (
            "review-nested-gatherers-at-each-of-1400-items",
            recursive_gathering(19),
            scope_result(120, 140 * n(10)),
        ),
        (
            "review-a-ref-to-an-anchor-120-deep-over-40000-items",
            scope_walk(&json!({"$ref": "#n"})),
            scope_result(120, 400 * n(100)),
        ),
        (
            "review-a-long-string-failing-its-type",
            json!({"properties": {"p": {"type": "integer"}}}),
            json!({"p": "x".repeat(330_000 * n(10))}),
        ),
    ]
}

/// What a check of a result against a schema came to, and what it cost.
pub(super) struct Measured {
    pub(super) outcome: Result<(), String>,
    pub(super) steps: u64,
    pub(super) build: Duration,
    pub(super) check: Duration,
}

/// `schema` read, built and `result` checked against it within `limit`
/// steps (the budget when `None`), on a thread with the stack they need.
#[expect(
    clippy::disallowed_methods,
    reason = "a measure says how long the engine took"
)]
pub(super) fn measured(schema: &Value, result: &Value, limit: Option<u64>) -> Measured {
    let ready = match plan::plan("count", schema) {
        Plan::Invalid(why) => {
            return Measured {
                outcome: Err(format!("Invalid schema for tool count: {why}")),
                steps: 0,
                build: Duration::ZERO,
                check: Duration::ZERO,
            };
        }
        Plan::Ready(ready) => ready,
    };
    let stack = ready
        .depth
        .build_stack()
        .max(ready.depth.check_stack(result))
        .unwrap_or(64 << 20);
    let (schema, result) = (schema.clone(), result.clone());
    std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            let started = std::time::Instant::now();
            let validator = match ready.built(&schema) {
                Ok(validator) => validator,
                Err(why) => {
                    return Measured {
                        outcome: Err(format!("Invalid schema for tool count: {why}")),
                        steps: 0,
                        build: started.elapsed(),
                        check: Duration::ZERO,
                    };
                }
            };
            let build = started.elapsed();
            let limit = limit.unwrap_or_else(|| budget::limit(&result));
            let started = std::time::Instant::now();
            let outcome = checked_within(&validator, &result, "result", limit)
                .map_err(|unfit| unfit.of_result("count"));
            let check = started.elapsed();
            Measured {
                outcome,
                steps: budget::last_spent(),
                build,
                check,
            }
        })
        .unwrap()
        .join()
        .unwrap()
}

/// Python's small budget: 2,000 steps plus 10 per value.
fn small(result: &Value) -> u64 {
    let budget = budget::limit(result);
    2_000 + (budget.saturating_sub(budget::BASE)) / 10
}

#[test]
fn the_budget_is_50_000_steps_plus_100_per_value_up_to_5_000_000() {
    assert_eq!(budget::limit(&json!({"a": [1]})), 50_300);
    assert_eq!(
        budget::limit(&json!((0..49_498).collect::<Vec<_>>())),
        4_999_900
    );
    assert_eq!(
        budget::limit(&json!((0..60_000).collect::<Vec<_>>())),
        5_000_000
    );
}

#[test]
fn a_check_past_its_budget_names_it() {
    let (schema, result) = wide(2_000, 200);
    let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&result));
    assert_eq!(
        checked.unwrap_err(),
        format!("{TOO_COSTLY} (more than 70200 validation steps)")
    );
}

/// The attack shapes this engine checks within a small budget, where the
/// reference implementation's engine runs past it: kept or failed as
/// invalid, never too costly.
const FAST_HERE: [&str; 14] = [
    // Work Python's engine does at each item, this one does once, as it
    // builds: references resolved, dynamic ones included; patterns compiled.
    "a-pointer-followed-segment-by-segment-at-each-item",
    "a-dynamic-scope-walked-at-each-item",
    "a-recursive-scope-walked-at-each-item",
    "a-gathering-following-a-pointer-at-each-item",
    "a-gathering-walking-the-dynamic-scope-at-each-item",
    "more-patterns-than-re-keeps",
    "a-subschema-walked-whole-at-each-item",
    // Work it does not do: a reference to the subschema being applied to
    // the same value; an `if` alone; an empty subschema; a dialect named
    // below the root without `$id`, which the RFC leaves to the engine.
    "an-in-place-cycle",
    "an-if-false-showing-the-value-at-each-branch",
    "empty-subschemas-applied-at-each-item",
    "a-nested-draft-07-dependencies",
    // `uniqueItems` hashes each item once.
    "unique-items-compared-pair-by-pair",
    // References applying the next one twice to the same value, under
    // `unevaluatedProperties` or in `prefixItems`: applied once each since
    // jsonschema 0.65.
    "a-nested-2020-12-gatherer",
    "a-nested-2020-12-prefix-items",
];

#[test]
fn a_check_past_its_budget_fails_the_call() {
    let mut wrong = Vec::new();
    for (name, schema, result) in shapes(1) {
        if name.starts_with("review-") {
            continue;
        }
        let measured = measured(&schema, &result, Some(small(&result)));
        let too_costly = measured
            .outcome
            .as_ref()
            .is_err_and(|error| error.starts_with(TOO_COSTLY));
        if too_costly == FAST_HERE.contains(&name) {
            wrong.push(format!(
                "{name}: {:?}, {} steps",
                measured.outcome, measured.steps
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A Pydantic-style union: an array of models told apart by a `kind`.
fn union(variants: usize, fields: usize) -> Value {
    let field = json!({"anyOf": [{"type": "integer"}, {"type": "null"}], "default": null});
    let defs: Map<String, Value> = (0..variants)
        .map(|v| {
            let mut properties: Map<String, Value> = (0..fields)
                .map(|j| (format!("f{j}"), field.clone()))
                .collect();
            properties.insert(
                "kind".to_owned(),
                json!({"const": format!("k{v}"), "type": "string"}),
            );
            (
                format!("M{v}"),
                json!({
                    "type": "object",
                    "title": format!("M{v}"),
                    "properties": properties,
                    "required": ["kind"],
                }),
            )
        })
        .collect();
    json!({
        "$defs": defs,
        "type": "array",
        "items": {"anyOf": (0..variants)
            .map(|v| json!({"$ref": format!("#/$defs/M{v}")}))
            .collect::<Vec<_>>()},
    })
}

/// `items` models of a union of `variants`, each with `fields` fields.
fn union_result(variants: usize, fields: usize, items: usize) -> Value {
    json!(
        (0..items)
            .map(|i| {
                let mut model: Map<String, Value> =
                    (0..fields).map(|j| (format!("f{j}"), json!(j))).collect();
                model.insert("kind".to_owned(), json!(format!("k{}", i % variants)));
                Value::Object(model)
            })
            .collect::<Vec<_>>()
    )
}

/// Each schema, and an ordinary large result that passes: Python's
/// `_WITHIN_ITS_BUDGET`.
fn ordinary() -> Vec<(&'static str, Value, Value)> {
    vec![
        (
            "a-pydantic-style-union",
            union(4, 6),
            union_result(4, 6, 100),
        ),
        (
            "a-strict-array-gathered-once",
            json!({"prefixItems": [{}], "contains": true, "unevaluatedItems": false}),
            json!(vec![0; 5000]),
        ),
        (
            "a-strict-object-gathered-once",
            json!({"additionalProperties": {"type": "integer"}, "unevaluatedProperties": false}),
            Value::Object((0..3000).map(|i| (format!("k{i}"), json!(i))).collect()),
        ),
    ]
}

#[test]
fn an_ordinary_large_result_passes() {
    for (name, schema, result) in ordinary() {
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&result));
        assert_eq!(checked, Ok(()), "{name}");
    }
}

#[test]
fn a_check_s_budget_ends_with_it() {
    let (schema, many) = wide(2_000, 200);
    let schema = Arc::new(OutputSchema::new(schema));
    let past = schema.check_now("count", Some(&many));
    assert!(past.unwrap_err().starts_with(TOO_COSTLY));
    // The next check has a budget of its own; outside a check, the
    // validator counts nothing.
    let (small, few) = wide(2, 3);
    let small = Arc::new(OutputSchema::new(small));
    assert_eq!(small.check_now("count", Some(&few)), Ok(()));
    let Some(Ok(validator)) = small.validator.get() else {
        panic!("built");
    };
    assert!(validator.is_valid(Instance(&json!({}))));
}

/// A model closed at each level by an `anyOf`, a `oneOf` or an `if`
/// reaching its base is checked however deep it nests: the closing applies
/// the base again where the keyword applied it, which the engine keeps
/// (RMK-2615); a member the deepest level does not hold still fails.
// Python: tests/tools/test_mcp_check_verdicts.py::test_a_closed_model_is_checked_however_deep_it_nests
#[test]
fn a_closed_model_is_checked_however_deep_it_nests() {
    let base = json!({"$ref": "#/$defs/base"});
    let other = json!({"$ref": "#/$defs/base", "properties": {"other": true}});
    let chain = |depth, last| (0..depth).fold(last, |inner, _| json!({"child": inner}));
    for node in [
        json!({"anyOf": [{"type": "string"}, base]}),
        json!({"anyOf": [base, other]}),
        json!({"oneOf": [{"type": "string"}, base]}),
        json!({"if": base, "else": false}),
    ] {
        let mut closed = node.clone();
        closed["unevaluatedProperties"] = json!(false);
        let schema = Arc::new(OutputSchema::new(json!({
            "$defs": {
                "node": closed,
                "base": {"type": "object", "properties": {"child": {"$ref": "#/$defs/node"}}},
            },
            "$ref": "#/$defs/node",
        })));
        let deep = schema.check_now("count", Some(&chain(20, json!({}))));
        let broken = schema.check_now("count", Some(&chain(5, json!({"extra": 1}))));
        assert_eq!(deep, Ok(()), "{node}");
        assert!(broken.unwrap_err().starts_with(BROKEN), "{node}");
    }
}

/// Lists closed at each level by `unevaluatedItems` beside an `allOf` of
/// their `prefixItems` are checked however deep they nest (RMK-2615).
// Python: tests/tools/test_mcp_check_verdicts.py::test_closed_lists_are_checked_however_deep_they_nest
#[test]
fn closed_lists_are_checked_however_deep_they_nest() {
    let schema = Arc::new(OutputSchema::new(json!({
        "$defs": {
            "list": {"allOf": [{"$ref": "#/$defs/pair"}], "unevaluatedItems": false},
            "pair": {"type": "array", "prefixItems": [{"$ref": "#/$defs/list"}]},
        },
        "properties": {"list": {"$ref": "#/$defs/list"}},
    })));
    let (nested, broken) = (0..20)
        .fold((json!([]), json!([[], "extra"])), |(nested, broken), _| {
            (json!([nested]), json!([broken]))
        });
    let deep = schema.check_now("count", Some(&json!({"list": nested})));
    let refused = schema.check_now("count", Some(&json!({"list": broken})));
    assert_eq!(deep, Ok(()));
    assert!(refused.unwrap_err().starts_with(BROKEN));
}

#[test]
fn a_long_string_failing_its_type_fails_as_invalid() {
    let long = "x".repeat(4_000_000);
    let schema = Arc::new(OutputSchema::new(
        json!({"properties": {"p": {"type": "integer"}}}),
    ));
    let checked = schema.check_now("count", Some(&json!({"p": long})));
    assert!(checked.unwrap_err().starts_with(BROKEN));
}

#[test]
fn an_error_shows_a_subschema_as_the_schema_wrote_it() {
    let written = json!({"anyOf": [{"required": ["a"]}, {"required": ["b"]}]});
    let schema = Arc::new(OutputSchema::new(json!({"not": written})));
    let checked = schema.check_now("count", Some(&json!({"a": 1})));
    assert_eq!(
        checked.unwrap_err(),
        format!("{BROKEN}{written} is not allowed for {{\"a\":1}}")
    );
}

/// A Draft 7 reference naming a chain of references names its end: a
/// check applies the chain's end at no more steps than its own.
#[test]
fn a_draft_7_chain_of_references_costs_its_end() {
    let defs: Map<String, Value> = (0..500)
        .map(|i| {
            (
                format!("c{i}"),
                json!({"$ref": format!("#/definitions/c{}", i + 1)}),
            )
        })
        .chain([("c500".to_owned(), json!({"type": "integer"}))])
        .collect();
    let chained =
        json!({"$schema": D7, "definitions": defs, "items": {"$ref": "#/definitions/c0"}});
    let direct = json!({
        "$schema": D7,
        "definitions": {"c500": {"type": "integer"}},
        "items": {"$ref": "#/definitions/c500"},
    });
    let result = json!((0..100).collect::<Vec<_>>());
    let (chained, direct) = (
        measured(&chained, &result, None),
        measured(&direct, &result, None),
    );
    assert_eq!((chained.outcome, chained.steps), (Ok(()), direct.steps));
}

/// Each attack shape and the reviews' probes at the tests' sizes and ten
/// times them, then ordinary results, each read, built and checked within
/// its budget: run by hand, in a release build, with `--ignored
/// --nocapture`, `ROOMKIT_MCP_OPENAPI_SCHEMA` naming the meta-schema of
/// `OpenAPI` 3.1 to check a document against.
#[test]
#[ignore = "a measure: run by hand"]
fn measure_checks() {
    let mut rows = Vec::new();
    for scale in [1, 10] {
        for (name, schema, result) in shapes(scale) {
            rows.push((format!("{name} x{scale}"), schema, result));
        }
    }
    rows.push((
        "pydantic-list-of-models x5000".to_owned(),
        union(1, 8),
        union_result(1, 8, 5000),
    ));
    rows.push((
        "discriminated-union 10 variants x2000".to_owned(),
        union(10, 6),
        union_result(10, 6, 2000),
    ));
    if let Some(path) = std::env::var_os("ROOMKIT_MCP_OPENAPI_SCHEMA") {
        let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        rows.push((
            "openapi-3.1-document".to_owned(),
            schema,
            openapi_document(200),
        ));
    }
    for (name, schema, result) in rows {
        let values = budget::limit(&result).saturating_sub(budget::BASE) / budget::PER;
        let measured = measured(&schema, &result, None);
        let outcome = match &measured.outcome {
            Ok(()) => "kept".to_owned(),
            Err(error) if error.starts_with(BROKEN) => "invalid result".to_owned(),
            Err(error) => error.chars().skip(31).take(60).collect(),
        };
        let tenths = measured.steps * 10 / values.max(1);
        println!(
            "{name}: {outcome}; {} steps, {values} values, {}.{} steps/value; build {:?}, check \
             {:?}",
            measured.steps,
            tenths / 10,
            tenths % 10,
            measured.build,
            measured.check,
        );
    }
}

/// An `OpenAPI` 3.1 document of `paths` paths, each with two operations,
/// parameters, a request body and responses whose schemas reference
/// components.
fn openapi_document(paths: usize) -> Value {
    let schema = |i: usize| json!({"$ref": format!("#/components/schemas/S{}", i % 50)});
    let paths: Map<String, Value> = (0..paths)
        .map(|i| {
            let operation = |verb: &str| {
                json!({
                    "operationId": format!("{verb}{i}"),
                    "summary": "An operation.",
                    "tags": ["t"],
                    "parameters": [
                        {"name": "id", "in": "path", "required": true, "schema": {"type": "string"}},
                        {"name": "q", "in": "query", "schema": {"type": "integer", "minimum": 0}},
                    ],
                    "responses": {
                        "200": {
                            "description": "OK",
                            "content": {"application/json": {"schema": schema(i)}},
                        },
                        "404": {"description": "Not found"},
                    },
                })
            };
            let mut post = operation("post");
            post["requestBody"] = json!({"content": {"application/json": {"schema": schema(i + 1)}}});
            (
                format!("/items{i}/{{id}}"),
                json!({"get": operation("get"), "post": post}),
            )
        })
        .collect();
    let schemas: Map<String, Value> = (0..50)
        .map(|i| {
            (
                format!("S{i}"),
                json!({
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "id": {"type": "string"},
                        "count": {"type": "integer"},
                        "next": {"$ref": format!("#/components/schemas/S{}", (i + 1) % 50)},
                        "tags": {"type": "array", "items": {"type": "string"}},
                    },
                }),
            )
        })
        .collect();
    json!({
        "openapi": "3.1.0",
        "info": {"title": "An API", "version": "1.0.0"},
        "paths": paths,
        "components": {"schemas": schemas},
    })
}
