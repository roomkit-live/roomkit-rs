//! What reading an output schema counts (RFC §21.2, RMK-2336): the
//! reference implementation's `tests/tools/test_mcp_schema_cost.py`, row
//! for row, with the same numbers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use jsonschema::Draft;
use serde_json::{Value, json};

use super::budget::{CAP, limit};
use super::cost::{BASE, PER, counted, counted_again, too_costly};
use super::metered::Metered;
use super::reach::Reach;
use super::{NoKeyword, OutputSchema};

const D4: &str = "http://json-schema.org/draft-04/schema#";
const D6: &str = "http://json-schema.org/draft-06/schema#";
const D7: &str = "http://json-schema.org/draft-07/schema#";
const D2019: &str = "https://json-schema.org/draft/2019-09/schema";
const D2020: &str = "https://json-schema.org/draft/2020-12/schema";
const D3: &str = "http://json-schema.org/draft-03/schema";

/// The dialect `schema` is read in.
fn draft(schema: &Value) -> Draft {
    match schema.get("$schema").and_then(Value::as_str) {
        Some(D4) => Draft::Draft4,
        Some(D6) => Draft::Draft6,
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
        // The gathering counts the meta-schema one; compiling it weighs the
        // 123 objects it and its vocabularies hold.
        (
            "a-document-held-one",
            json!({"$ref": D2020, "unevaluatedProperties": false}),
            Some(2 + 123),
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
        // A reference into another document resolves there: a $ref to a's n
        // names a's subschema, though the root declares n too, and comes
        // back to no gatherer.
        (
            "a-ref-to-another-document-s-dynamic-anchor-no-cycle",
            json!({
                "$id": "https://schemas.invalid/root",
                "$defs": {"a": {
                    "$id": "https://schemas.invalid/a",
                    "$defs": {"na": {"$dynamicAnchor": "n"}},
                }},
                "$dynamicAnchor": "n",
                "$ref": "https://schemas.invalid/a#n",
                "unevaluatedItems": false,
            }),
            Some(3),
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

/// Two levels of resources two by two, a2 and b2 each naming e by a
/// pointer into resource s, e writing `written`; r a resource of two
/// properties, s's root, in `dialect` where one is named. Python's
/// `_rooted`.
fn rooted(written: &Value, dialect: Option<&str>) -> Value {
    let mut schema =
        holding(&json!({"properties": {"p": {"$ref": format!("{}#/$defs/e", r("s"))}}}));
    let properties = json!({"q": {"type": "string"}, "t": {"type": "string"}});
    schema["$defs"]["s"] =
        json!({"$id": r("s"), "properties": properties, "$defs": {"e": written}});
    schema["$defs"]["r"] = json!({"$id": r("r"), "properties": properties});
    if let Some(dialect) = dialect {
        schema["$schema"] = json!(dialect);
    }
    schema
}

/// As [`rooted`] in 2019-09, the root and s declaring `$recursiveAnchor:
/// true`: a `$recursiveRef` in e lands on the root. Python's
/// `_landing_on_the_root`.
fn landing_on_the_root(written: &Value) -> Value {
    let mut schema = rooted(written, Some(D2019));
    schema["$recursiveAnchor"] = json!(true);
    schema["$defs"]["s"]["$recursiveAnchor"] = json!(true);
    schema
}

/// As [`rooted`] in 2020-12, the root and r declaring `$dynamicAnchor: n`:
/// a `$dynamicRef` in e naming r's n lands on the root. Python's
/// `_dynamic_landing_on_the_root`.
fn dynamic_landing_on_the_root(written: &Value) -> Value {
    let mut schema = rooted(written, Some(D2020));
    schema["$dynamicAnchor"] = json!("n");
    schema["$defs"]["r"]["$dynamicAnchor"] = json!("n");
    schema
}

/// Two levels of resources two by two, a2 and b2 each writing `written`:
/// each compiled twice. Python's `_holding`.
fn holding(written: &Value) -> Value {
    let mut schema = resources(2, None);
    for side in ["a", "b"] {
        if let (Some(resource), Some(written)) = (
            schema["$defs"][format!("{side}2")].as_object_mut(),
            written.as_object(),
        ) {
            resource.extend(written.clone());
        }
    }
    schema
}

/// A `$ref` naming o's `$dynamicAnchor`, written in m, which the root
/// reaches straight and through x, x declaring that anchor too; the root's
/// property `first` written first. o applies a two-level diamond of
/// resources. Python's `_anchored`.
fn anchored(first: &str) -> Value {
    let mut defs = resources(1, None)["$defs"].clone();
    defs["x"] = json!({"$id": r("x"), "$dynamicAnchor": "n", "properties": {"c": {"$ref": "m"}}});
    defs["m"] = json!({"$id": r("m"), "properties": {"d": {"$ref": "o#n"}}});
    defs["o"] = json!({
        "$id": r("o"),
        "$dynamicAnchor": "n",
        "allOf": [{"$ref": "a0"}, {"$ref": "b0"}],
    });
    let (straight, through) = (json!({"$ref": "m"}), json!({"$ref": "x"}));
    let properties = if first == "m" {
        json!({"m": straight, "x": through})
    } else {
        json!({"x": through, "m": straight})
    };
    json!({"$id": r("root"), "$defs": defs, "properties": properties})
}

/// A resource h declaring `names` dynamic anchors, a0 first, and writing
/// `references` `$dynamicRef: "#a0"`, each landing on the root, which
/// declares a0 too. Python's `_compared`.
fn compared(names: usize, references: usize) -> Value {
    let defs: serde_json::Map<String, Value> = (0..names)
        .map(|at| {
            (
                format!("d{at}"),
                json!({"$dynamicAnchor": format!("a{at}")}),
            )
        })
        .collect();
    let properties: serde_json::Map<String, Value> = (0..references)
        .map(|at| (format!("p{at}"), json!({"$dynamicRef": "#a0"})))
        .collect();
    json!({
        "$id": r("root"),
        "$dynamicAnchor": "a0",
        "$defs": {"h": {"$id": "h", "$defs": defs, "properties": properties}},
        "properties": {"h": {"$ref": "h"}},
    })
}

/// `resources` resources, each naming the 2020-12 meta-schema by
/// `keyword`, the root referencing each. Python's `_meta`.
fn meta(resources: usize, keyword: &str) -> Value {
    let defs: serde_json::Map<String, Value> = (0..resources)
        .map(|at| {
            (
                format!("r{at}"),
                json!({"$id": r(&format!("r{at}")), keyword: D2020}),
            )
        })
        .collect();
    let properties: serde_json::Map<String, Value> = (0..resources)
        .map(|at| (format!("p{at}"), json!({"$ref": format!("r{at}")})))
        .collect();
    json!({"$id": r("root"), "$defs": defs, "properties": properties})
}

/// The resource `x`, referenced from a and from b: compiled in two scopes;
/// `others` beside it. Python's `_twice`.
fn twice(x: &Value, others: &Value, dialect: &str) -> Value {
    let mut defs = json!({
        "a": {"$id": "a", "properties": {"x": {"$ref": "x"}}},
        "b": {"$id": "b", "properties": {"x": {"$ref": "x"}}},
        "x": x,
    });
    if let (Some(defs), Some(others)) = (defs.as_object_mut(), others.as_object()) {
        defs.extend(others.clone());
    }
    let mut schema = json!({
        "$schema": dialect,
        "$id": r("root"),
        "properties": {"p": {"$ref": "a"}, "r": {"$ref": "b"}},
    });
    schema[if dialect == D7 {
        "definitions"
    } else {
        "$defs"
    }] = defs;
    schema
}

/// A resource a applying `x`, and naming it again through the root's
/// document; t, a resource of its own. Python's `_named_through_the_root`.
fn named_through_the_root(x: &Value) -> Value {
    let resource = json!({
        "$id": "a",
        "properties": {"x": x, "y": {"$ref": format!("{}#/$defs/a/properties/x", r("root"))}},
    });
    let t = json!({"$id": "t", "properties": {"q": {"type": "string"}}});
    json!({"$id": r("root"), "$ref": "a", "$defs": {"a": resource, "t": t}})
}

/// A resource r whose root writes `keyword` `"#"`, the root naming r as
/// `named` says. Python's `_recursive`.
fn recursive(named: &str, keyword: &str) -> Value {
    json!({
        "$schema": if keyword == "$dynamicRef" { D2020 } else { D2019 },
        "$id": r("root"),
        "$defs": {"r": {"$id": "r", keyword: "#", "properties": {"q": {"type": "string"}}}},
        "properties": {"p": {"$ref": named}},
    })
}

/// Each schema, and what compiling its subschemas more than once costs, as
/// the engine does: each compile beyond a subschema's first, and what its
/// gathering counts. Without dynamic anchors, the count is the engine's own
/// number of compiles less one for each subschema it compiles. Python's
/// `_COMPILES`.
#[expect(clippy::too_many_lines, reason = "a table of cases")]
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
        // 1, its boolean subschema's 1 and its gathering's 1: 25 + 2 x 3.
        (
            "a-gathering-resource-in-two-scopes",
            resources(2, Some("unevaluatedProperties")),
            31,
        ),
        // a2 and b2 compiled twice, each weighing 1 and its 20 booleans.
        (
            "booleans-compiled-again-weigh-one-each",
            holding(&json!({"properties": (0..20)
                .map(|at| (format!("p{at}"), json!(true)))
                .collect::<serde_json::Map<String, Value>>()})),
            42,
        ),
        // Each weighing 1, and 1 for each 8 of its 11 values: the string's
        // 1, and 1 for each 128 of its characters.
        (
            "a-string-weighs-by-its-length",
            holding(&json!({"const": "x".repeat(1280)})),
            4,
        ),
        // Each weighing 1, its boolean's 1, and 1 for each 8 of its 11
        // values: the properties' object, and 1 for each 128 characters of
        // the name.
        (
            "a-member-name-weighs-by-its-length",
            holding(&json!({"properties": {"x".repeat(1280): true}})),
            6,
        ),
        // Each weighing 1, and 1 for each 8 of its 41 values, the array
        // included: 6.
        (
            "values-compiled-again-weigh-one-per-eight",
            holding(&json!({"required": (0..40).map(|at| format!("p{at}")).collect::<Vec<_>>()})),
            12,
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
        // A $ref lands where it names, o, however the reading first reaches
        // m: the engine compiles 17 beyond the first, o's diamond in each
        // scope, and the anchor names bound and searched add 8.
        (
            "a-ref-to-a-dynamic-anchor-reached-m-first",
            anchored("m"),
            25,
        ),
        (
            "a-ref-to-a-dynamic-anchor-reached-x-first",
            anchored("x"),
            25,
        ),
        // The engine compiles 5 beyond the first. Each of the four landings
        // outside h compares h's three names with the scope's: 12; the
        // scopes' names bound and the resources searched add 19.
        ("the-names-a-landing-compares-count", compared(3, 2), 36),
        // The 2020-12 meta-schema, compiled in each resource's scope: each
        // compile, the first too, weighs the 123 objects it and its
        // vocabularies hold.
        ("the-meta-schema-in-1-scopes", meta(1, "$ref"), 123),
        ("the-meta-schema-in-3-scopes", meta(3, "$ref"), 123 * 3),
        // A $recursiveRef naming the resource it is written at: another
        // target than the pointer naming r, so r and q compile twice; none
        // where the root named r by its $id.
        (
            "a-recursive-ref-to-its-resource-named-by-a-pointer",
            recursive("#/$defs/r", "$recursiveRef"),
            2,
        ),
        (
            "a-recursive-ref-to-its-resource-named-by-its-id",
            recursive("r", "$recursiveRef"),
            0,
        ),
        // An empty reference names its resource's root as "#" does, and
        // counts as it: s, reached from e in each of a2's and b2's scopes.
        (
            "an-empty-ref-to-a-root-reached-by-a-pointer",
            rooted(&json!({"$ref": ""}), None),
            16,
        ),
        (
            "an-anchored-ref-to-a-root-reached-by-a-pointer",
            rooted(&json!({"$ref": "#"}), None),
            16,
        ),
        // A $recursiveRef naming another subschema compiles what it names
        // too, as a $ref to it: r beside s, from e in each of a2's and b2's
        // scopes.
        (
            "a-recursive-ref-naming-another-resource",
            rooted(&json!({"$recursiveRef": r("r")}), Some(D2019)),
            25,
        ),
        // Whether it names another document is read from what it names, not
        // from a $ref beside it: s, e's own resource, adds no scope.
        (
            "a-recursive-ref-naming-its-resource-beside-a-ref-elsewhere",
            rooted(
                &json!({"$ref": r("r"), "$recursiveRef": r("s")}),
                Some(D2019),
            ),
            25,
        ),
        // The engine compiles no empty $ref: an empty $recursiveRef compiles
        // only where it lands, the root, from e in each scope.
        (
            "an-empty-recursive-ref-landing-on-the-root",
            landing_on_the_root(&json!({"$recursiveRef": ""})),
            35,
        ),
        // What it names resolves in that document: c's n, not that of b,
        // the resource writing the reference.
        (
            "a-dynamic-ref-naming-another-document-s-anchor",
            json!({
                "$id": r("root"),
                "$defs": {
                    "b": {"$id": r("b"), "$defs": {
                        "na": {"$dynamicAnchor": "n"},
                        "g": {"allOf": [{"$dynamicRef": format!("{}#n", r("c"))}]},
                    }},
                    "c": {"$id": r("c"), "$defs": {"na": {"$dynamicAnchor": "n"}}},
                },
                "properties": {"p": {"$ref": format!("{}#/$defs/g", r("b"))}},
            }),
            3,
        ),
        // A $dynamicRef naming a document compiles what it names too, as a
        // $ref with the same value: r, though the reference lands on the
        // root, from e in each scope.
        (
            "a-dynamic-ref-naming-a-document-landing-on-the-root",
            dynamic_landing_on_the_root(&json!({"$dynamicRef": format!("{}#n", r("r"))})),
            48,
        ),
        // Where it lands on what it names, that one compile is all.
        (
            "a-dynamic-ref-naming-a-document",
            rooted(&json!({"$dynamicRef": r("r")}), Some(D2020)),
            16,
        ),
        // A meta-schema a dynamic reference names, which the engine's
        // registry retrieves for the $ref it is given, is compiled in each
        // scope, as one a $ref names.
        (
            "a-recursive-ref-naming-a-meta-schema",
            rooted(&json!({"$recursiveRef": D2019}), Some(D2019)),
            472,
        ),
        (
            "a-dynamic-ref-naming-a-meta-schema",
            rooted(&json!({"$dynamicRef": D2020}), Some(D2020)),
            499,
        ),
        // Any other reference naming the subschema writing it compiles
        // nothing.
        (
            "a-ref-to-the-subschema-writing-it",
            recursive("#/$defs/r", "$ref"),
            0,
        ),
        (
            "a-dynamicRef-to-the-subschema-writing-it",
            recursive("#/$defs/r", "$dynamicRef"),
            0,
        ),
        // b binds m: a, reached again from b while it compiles, compiles
        // again, then b from a; then a closes the cycle. a, n, b, k and back
        // again: 5, and the name each of the three scopes binding m binds:
        // 3.
        (
            "a-target-reached-again-binding-a-new-name-compiles-again",
            json!({
                "$id": r("root"),
                "$ref": "a",
                "$defs": {
                    "a": {"$id": "a", "properties": {"n": {"$ref": "b"}}},
                    "b": {
                        "$id": "b",
                        "$dynamicAnchor": "m",
                        "properties": {"k": {"type": "string"}, "back": {"$ref": "a"}},
                    },
                },
            }),
            8,
        ),
        // x, from a then from b: x, its if, then and else again.
        (
            "then-and-else-compile-with-their-if",
            twice(
                &json!({
                    "$id": "x",
                    "if": {"type": "object"},
                    "then": {"required": ["k"]},
                    "else": {},
                }),
                &json!({}),
                D2020,
            ),
            4,
        ),
        // Draft 7: x, the subschema holding the $ref, t and q again; k,
        // beside the $ref, never compiled.
        (
            "a-draft-7-ref-compiles-without-its-siblings",
            twice(
                &json!({
                    "$id": "x",
                    "allOf": [{"$ref": "t", "properties": {"k": {"type": "string"}}}],
                }),
                &json!({"t": {"$id": "t", "properties": {"q": {"type": "string"}}}}),
                D7,
            ),
            4,
        ),
        // y names x by the root's document and a pointer, a target of its
        // own, in a scope a heads. e, which x applies, starts a resource: a,
        // heading the scope already, is not added again, so t, which e
        // references, is compiled in that scope already. x and e again: 2.
        (
            "a-resource-heading-the-scope-is-not-added-again",
            named_through_the_root(&json!({"allOf": [{"$id": "e", "$ref": "t"}]})),
            2,
        ),
        // y names x by the root's document: a joins the scope, though x is
        // in a, and t compiles in another scope. x, t and q again: 3.
        (
            "a-ref-naming-another-document-adds-its-resource",
            named_through_the_root(&json!({"$ref": "t"})),
            3,
        ),
        // x declares $recursiveAnchor below its resource's root, which
        // counts for nothing: q's $recursiveRef lands on a, compiling.
        // Nothing again; the resource searched adds 1.
        (
            "a-recursive-anchor-below-a-resource-root-is-none",
            json!({
                "$schema": D2019,
                "$id": r("root"),
                "allOf": [{"$ref": "#/$defs/x"}],
                "properties": {"p": {"$ref": "a"}},
                "$defs": {
                    "x": {"$recursiveAnchor": true, "properties": {"k": {"type": "string"}}},
                    "a": {
                        "$id": "a",
                        "$recursiveAnchor": true,
                        "properties": {"q": {"$recursiveRef": "#"}},
                    },
                },
            }),
            1,
        ),
        // b's $dynamicRef lands on the outermost declarer of n in the scope,
        // dc in c, not da in a; the root compiled both by a pointer first.
        // dc and k again: 2; the resources searched and the names bound add
        // 6; what it names, da, compiles again too, as a $ref to a#n would:
        // 5.
        (
            "a-dynamic-ref-lands-on-the-outermost-declarer",
            json!({
                "$id": r("root"),
                "allOf": [{"$ref": "c#/$defs/dc"}, {"$ref": "a#/$defs/da"}],
                "properties": {"p": {"$ref": "c"}},
                "$defs": {
                    "c": {
                        "$id": "c",
                        "properties": {"q": {"$ref": "a"}},
                        "$defs": {"dc": {"$dynamicAnchor": "n", "properties": {"k": {}}}},
                    },
                    "a": {
                        "$id": "a",
                        "properties": {"r": {"$ref": "b"}},
                        "$defs": {
                            "da": {
                                "$dynamicAnchor": "n",
                                "properties": {"k": {}, "l": {}, "m": {}},
                            },
                        },
                    },
                    "b": {"$id": "b", "properties": {"s": {"$dynamicRef": "a#n"}}},
                },
            }),
            13,
        ),
        // The specification's: the gathering's 4, the anchor name the root's
        // scope binds, and the one tree's landing on the root compares. The
        // engine compiles nothing twice.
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
            6,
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
fn a_reference_into_a_meta_schema_weighs_its_dialects_table() {
    // Whatever the pointer or the vocabulary it names: the objects the
    // dialect's meta-schema reaches, the same count in every implementation.
    let weights = [
        (D2020.to_owned(), 123),
        (D2019.to_owned(), 114),
        (D7.to_owned(), 71),
        (format!("{D7}/definitions/nonNegativeInteger"), 71),
        (D6.to_owned(), 68),
        (D4.to_owned(), 68),
        (
            "https://json-schema.org/draft/2020-12/meta/applicator".to_owned(),
            123,
        ),
    ];
    let mut wrong = Vec::new();
    for (named, weight) in weights {
        let count = count(&json!({"properties": {"p": {"$ref": named}}}));
        if count != Some(weight) {
            wrong.push(format!("{named}: {count:?}, not {weight}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A long name copied into the location of each subschema below it, at
/// each compile: the property weighs (1 + 1) x 10,252 characters, each of
/// its four entries (1 + 1) x 10,260, one per 1,024: 20 + 4 x 20. Python's
/// `_LOCATED`.
fn located() -> Value {
    let entries = vec![json!({"type": "string"}); 4];
    json!({"properties": {"x".repeat(10_240): {"anyOf": entries}}})
}

/// Its pointer escaped, `~` and `/` two characters each, and its index
/// written in full: the property weighs (1 + 1) x 1,015 / 1,024, entry 10
/// (1 + 0) x 1,024 / 1,024, entries 0 to 9 (1 + 0) x 1,023 / 1,024.
/// Python's `_ESCAPED`.
fn escaped() -> Value {
    let name = format!("{}{}", "~/".repeat(10), "x".repeat(963));
    json!({"properties": {name: {"anyOf": vec![json!({}); 11]}}})
}

#[test]
fn a_compile_weighs_the_locations_the_engine_builds() {
    assert_eq!(count(&located()), Some(100));
    assert_eq!(count(&escaped()), Some(2));
}

/// A Draft 4 root holding under `$defs`, under a name of `length`
/// characters, a subschema writing `id`, which only the engine's crawl
/// declares there, beside `members`, and referencing it by `reference`,
/// given that name.
fn held_under_a_long_name(
    length: usize,
    id: &str,
    members: &Value,
    reference: fn(&str) -> String,
) -> Value {
    let name = "N".repeat(length);
    json!({
        "$schema": D4,
        "$defs": {name.clone(): with(&json!({"id": id}), members)},
        "properties": {"p": {"$ref": reference(&name)}},
    })
}

#[test]
fn what_reading_costs_is_counted_on_the_schema_as_listed() {
    let pointer = |name: &str| format!("#/$defs/{name}");
    // Python counts 6, the `id` the engine's copy leaves out included.
    let typed = json!({"type": "string"});
    let schema = held_under_a_long_name(2041, "#n", &typed, pointer);
    assert_eq!(count(&schema), Some(6));
    // Python counts 10,058; the copy, without its `id`, 9,958.
    let members: serde_json::Map<String, Value> = (0..98)
        .map(|index| (format!("x{index}"), json!(index)))
        .collect();
    let members = Value::Object(members);
    let schema = held_under_a_long_name(102_993, "#n", &members, pointer);
    let checked = Arc::new(OutputSchema::new(schema)).check_now("t", Some(&json!({})));
    assert_eq!(
        checked.unwrap_err(),
        "Invalid schema for tool t: it is too costly to check (more than 10030 subschema \
         applications)"
    );
    // Named by the URI only the engine's crawl declares: Python holds no
    // document there, compiles nothing of it, and counts 0.
    let schema = held_under_a_long_name(102_993, &r("a"), &members, |_| r("a"));
    assert_eq!(count(&schema), Some(0));
    let checked = Arc::new(OutputSchema::new(schema)).check_now("t", Some(&json!({})));
    assert_eq!(checked, Ok(()));
}

#[test]
fn a_long_name_above_many_subschemas_fails_the_call() {
    // 180 KB, compiled once: about 800 MB of locations in jsonschema-rs.
    let entries = vec![json!({"type": "string"}); 4000];
    let schema = json!({"properties": {"x".repeat(100_000): {"anyOf": entries}}});
    let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
    assert_eq!(
        checked.unwrap_err(),
        "Invalid schema for tool count: it is too costly to check (more than 50020 subschema \
         applications)"
    );
}

#[test]
fn a_schema_invalid_besides_too_costly_says_why_it_is_invalid() {
    // A gatherer reaching a cycle: too costly to check. Python checks the
    // meta-schema, then the references, and only then the cost: beside
    // the costly part, a schema says what it says alone.
    let costly = json!({
        "$defs": {"a": {"allOf": [{"$ref": "#/$defs/a"}]}},
        "properties": {"p": {"$ref": "#/$defs/a", "unevaluatedProperties": false}},
    });
    let said = |schema: Value| {
        Arc::new(OutputSchema::new(schema))
            .check_now("t", Some(&json!({})))
            .unwrap_err()
    };
    assert!(said(costly.clone()).contains("too costly"));
    let invalid = [
        json!({"type": 5}),
        json!({"allOf": [{"$ref": "#/$defs/nope"}]}),
        json!({"minLength": -1}),
    ];
    for written in invalid {
        let alone = said(written.clone());
        assert!(!alone.contains("too costly"), "{alone}");
        assert_eq!(said(with(&costly, &written)), alone, "{written}");
    }
    assert_eq!(
        said(with(&costly, &json!({"minLength": -1}))),
        "Invalid schema for tool t: -1 is less than the minimum of 0"
    );
}

#[test]
fn a_meta_schema_is_none_of_the_subschemas_read() {
    // The root, 98 references and 98 resources: 10,000 + 10 x 197, past
    // which 98 compiles of the meta-schema, 12,054, fail the call; a
    // dynamic reference naming it compiles it as a $ref does, even beside
    // data naming the Draft 3 meta-schema, which the engine never compiles.
    let mut beside_draft_3 = meta(98, "$dynamicRef");
    beside_draft_3["default"] = json!({"$dynamicRef": D3});
    // A document not held a dynamic reference names is no reference that
    // cannot be read: one more subschema read.
    let mut not_held = meta(98, "$ref");
    not_held["properties"]["q"] = json!({"$dynamicRef": "https://x.invalid/a"});
    let mut wrong = Vec::new();
    for (case, schema, bound) in [
        ("referenced", meta(98, "$ref"), 11970),
        ("dynamically-referenced", meta(98, "$dynamicRef"), 11970),
        ("beside-draft-3-data", beside_draft_3, 11970),
        ("beside-a-document-not-held", not_held, 11980),
    ] {
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
        let expected = format!(
            "Invalid schema for tool count: it is too costly to check (more than {bound} \
             subschema applications)"
        );
        if checked.as_ref().err() != Some(&expected) {
            wrong.push(format!("{case}: {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each schema whose references two engines would resolve apart, and why it
/// is invalid: an identifier written where the dialect writes no subschema,
/// in a subschema a reference reaches or one it applies in place; one anchor
/// declared twice in one resource. Python's `_APART`.
#[expect(clippy::too_many_lines, reason = "a table of cases")]
fn apart() -> Vec<(&'static str, Value, String)> {
    let outside = "a reference reaches an identifier outside the subschemas";
    let elsewhere = "https://other.invalid/y";
    let twice = "an anchor is declared twice in one resource ('x')";
    vec![
        (
            "an-identifier-under-an-unknown-keyword",
            json!({
                "x-lib": {"a": {"$id": r("a"), "allOf": [{"$ref": "#/$defs/g"}]}},
                "$defs": {"g": {"allOf": [{"$ref": "#/$defs/g"}]}},
                "properties": {"p": {"$ref": "#/x-lib/a", "unevaluatedProperties": false}},
            }),
            format!("{outside} ('#/x-lib/a')"),
        ),
        (
            "an-identifier-named-from-the-document",
            json!({
                "$id": r("root"),
                "x-lib": {"a": {"$id": "a"}},
                "properties": {"p": {"$ref": format!("{}#/x-lib/a", r("root"))}},
            }),
            format!("{outside} ('https://schemas.invalid/root#/x-lib/a')"),
        ),
        (
            "a-draft-4-id-under-defs",
            json!({
                "$schema": D4,
                "$defs": {"a": {"id": r("a"), "type": "string"}},
                "properties": {"p": {"$ref": "#/$defs/a"}},
            }),
            format!("{outside} ('#/$defs/a')"),
        ),
        (
            "an-identifier-applied-in-place-under-an-unknown-keyword",
            json!({
                "$defs": {"q": {"type": "string"}},
                "x-lib": {"a": {"allOf": [{"$id": r("y"), "properties": {"p": {"$ref": "z"}}}]}},
                "$ref": "#/x-lib/a",
            }),
            format!("{outside} ('#/x-lib/a')"),
        ),
        // The engines that crawl Draft 4's $defs, if, then and else, or
        // 2019-09's dependencies, hold the identifier there; the others do
        // not.
        (
            "a-draft-4-id-applied-in-place-under-defs",
            json!({
                "$schema": D4,
                "id": r("root"),
                "definitions": {"z": {"id": r("z"), "type": "string"}},
                "$defs": {
                    "a": {"allOf": [{"id": elsewhere, "properties": {"p": {"$ref": "z"}}}]},
                },
                "allOf": [{"$ref": "#/$defs/a"}],
            }),
            format!("{outside} ('#/$defs/a')"),
        ),
        (
            "a-draft-4-id-under-if",
            json!({
                "$schema": D4,
                "if": {"id": elsewhere, "properties": {"p": {"$ref": "z"}}},
                "allOf": [{"$ref": "#/if"}],
            }),
            format!("{outside} ('#/if')"),
        ),
        (
            "a-2019-09-id-applied-in-place-under-dependencies",
            json!({
                "$schema": D2019,
                "$id": r("root"),
                "$defs": {"z": {"$id": r("z"), "type": "string"}},
                "dependencies": {"a": {"allOf": [{"$id": elsewhere, "$ref": "z"}]}},
                "allOf": [{"$ref": "#/dependencies/a"}],
            }),
            format!("{outside} ('#/dependencies/a')"),
        ),
        // A 2019-09 $recursiveRef reaches its resource's root too, which
        // the engines apply in its place.
        (
            "an-identifier-reached-through-a-recursive-reference-s-root",
            json!({
                "$schema": D2019,
                "$defs": {"r": {
                    "$id": r("r"),
                    "properties": {"q": {"$ref": "#/x-k"}},
                    "x-k": {"$id": r("k")},
                    "$defs": {"x": {"type": "object"}, "s": {"$recursiveRef": "#/$defs/x"}},
                }},
                "properties": {"p": {"$ref": format!("{}#/$defs/s", r("r"))}},
            }),
            format!("{outside} ('#/x-k')"),
        ),
        (
            "an-anchor-twice",
            json!({
                "$id": r("root"),
                "$defs": {
                    "a": {"$anchor": "x", "allOf": [{"$ref": "#/$defs/a"}]},
                    "b": {"$anchor": "x"},
                },
                "properties": {"p": {"$ref": "#x", "unevaluatedProperties": false}},
            }),
            twice.to_owned(),
        ),
        (
            "an-anchor-and-a-dynamic-anchor",
            json!({"$defs": {"a": {"$anchor": "x"}, "b": {"$dynamicAnchor": "x"}}}),
            twice.to_owned(),
        ),
        (
            "a-draft-7-fragment-id-twice",
            json!({"$schema": D7, "definitions": {"a": {"$id": "#x"}, "b": {"$id": "#x"}}}),
            twice.to_owned(),
        ),
        (
            "a-draft-4-fragment-id-twice",
            json!({"$schema": D4, "definitions": {"a": {"id": "#x"}, "b": {"id": "#x"}}}),
            twice.to_owned(),
        ),
    ]
}

#[test]
fn a_schema_two_engines_would_resolve_apart_is_invalid() {
    let mut wrong = Vec::new();
    for (name, schema, invalid) in apart() {
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
        let expected = Err(format!("Invalid schema for tool count: {invalid}"));
        if checked != expected {
            wrong.push(format!("{name}: {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Each schema both engines resolve alike. Python's `_ALIKE`, and a row
/// where only the engine's crawl reads a subschema.
fn alike() -> Vec<(&'static str, Value)> {
    vec![
        (
            "an-identifier-where-the-dialect-writes-subschemas",
            json!({
                "$defs": {"a": {"$id": r("a"), "type": "string"}},
                "properties": {"p": {"$ref": "#/$defs/a"}},
            }),
        ),
        // Below an identifier outside the subschemas, one without: resolved
        // where the reference is written, as both engines do.
        (
            "an-identifier-in-data-on-the-way",
            json!({
                "$defs": {"d": {"const": {"$id": r("c"), "k": {"type": "string"}}}},
                "properties": {"p": {"$ref": "#/$defs/d/const/k"}},
            }),
        ),
        (
            "no-identifier-under-an-unknown-keyword",
            json!({
                "x-lib": {"a": {"type": "string"}},
                "properties": {"p": {"$ref": "#/x-lib/a"}},
            }),
        ),
        (
            "an-identifier-outside-no-reference-reaches",
            json!({"x-lib": {"a": {"$id": r("a")}}}),
        ),
        (
            "one-name-in-two-resources",
            json!({
                "$defs": {
                    "a": {"$id": r("a"), "$anchor": "x"},
                    "b": {"$id": r("b"), "$anchor": "x"},
                },
            }),
        ),
        (
            "an-anchor-and-a-dynamic-anchor-on-one-subschema",
            json!({"$defs": {"a": {"$anchor": "x", "$dynamicAnchor": "x"}}}),
        ),
        // Applied in place where only the engine's crawl reads a subschema,
        // writing no identifier: `z` resolves from the root, as in Python.
        (
            "no-id-applied-in-place-under-draft-4-defs",
            json!({
                "$schema": D4,
                "id": "http://x.invalid/root",
                "definitions": {"z": {"id": "http://x.invalid/z", "type": "string"}},
                "$defs": {"a": {"allOf": [{"properties": {"p": {"$ref": "z"}}}]}},
                "allOf": [{"$ref": "#/$defs/a"}],
            }),
        ),
    ]
}

/// Each schema whose subschemas `a` and `b` declare the anchor `n`, and
/// whether Python's reading finds them in one resource: a resource is at
/// the URI `urljoin` gives its identifier, nothing normalized, from the
/// root's identifier or from no URI.
fn grouped() -> Vec<(&'static str, Value, bool)> {
    let pair = |a: &str, b: &str| json!({"$defs": {"a": {"$id": a, "$anchor": "n"}, "b": {"$id": b, "$anchor": "n"}}});
    let from_root =
        |a: &str, b: &str| with(&json!({"$id": "https://e.com/s/root.json"}), &pair(a, b));
    vec![
        ("a-dot-segment-from-no-base", pair("./x", "x"), false),
        (
            "a-dot-segment-from-the-root-s-id",
            from_root("./x", "x"),
            true,
        ),
        (
            "dot-segments-in-an-absolute-id",
            pair("http://e.com/a/../x", "http://e.com/x"),
            false,
        ),
        ("dot-segments-in-a-relative-id", pair("a/../x", "x"), false),
        (
            "a-dot-segment-back-to-the-root",
            json!({"$id": "root", "$anchor": "n", "$defs": {"a": {"$id": "../root", "$anchor": "n"}}}),
            true,
        ),
        (
            "an-empty-fragment",
            pair("http://e.com/x#", "http://e.com/x"),
            true,
        ),
        (
            "a-scheme-and-host-in-capitals",
            pair("HTTP://E.com/x", "http://e.com/x"),
            false,
        ),
        (
            "a-percent-encoded-tilde",
            pair("http://e.com/%7Ex", "http://e.com/~x"),
            false,
        ),
        ("one-relative-id-twice", pair("x", "x"), true),
        (
            "a-relative-id-and-the-default-base",
            pair("x", "json-schema:///x"),
            false,
        ),
        (
            "a-scheme-in-capitals-from-the-root-s-id",
            from_root("HTTPS:x", "https://e.com/s/x"),
            true,
        ),
        (
            "a-urn-and-a-fragment",
            json!({
                "$id": "urn:example:root",
                "$anchor": "n",
                "$defs": {"a": {"$id": "urn:example:root#", "$anchor": "n"}},
            }),
            true,
        ),
    ]
}

#[test]
fn an_anchor_s_resource_is_the_uri_python_joins() {
    let twice = "Invalid schema for tool t: an anchor is declared twice in one resource ('n')";
    let mut wrong = Vec::new();
    for (name, schema, one_resource) in grouped() {
        let checked = Arc::new(OutputSchema::new(schema)).check_now("t", Some(&json!({})));
        let expected = if one_resource {
            Err(twice.to_owned())
        } else {
            Ok(())
        };
        if checked != expected {
            wrong.push(format!("{name}: {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_identifier_python_cannot_join_makes_the_schema_invalid() {
    // Python's urljoin raises: "a reference cannot be read (ValueError)".
    let ids = [
        "http://[x/y",
        "http://[1.2.3.4]/y",
        "http://[::1]x/y",
        "http://a[::1]/y",
        "http://ex\u{2100}ample.com/y",
        "http://e.com\u{ff0f}x/y",
    ];
    let mut wrong = Vec::new();
    for id in ids {
        let schema = json!({"$id": "http://e.com/r", "$defs": {"a": {"$id": id}}});
        let checked = Arc::new(OutputSchema::new(schema)).check_now("t", Some(&json!({})));
        if !checked
            .as_ref()
            .is_err_and(|error| error.starts_with("Invalid schema for tool t: "))
        {
            wrong.push(format!("{id}: {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_schema_both_engines_resolve_alike_is_read() {
    let mut wrong = Vec::new();
    for (name, schema) in alike() {
        let checked = Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({})));
        if checked.is_err() {
            wrong.push(format!("{name}: {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// How a call fails, if it does: as an invalid schema, a reference naming
/// nothing, or an invalid result.
#[derive(Debug, PartialEq)]
enum Outcome {
    Passes,
    Invalid,
    NamesNothing,
    Broken,
}

impl Outcome {
    fn of(checked: Result<(), String>) -> Self {
        match checked {
            Ok(()) => Self::Passes,
            Err(error)
                if error.starts_with("Invalid schema for tool t: a reference names nothing") =>
            {
                Self::NamesNothing
            }
            Err(error) if error.starts_with("Invalid schema for tool t: ") => Self::Invalid,
            Err(_) => Self::Broken,
        }
    }
}

/// Each schema naming, by an identifier or an anchor, an object where
/// referencing-rs crawls a schema and Python's `referencing` does not,
/// and how a call fails with a result reaching the reference and with one
/// that does not, as Python's reading checks them: a document named by its
/// URI alone is not held, an anchor or a pointer into such a document names
/// nothing. Where both crawl, the object is found.
fn named_outside() -> Vec<(&'static str, Value, Outcome, Outcome)> {
    use Outcome::{Broken, Invalid, NamesNothing, Passes};
    let typed = json!({"type": "string"});
    let declaring = |dialect: &str, at: Value, named: &str| {
        let mut schema = with(&json!({"$schema": dialect}), &at);
        schema["properties"] = json!({"p": {"$ref": named}});
        schema
    };
    let id = |keyword: &str, id: &str| with(&typed, &json!({keyword: id}));
    vec![
        (
            "a-draft-4-id-under-defs-by-its-uri",
            declaring(D4, json!({"$defs": {"a": id("id", &r("a"))}}), &r("a")),
            Invalid,
            Passes,
        ),
        (
            "a-draft-4-id-under-defs-by-a-pointer-into-it",
            declaring(
                D4,
                json!({"$defs": {"a": {"id": r("a"), "definitions": {"s": typed}}}}),
                &format!("{}#/definitions/s", r("a")),
            ),
            NamesNothing,
            NamesNothing,
        ),
        (
            "a-draft-4-id-under-defs-by-its-anchor",
            declaring(D4, json!({"$defs": {"a": id("id", "#x")}}), "#x"),
            NamesNothing,
            NamesNothing,
        ),
        (
            "a-draft-4-id-under-if-by-its-anchor",
            declaring(D4, json!({"if": id("id", "#x")}), "#x"),
            NamesNothing,
            NamesNothing,
        ),
        (
            "a-draft-4-id-under-if-by-its-uri",
            declaring(D4, json!({"if": id("id", &r("a"))}), &r("a")),
            Invalid,
            Passes,
        ),
        (
            "a-draft-4-id-under-definitions-by-its-anchor",
            declaring(D4, json!({"definitions": {"a": id("id", "#x")}}), "#x"),
            Broken,
            Passes,
        ),
        (
            "a-draft-4-id-under-definitions-by-its-uri",
            declaring(
                D4,
                json!({"definitions": {"a": id("id", &r("a"))}}),
                &r("a"),
            ),
            Broken,
            Passes,
        ),
        (
            "a-2019-09-id-under-dependencies-by-its-uri",
            declaring(
                D2019,
                json!({"dependencies": {"k": id("$id", &r("a"))}}),
                &r("a"),
            ),
            Invalid,
            Passes,
        ),
        (
            "a-2019-09-anchor-under-dependencies",
            declaring(
                D2019,
                json!({"dependencies": {"k": id("$anchor", "x")}}),
                "#x",
            ),
            NamesNothing,
            NamesNothing,
        ),
    ]
}

#[test]
fn an_identifier_or_an_anchor_declares_only_where_python_crawls() {
    let mut wrong = Vec::new();
    for (name, schema, reaching, unreached) in named_outside() {
        let read = Arc::new(OutputSchema::new(schema));
        let outcomes = (
            Outcome::of(read.check_now("t", Some(&json!({"p": 5})))),
            Outcome::of(read.check_now("t", Some(&json!({})))),
        );
        if outcomes != (reaching, unreached) {
            wrong.push(format!("{name}: {outcomes:?}"));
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
                "$defs": {"t": {"$id": "t", "$dynamicAnchor": "n"}},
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

/// Applies itself, and gathers itself: 2. Python's `_G`.
fn gathering() -> Value {
    json!({"unevaluatedProperties": false})
}

/// Applies itself, 2 and 1, gathers the three and applies 2 again: 9.
/// Python's `_TWO`.
fn two() -> Value {
    json!({"allOf": [gathering(), true], "unevaluatedProperties": false})
}

/// Each schema, and the most one of its gatherings applies again at one
/// value. Python's `_AGAIN`.
fn again() -> Vec<(&'static str, Value, u64)> {
    let g = gathering();
    vec![
        ("no-gathering", json!({"allOf": [{}, {}]}), 0),
        (
            "nothing-gathering-in-its-turn",
            json!({
                "$defs": {"base": {"allOf": [{}, {"allOf": [{}]}]}},
                "oneOf": [{"allOf": [{"$ref": "#/$defs/base"}]}, {"$ref": "#/$defs/base"}],
                "if": {"anyOf": [{}]},
                "unevaluatedProperties": false,
            }),
            0,
        ),
        (
            "each-subschema-of-all-of-any-of-and-one-of",
            json!({"allOf": [g, {}, true], "anyOf": [g], "oneOf": [g], "unevaluatedProperties": false}),
            6,
        ),
        (
            "an-if-not-its-then-nor-else",
            json!({"if": g, "then": g, "else": g, "unevaluatedProperties": false}),
            2,
        ),
        (
            "not-a-dependent-schema",
            json!({"dependentSchemas": {"a": g, "b": g}, "unevaluatedProperties": false}),
            0,
        ),
        (
            "not-a-reference-s-target-but-what-looking-into-it-applies",
            json!({
                "$defs": {"x": {"allOf": [g]}},
                "$ref": "#/$defs/x",
                "unevaluatedProperties": false,
            }),
            2,
        ),
        // The inner allOf's subschema applies itself and 2: 3, then those 2.
        (
            "what-a-subschema-applies-whole-then-again-inside-it",
            json!({"allOf": [{"allOf": [g]}], "unevaluatedItems": false}),
            3 + 2,
        ),
        (
            "a-gathering-applied-whole-then-looked-into",
            json!({"allOf": [two()], "unevaluatedProperties": false}),
            9 + 2,
        ),
        // An object or an array: one of the two keywords gathers at a value.
        (
            "both-keywords-once",
            json!({
                "allOf": [with(&two(), &json!({"unevaluatedItems": false}))],
                "unevaluatedProperties": false,
            }),
            9 + 2,
        ),
        (
            "two-gatherings-at-two-values-apart",
            json!({"properties": {"a": two(), "b": two()}}),
            2,
        ),
        // #n resolves to o, or lands on t: 1 + 7 applied, then 6 again
        // inside it.
        (
            "a-dynamic-ref-its-costliest-landing",
            json!({
                "$defs": {
                    "o": {"$id": "https://schemas.invalid/o", "$dynamicAnchor": "n"},
                    "t": {
                        "$id": "https://schemas.invalid/t",
                        "$dynamicAnchor": "n",
                        "allOf": [g, g, g],
                    },
                },
                "allOf": [{"$dynamicRef": "https://schemas.invalid/o#n"}],
                "unevaluatedProperties": false,
            }),
            8 + 6,
        ),
        // t gathers, o applies more: 1 + 4.
        (
            "a-dynamic-ref-one-of-whose-landings-gathers",
            json!({
                "$defs": {
                    "o": {
                        "$id": "https://schemas.invalid/o",
                        "$dynamicAnchor": "n",
                        "allOf": [{}, {}, {}],
                    },
                    "t": {
                        "$id": "https://schemas.invalid/t",
                        "$dynamicAnchor": "n",
                        "unevaluatedProperties": false,
                    },
                },
                "allOf": [{"$dynamicRef": "https://schemas.invalid/o#n"}],
                "unevaluatedProperties": false,
            }),
            5,
        ),
    ]
}

#[test]
fn a_gathering_counts_what_it_applies_again() {
    for (name, schema, again) in again() {
        assert_eq!(counted_again(draft(&schema), &schema), again, "{name}");
    }
}

/// `number` levels above a record, each gathering, reaching the one below
/// `through` a keyword. Python's `_levels`.
fn levels(number: usize, through: impl Fn(Value) -> Value) -> Value {
    let gathering = json!({"unevaluatedProperties": false});
    let mut defs = json!({"l0": {"properties": {"id": {"type": "integer"}}}});
    for level in 1..=number {
        let below = json!({"$ref": format!("#/$defs/l{}", level - 1)});
        defs[format!("l{level}")] = with(&through(below), &gathering);
    }
    json!({"$defs": defs, "$ref": format!("#/$defs/l{number}")})
}

/// How a level reaches the one below: the subschema it writes.
type Through = fn(Value) -> Value;

#[test]
fn nested_gatherings_fail_every_call_past_what_they_apply_again() {
    // Each level multiplies a check by about 2.6, in both engines: 6 levels
    // are checked, and 7 are refused as they are read.
    let through: [(&str, Through); 4] = [
        ("allOf", |below| json!({"allOf": [below]})),
        (
            "anyOf",
            |below| json!({"anyOf": [below, {"type": "string"}]}),
        ),
        (
            "oneOf",
            |below| json!({"oneOf": [below, {"type": "string"}]}),
        ),
        ("if", |below| json!({"if": below})),
    ];
    let checked =
        |schema| Arc::new(OutputSchema::new(schema)).check_now("count", Some(&json!({"id": 1})));
    for (name, through) in through {
        assert_eq!(checked(levels(6, through)), Ok(()), "{name}");
        let refused = checked(levels(7, through)).unwrap_err();
        assert!(
            refused.starts_with("Invalid schema for tool count: it is too costly to check"),
            "{name}: {refused}"
        );
    }
}

/// Levels each naming the next by a `$ref`, and the root by a
/// `$recursiveRef`: the root holds them as definitions, and applies them
/// only to a member, so that no reference leads back to itself at one place
/// of a result. Wrapped as a cycle's, each level's would multiply a check
/// by about 4.8.
#[test]
fn a_definition_is_no_step_of_a_cycle() {
    let mut defs = json!({"l12": {"type": "object"}});
    for level in 0..12 {
        defs[format!("l{level}")] = json!({
            "$ref": format!("#/$defs/l{}", level + 1),
            "$recursiveRef": "#",
            "unevaluatedProperties": false,
        });
    }
    let schema = json!({
        "$schema": D2019,
        "$defs": defs,
        "properties": {"p": {"$ref": "#/$defs/l0"}},
    });
    let check =
        |content| Arc::new(OutputSchema::new(schema.clone())).check_now("count", Some(&content));
    assert_eq!(check(json!({"p": {}})), Ok(()));
    assert!(check(json!({"p": {"p": 1}})).is_err());
}

/// A dependent schema is applied whatever its name, where a reference also
/// reaches the object holding it as a subschema, which writes a definition,
/// or the schema of its items, under that name: the cycle through it fails
/// the result whose check goes round it, as any.
#[test]
fn a_dependent_schema_named_as_a_keyword_is_a_step_of_a_cycle() {
    let named = ["$defs", "definitions", "contentSchema", "items", "other"];
    for (dialect, keyword) in [(D2020, "dependentSchemas"), (D7, "dependencies")] {
        for name in named {
            let schema = json!({
                "$schema": dialect,
                keyword: {name: {"$ref": "#"}},
                "properties": {"x": {"$ref": format!("#/{keyword}")}},
            });
            let check = |content| {
                Arc::new(OutputSchema::new(schema.clone())).check_now("count", Some(&content))
            };
            assert_eq!(check(json!({})), Ok(()), "{keyword} {name}");
            assert!(check(json!({name: 1})).is_err(), "{keyword} {name}");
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
pub(super) fn compiles(schema: &Value) -> (u64, u64, std::time::Duration) {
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
