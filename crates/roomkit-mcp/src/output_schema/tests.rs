use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Waker};

use serde_json::{Map, Value, json};

use super::OutputSchema;
use super::plan::Plan;

const D4: &str = "http://json-schema.org/draft-04/schema#";
const D6: &str = "http://json-schema.org/draft-06/schema#";
const D7: &str = "http://json-schema.org/draft-07/schema#";
const D2019: &str = "https://json-schema.org/draft/2019-09/schema";
const D2020: &str = "https://json-schema.org/draft/2020-12/schema";
const INVALID: &str = "Invalid schema for tool count: ";
const BROKEN: &str = "Invalid structured content returned by tool count: ";
const ROUND: &str = "Invalid schema for tool count: a cycle of references comes back to the same place of the result";

/// `schema` as a listing keeps it.
fn read(schema: Value) -> Arc<OutputSchema> {
    Arc::new(OutputSchema::new(schema))
}

/// The object schema whose `n` is a required integer.
fn n() -> Map<String, Value> {
    json!({"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]})
        .as_object()
        .unwrap()
        .clone()
}

/// `schema` with the members of [`n`] added.
fn with_n(schema: &Value) -> Value {
    let mut schema = schema.as_object().unwrap().clone();
    schema.extend(n());
    Value::Object(schema)
}

fn absent() -> Value {
    json!({"$ref": "#/$defs/absent"})
}

/// A schema whose `n` reaches an integer through `length` references.
fn chain(length: usize) -> Value {
    let mut defs: Map<String, Value> = (0..length)
        .map(|i| {
            (
                format!("d{i}"),
                json!({"$ref": format!("#/$defs/d{}", i + 1)}),
            )
        })
        .collect();
    defs.insert(format!("d{length}"), json!({"type": "integer"}));
    json!({"$defs": defs, "properties": {"n": {"$ref": "#/$defs/d0"}}})
}

/// Each output schema, the result checked against it, and the outcome:
/// `None` for a success, else the start of the call's error (RK-21.2-062).
/// Python's `_READINGS` (`tests/test_mcp_listing.py`), case for case.
#[expect(clippy::too_many_lines, reason = "a table of cases")]
fn readings() -> Vec<(&'static str, Value, Value, Option<&'static str>)> {
    vec![
        (
            "draft-4",
            with_n(&json!({"$schema": "http://json-schema.org/draft-04/schema#"})),
            json!({"n": 1}),
            None,
        ),
        (
            "draft-3",
            json!({"$schema": "http://json-schema.org/draft-03/schema#", "type": "object"}),
            json!({"n": 1}),
            Some("Invalid schema for tool count: JSON Schema Draft 3 is not read"),
        ),
        (
            "draft-3-meta-schema-unreached",
            json!({"properties": {"n": {"$ref": "http://json-schema.org/draft-03/schema#"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "unknown-dialect-as-2020-12",
            with_n(&json!({"$schema": "https://schemas.invalid/unknown"})),
            json!({}),
            Some(BROKEN),
        ),
        // Read as 2020-12, prefixItems applies: a Draft 7 reading would pass.
        (
            "dialect-uri-not-exact",
            json!({
                "$schema": format!("{D7}#"),
                "properties": {"p": {"prefixItems": [{"type": "integer"}]}},
            }),
            json!({"p": ["x"]}),
            Some(BROKEN),
        ),
        (
            "local-pointer-unreached",
            json!({"properties": {"n": absent()}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "local-anchor-unreached",
            json!({"properties": {"n": {"$ref": "#absent"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "dynamic-ref-unreached",
            json!({"properties": {"n": {"$dynamicRef": "#/$defs/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "remote-pointer-unreached",
            json!({"properties": {"n": {"$ref": "https://schemas.invalid/a#/$defs/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "definition-a-reference-reaches",
            json!({"$defs": {"x": absent()}, "properties": {"n": {"$ref": "#/$defs/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "embedded-document-a-reference-reaches",
            json!({
                "$defs": {"e": {"$id": "inner", "properties": {"x": {"$ref": "#/nope"}}}},
                "properties": {"n": {"$ref": "inner"}},
            }),
            json!({}),
            Some(INVALID),
        ),
        (
            "draft-7-schema-dependency-after-a-list",
            json!({"$schema": D7, "dependencies": {"a": ["b"], "c": {"$ref": "#/definitions/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "draft-7-mixed-dependencies",
            with_n(&json!({"$schema": D7, "dependencies": {"a": {"required": ["n"]}, "b": ["n"]}})),
            json!({"a": 1, "n": 1}),
            None,
        ),
        (
            "no-uri-reference-in-an-unused-definition",
            json!({"$defs": {"u": {"$ref": "http://[::1"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "malformed-schema",
            json!({"properties": [], "allOf": 5}),
            json!({}),
            Some(INVALID),
        ),
        // A whole document not held is read only where a result reaches it.
        (
            "remote-document-unreached",
            json!({"properties": {"n": {"$ref": "https://x.invalid/a"}}}),
            json!({}),
            None,
        ),
        (
            "remote-document-empty-fragment",
            json!({"properties": {"n": {"$ref": "https://x.invalid/a#"}}}),
            json!({}),
            None,
        ),
        (
            "draft-3-meta-schema-in-an-unused-definition",
            json!({"$defs": {"u": {"$ref": "http://json-schema.org/draft-03/schema#/properties"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "draft-3-named-in-a-subschema",
            json!({"properties": {"n": {"$schema": "http://json-schema.org/draft-03/schema#"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "anchor-kept",
            json!({
                "$defs": {"i": {"$anchor": "i", "type": "integer"}},
                "properties": {"n": {"$ref": "#i"}},
            }),
            json!({"n": 1}),
            None,
        ),
        (
            "anchor-broken",
            json!({
                "$defs": {"i": {"$anchor": "i", "type": "integer"}},
                "properties": {"n": {"$ref": "#i"}},
            }),
            json!({"n": "x"}),
            Some(BROKEN),
        ),
        (
            "dependencies-no-keyword-in-2020-12",
            json!({"dependencies": {"a": ["b"]}}),
            json!({"a": 1}),
            None,
        ),
        (
            "pointer-into-an-array-by-name",
            json!({"allOf": [{"type": "object"}], "properties": {"n": {"$ref": "#/allOf/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        ("long-chain-unreached", chain(1500), json!({}), None),
        (
            "dynamic-ref-not-read-before-2020-12",
            json!({"$schema": D7, "properties": {"n": {"$dynamicRef": "#/nope"}}}),
            json!({}),
            None,
        ),
        (
            "recursive-ref-read-in-2019-09",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "properties": {"n": {"$recursiveRef": "#/nope"}},
            }),
            json!({}),
            Some(INVALID),
        ),
        // Where the dialect applies no subschema to a result.
        (
            "unused-definition-and-annotation",
            json!({"$defs": {"x": absent()}, "examples": [{"$ref": "#/nowhere"}]}),
            json!({}),
            None,
        ),
        (
            "then-without-if",
            json!({"then": absent()}),
            json!({}),
            None,
        ),
        (
            "content-schema",
            json!({"properties": {"n": {"contentSchema": absent()}}}),
            json!({}),
            None,
        ),
        (
            "draft-7-siblings-of-a-ref",
            json!({
                "$schema": D7,
                "definitions": {"i": {"type": "integer"}},
                "properties": {"n": {"$ref": "#/definitions/i", "items": absent()}},
            }),
            json!({}),
            None,
        ),
        // A $ref naming a $dynamicAnchor resolves where it is written,
        // whatever resource of the dynamic scope declares the name too
        // (RMK-2598).
        (
            "a-ref-to-a-dynamic-anchor-its-referrer-declares-too",
            ref_to_a_dynamic_anchor(true, false, None),
            json!({"p": 5}),
            Some(BROKEN),
        ),
        (
            "a-ref-to-a-dynamic-anchor-the-outer-root-declares-too",
            ref_to_a_dynamic_anchor(false, true, None),
            json!({"p": "x"}),
            None,
        ),
        (
            "a-gathering-through-a-ref-to-a-dynamic-anchor",
            ref_to_a_dynamic_anchor(false, true, Some("b")),
            json!({"p": {"b": 1}}),
            None,
        ),
        (
            "a-ref-to-a-dynamic-anchor-under-a-2019-09-root",
            older_root(ref_to_a_dynamic_anchor(true, false, None)),
            json!({"p": 5}),
            Some(BROKEN),
        ),
        (
            "a-ref-to-a-dynamic-anchor-in-a-urn-resource",
            json!({
                "$id": "urn:example:root",
                "$dynamicAnchor": "n",
                "not": {"type": "string"},
                "$defs": {"c": {
                    "$id": "urn:example:c",
                    "$defs": {"na": {"$dynamicAnchor": "n", "type": "string"}},
                    "properties": {"q": {"$ref": "#n"}},
                }},
                "properties": {"p": {"$ref": "urn:example:c"}},
            }),
            json!({"p": {"q": "x"}}),
            None,
        ),
    ]
}

/// `schema` written in 2019-09, the resources it defines in 2020-12: the
/// `older_root` of Python's `_ref_to_a_dynamic_anchor`.
fn older_root(mut schema: Value) -> Value {
    schema["$schema"] = json!("https://json-schema.org/draft/2019-09/schema");
    if let Some(defs) = schema["$defs"].as_object_mut() {
        for resource in defs.values_mut() {
            resource["$schema"] = json!("https://json-schema.org/draft/2020-12/schema");
        }
    }
    schema
}

/// A schema whose `p` references c's `n`, a `$dynamicAnchor` on a subschema
/// typing a string, or gathering what it evaluates where it evaluates the
/// member `named`: through b, which declares `n` too, or directly; the root
/// declaring `n` too where asked. Python's `_ref_to_a_dynamic_anchor`.
fn ref_to_a_dynamic_anchor(b: bool, root: bool, named: Option<&str>) -> Value {
    let uri = "https://schemas.invalid/";
    let mut na = json!({"$dynamicAnchor": "n", "type": "string"});
    let mut p = json!({"$ref": format!("{uri}c#n")});
    if let Some(named) = named {
        na = json!({"$dynamicAnchor": "n", "properties": {named: true}});
        p["unevaluatedProperties"] = json!(false);
    }
    let mut defs = json!({"c": {"$id": format!("{uri}c"), "$defs": {"na": na}}});
    if b {
        let mut referrer =
            json!({"$id": format!("{uri}b"), "$defs": {"na": {"$dynamicAnchor": "n"}}});
        if let (Some(referrer), Some(p)) = (referrer.as_object_mut(), p.as_object()) {
            referrer.extend(p.clone());
        }
        defs["b"] = referrer;
        p = json!({"$ref": format!("{uri}b")});
    }
    let mut schema = json!({"$id": format!("{uri}root"), "$defs": defs, "properties": {"p": p}});
    if root {
        schema["$dynamicAnchor"] = json!("n");
        schema["type"] = json!("object");
    }
    schema
}

/// The words of a pattern past the engine's limits, before the pattern.
const PAST_THE_LIMITS: &str =
    "Invalid schema for tool count: a pattern is past what the engine compiles ('";

/// The cases the review of the reference implementation's rule replayed
/// (2026-12-01), which its `_READINGS` leaves out, and the measured cases
/// the scenarios do not hold (tasks lot7-evidence).
#[expect(clippy::too_many_lines, reason = "a table of cases")]
fn review_cases() -> Vec<(&'static str, Value, Value, Option<&'static str>)> {
    vec![
        // A pattern a reference reaches outside the subschemas, read with
        // the schema, no result reaching it (RMK-2327): Python's
        // test_a_pattern_a_reference_reaches_is_read_with_the_schema.
        (
            "a-pattern-no-string-a-reference-reaches",
            json!({"properties": {"n": {"$ref": "#/x-n"}}, "x-n": {"pattern": 5}}),
            json!({}),
            Some("Invalid schema for tool count: a pattern is no string (int)"),
        ),
        (
            "an-unbalanced-bracket-a-reference-reaches",
            json!({"properties": {"n": {"$ref": "#/x-n"}}, "x-n": {"pattern": "["}}),
            json!({}),
            Some(
                "Invalid schema for tool count: a pattern is no ECMA-262 regular expression ('[')",
            ),
        ),
        // What the reference implementation applies, which a pattern is
        // read in (RMK-2327): where a dynamic reference lands, not an
        // additionalItems beside no array of items.
        (
            "a-pattern-where-a-dynamic-reference-lands",
            json!({
                "$id": "https://e.invalid/root",
                "$ref": "list",
                "$defs": {
                    "strict": {"$dynamicAnchor": "item", "pattern": "\\-"},
                    "list": {
                        "$id": "list",
                        "items": {"$dynamicRef": "#item"},
                        "$defs": {"item": {"$dynamicAnchor": "item"}},
                    },
                },
            }),
            json!([]),
            Some(
                "Invalid schema for tool count: a pattern is no ECMA-262 regular expression ('\\\\-')",
            ),
        ),
        (
            "a-pattern-under-additional-items-beside-no-array",
            json!({"$schema": D2019, "additionalItems": {"pattern": "\\-"}}),
            json!([]),
            None,
        ),
        (
            "a-reference-under-additional-items-beside-no-array",
            json!({"$schema": D2019, "additionalItems": {"$ref": "#/x"}, "x": 5}),
            json!([]),
            None,
        ),
        // A pattern past the engine's limits (RMK-2327): 80,000 alternatives
        // overflowed the stack and ended the process, 5,000 groups nested
        // around named groups took a minute to be refused, 64 KiB of
        // property escapes held 78 MB: Python's
        // test_a_pattern_past_the_engine_s_limits_invalidates_the_schema.
        (
            "alternatives-overflowing-the-stack",
            json!({"properties": {"s": {"pattern": (["ab"; 80_000].join("|"))}}}),
            json!({}),
            Some(PAST_THE_LIMITS),
        ),
        (
            "nested-named-groups-taking-a-minute",
            json!({"properties": {"s": {"pattern": format!(
                "{}{}{}",
                "(".repeat(5_000),
                "(?<a>x)|".repeat(5_000),
                ")".repeat(5_000)
            )}}}),
            json!({}),
            Some(PAST_THE_LIMITS),
        ),
        (
            "properties-taking-78-mb",
            json!({"properties": {"s": {"pattern": "\\p{L}".repeat(13_107)}}}),
            json!({}),
            Some(PAST_THE_LIMITS),
        ),
        // 33 groups nested, which the engine compiles (it refuses 64).
        (
            "groups-nested-past-the-limit",
            json!({"properties": {"s": {"pattern": format!("{}x{}", "(".repeat(33), ")".repeat(33))}}}),
            json!({}),
            Some(PAST_THE_LIMITS),
        ),
        // 32 groups nested, 256 | between alternatives, 64 property
        // escapes: Python's test_a_pattern_at_the_engine_s_limits_is_read.
        (
            "a-pattern-at-the-engine-s-limits",
            json!({"properties": {"s": {"pattern": format!(
                "{}(?:{}{}){}",
                "(".repeat(31),
                "\\p{L}|".repeat(64),
                ["a"; 193].join("|"),
                ")".repeat(31)
            )}}}),
            json!({"s": "é"}),
            None,
        ),
        (
            "draft-7-schema-dependency-applied",
            json!({
                "$schema": D7,
                "properties": {"n": {"type": "integer"}},
                "dependencies": {"a": {"required": ["n"]}, "b": ["n"]},
            }),
            json!({"a": 1}),
            Some(BROKEN),
        ),
        ("id-no-string", json!({"$id": 5}), json!({}), Some(INVALID)),
        (
            "nested-id-no-string",
            json!({"properties": {"n": {"$id": 5}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "tuple-items-in-2020-12",
            json!({"properties": {"p": {"items": [{"type": "integer"}]}}}),
            json!({"p": [1]}),
            Some(INVALID),
        ),
        (
            "no-uri-reference-unreached",
            json!({"properties": {"n": {"$ref": "http://[::1#/x"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "no-uri-dynamic-reference-in-an-unused-definition",
            json!({"$defs": {"u": {"$dynamicRef": "http://[::1"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "reference-with-a-space",
            json!({"properties": {"n": {"$ref": "a b"}}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "draft-3-meta-schema-reached",
            json!({"properties": {"n": {"$ref": "http://json-schema.org/draft-03/schema#"}}}),
            json!({"n": {}}),
            Some(INVALID),
        ),
        ("type-7", json!({"type": 7}), json!({"n": 1}), Some(INVALID)),
        (
            "root-document-not-held",
            json!({"$ref": "https://schemas.invalid/missing"}),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "document-not-held-under-not",
            json!({"properties": {"n": {"not": {"$ref": "https://schemas.invalid/missing"}}}}),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "document-not-held-first-of-any-of",
            json!({"properties": {"n": {"anyOf": [
                {"$ref": "https://schemas.invalid/missing"},
                {"type": "integer"},
            ]}}}),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "document-not-held-after-a-kept-any-of",
            json!({"properties": {"n": {"anyOf": [
                {"type": "integer"},
                {"$ref": "https://schemas.invalid/missing"},
            ]}}}),
            json!({"n": 1}),
            None,
        ),
        (
            "document-not-held-as-if",
            json!({"if": {"$ref": "https://schemas.invalid/missing"}, "then": {"required": ["n"]}}),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "document-not-held-in-an-unused-definition",
            json!({
                "$defs": {"x": {"$ref": "https://schemas.invalid/missing"}},
                "properties": {"n": {"type": "integer"}},
            }),
            json!({"n": 1}),
            None,
        ),
        (
            "unknown-dialect-in-an-embedded-resource",
            json!({"properties": {"n": {
                "$id": "https://roomkit.invalid/n.json",
                "$schema": "https://schemas.invalid/unknown",
                "type": "integer",
            }}}),
            json!({"n": 1}),
            None,
        ),
        (
            "draft-7-format-not-checked",
            json!({"$schema": D7, "properties": {"e": {"type": "string", "format": "email"}}}),
            json!({"e": "not an email"}),
            None,
        ),
        (
            "draft-7-content-media-type-annotation",
            json!({"$schema": D7, "properties": {"n": {"contentMediaType": "application/json"}}}),
            json!({"n": "not json"}),
            None,
        ),
        (
            "draft-7-content-encoding-annotation",
            json!({"$schema": D7, "properties": {"n": {"contentEncoding": "base64"}}}),
            json!({"n": "!!!"}),
            None,
        ),
        (
            "draft-7-if-alone-reference-names-nothing",
            json!({"$schema": D7, "if": {"$ref": "#/definitions/absent"}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "if-alone-document-not-held-reached",
            json!({"if": {"$ref": "https://schemas.invalid/missing"}}),
            json!({}),
            Some(INVALID),
        ),
        (
            "if-alone-annotates-for-unevaluated",
            json!({"if": {"properties": {"x": true}}, "unevaluatedProperties": false}),
            json!({"x": 1}),
            None,
        ),
        (
            "recursive-ref-in-an-unused-definition",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$defs": {"x": {"$recursiveRef": "#/nope"}},
            }),
            json!({}),
            None,
        ),
        // A reference reaches a target where the dialect writes no
        // subschema: the target is read all the same (RK-21.2-062).
        (
            "draft-7-if-alone-in-a-definition-a-reference-reaches",
            json!({
                "$schema": D7,
                "$defs": {"x": {"if": {"$ref": "#/nope"}}},
                "properties": {"n": {"$ref": "#/$defs/x"}},
            }),
            json!({}),
            Some(INVALID),
        ),
        (
            "draft-7-if-alone-reaching-a-document-not-held-through-a-reference",
            json!({
                "$schema": D7,
                "$defs": {"x": {"if": {"$ref": "https://schemas.invalid/missing"}}},
                "properties": {"n": {"$ref": "#/$defs/x"}},
            }),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "if-alone-under-an-unknown-keyword-a-reference-reaches",
            json!({
                "x-ext": {"x": {"if": {"$ref": "https://schemas.invalid/missing"}}},
                "properties": {"n": {"$ref": "#/x-ext/x"}},
            }),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "recursive-ref-under-an-unknown-keyword-a-reference-reaches",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "x-ext": {"x": {"$recursiveRef": "#/nope"}},
                "properties": {"n": {"$ref": "#/x-ext/x"}},
            }),
            json!({}),
            Some(INVALID),
        ),
        // A `$dynamicRef` naming a whole document not held fails only the
        // result that reaches it.
        (
            "dynamic-ref-to-a-document-not-held-unreached",
            json!({"properties": {"n": {"$dynamicRef": "https://x.invalid/a"}}}),
            json!({}),
            None,
        ),
        (
            "dynamic-ref-to-a-document-not-held-reached",
            json!({"properties": {"n": {"$dynamicRef": "https://x.invalid/a"}}}),
            json!({"n": 1}),
            Some(INVALID),
        ),
        (
            "remote-pointer-named-whole",
            json!({"properties": {"n": {"$ref": "https://schemas.invalid/a#/$defs/x"}}}),
            json!({}),
            Some(
                "Invalid schema for tool count: a reference names nothing \
                 ('https://schemas.invalid/a#/$defs/x')",
            ),
        ),
        // A cycle of references at one place of the result fails only a
        // result whose check goes round it (HITL 8a097c2f, B).
        (
            "a-root-referencing-itself",
            json!({"$ref": "#"}),
            json!({"n": 1}),
            Some(ROUND),
        ),
        (
            "cycle-kept-out-by-its-condition",
            json!({
                "$defs": {"a": {"if": {"type": "string"}, "then": {"$ref": "#/$defs/a"}}},
                "properties": {"x": {"$ref": "#/$defs/a"}},
            }),
            json!({"x": 1}),
            None,
        ),
        (
            "cycle-let-in-by-its-condition",
            json!({
                "$defs": {"a": {"if": {"type": "string"}, "then": {"$ref": "#/$defs/a"}}},
                "properties": {"x": {"$ref": "#/$defs/a"}},
            }),
            json!({"x": "s"}),
            Some(ROUND),
        ),
        (
            "cycle-after-a-kept-any-of",
            json!({
                "$defs": {"a": {"anyOf": [true, {"$ref": "#/$defs/a"}]}},
                "properties": {"x": {"$ref": "#/$defs/a"}},
            }),
            json!({"x": 1}),
            None,
        ),
        (
            "cycle-before-a-kept-any-of",
            json!({
                "$defs": {"a": {"anyOf": [{"$ref": "#/$defs/a"}, true]}},
                "properties": {"x": {"$ref": "#/$defs/a"}},
            }),
            json!({"x": 1}),
            Some(ROUND),
        ),
        (
            "draft-7-cycle-of-a-reference-alone",
            json!({
                "$schema": D7,
                "definitions": {"a": {"$ref": "#/definitions/a"}},
                "properties": {"x": {"$ref": "#/definitions/a"}},
            }),
            json!({"x": 1}),
            Some(ROUND),
        ),
        (
            "list-stepping-into-the-result",
            json!({
                "$defs": {"n": {"type": "object", "properties": {"next": {"$ref": "#/$defs/n"}}}},
                "$ref": "#/$defs/n",
            }),
            (0..60).fold(json!({}), |next, _| json!({ "next": next })),
            None,
        ),
        (
            "keyword-of-the-placeholder-written-by-the-schema",
            json!({"properties": {"n": {"x-roomkit-unresolvable": ["0", "https://a.invalid/"]}}}),
            json!({"n": 1}),
            None,
        ),
        (
            "dynamic-reference-landing-on-the-root-s-anchor",
            landing(true, true, false),
            json!({"x": 1}),
            None,
        ),
        (
            "dynamic-reference-landing-on-the-root-s-anchor-checked",
            landing(true, true, true),
            json!({"x": 1}),
            Some(BROKEN),
        ),
        (
            "recursive-reference-landing-on-the-root-s-anchor",
            landing(false, true, false),
            json!({"x": 1}),
            None,
        ),
        (
            "dynamic-reference-under-a-root-without-id-goes-round",
            landing(true, false, false),
            json!({"x": 1}),
            Some(ROUND),
        ),
        (
            "dynamic-reference-under-a-root-without-id-not-applied",
            landing(true, false, false),
            json!({"y": 1}),
            None,
        ),
        (
            "recursive-reference-under-a-root-without-id-goes-round",
            landing(false, false, false),
            json!({"x": 1}),
            Some(ROUND),
        ),
        (
            "dynamic-reference-without-an-outer-anchor-goes-round",
            json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "properties": {"x": {"$ref": "#/$defs/m"}},
                "$defs": {
                    "m": {"allOf": [{"$ref": "#/$defs/t"}]},
                    "t": {
                        "$id": "https://h.invalid/t",
                        "$dynamicAnchor": "n",
                        "allOf": [{"$dynamicRef": "#n"}],
                    },
                },
            }),
            json!({"x": 1}),
            Some(ROUND),
        ),
        (
            "recursive-anchor-no-boolean-at-a-root-without-id",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$recursiveAnchor": "yes",
                "type": "object",
            }),
            json!({}),
            Some(INVALID),
        ),
        (
            "dynamic-anchor-beside-an-anchor-at-a-root-without-id",
            unnamed_root(json!({"$anchor": "a", "$dynamicAnchor": "n"})),
            json!({"x": [1]}),
            None,
        ),
        (
            "dynamic-anchor-beside-an-anchor-named-by-a-reference",
            unnamed_root(json!({"$anchor": "a", "$dynamicAnchor": "n"})),
            json!({"y": 1}),
            Some(BROKEN),
        ),
        (
            "anchor-beside-a-dynamic-anchor-named-by-a-reference",
            unnamed_root(json!({"$anchor": "a", "$dynamicAnchor": "n"})),
            json!({"z": 1}),
            Some(BROKEN),
        ),
        (
            "dynamic-anchor-and-anchor-of-one-name-at-a-root-without-id",
            unnamed_root(json!({"$anchor": "n", "$dynamicAnchor": "n"})),
            json!({"x": [1]}),
            None,
        ),
        (
            "dynamic-reference-under-a-root-whose-id-is-empty",
            unnamed_root(json!({"$id": "", "$dynamicAnchor": "n"})),
            json!({"x": [1]}),
            None,
        ),
        (
            "dynamic-reference-under-a-root-whose-id-is-a-bare-fragment",
            unnamed_root(json!({"$id": "#", "$dynamicAnchor": "n"})),
            json!({"x": [1]}),
            None,
        ),
        (
            "dynamic-anchor-of-a-definition-whose-id-is-a-bare-fragment",
            unnamed_definition("#"),
            json!({"x": [1]}),
            None,
        ),
        (
            "dynamic-anchor-of-a-definition-whose-id-is-empty",
            unnamed_definition(""),
            json!({"x": [1]}),
            None,
        ),
        (
            "empty-reference-names-the-root",
            named_back(D2020, "$ref", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-the-root-kept",
            named_back(D2020, "$ref", "", None),
            json!({"k": {}}),
            None,
        ),
        (
            "empty-reference-names-the-root-in-2019-09",
            named_back(D2019, "$ref", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-the-root-in-draft-7",
            named_back(D7, "$ref", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-the-root-in-draft-6",
            named_back(D6, "$ref", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-the-root-in-draft-4",
            named_back(D4, "$ref", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-a-root-named-by-id",
            with_id(
                named_back(D2020, "$ref", "", None),
                "https://h.invalid/root",
            ),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-a-root-named-by-id-in-draft-7",
            with_id(named_back(D7, "$ref", "", None), "https://h.invalid/root"),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-dynamic-reference-names-the-root",
            named_back(D2020, "$dynamicRef", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-recursive-reference-names-the-root",
            named_back(D2019, "$recursiveRef", "", None),
            json!({"k": 1}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-a-relative-resource",
            named_back(D2020, "$ref", "", Some("e.json")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-a-relative-resource-kept",
            named_back(D2020, "$ref", "", Some("e.json")),
            json!({"e": {"k": {}}}),
            None,
        ),
        (
            "empty-reference-names-an-absolute-resource",
            named_back(D2020, "$ref", "", Some("https://h.invalid/e")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-a-relative-resource-in-draft-7",
            named_back(D7, "$ref", "", Some("e.json")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "empty-reference-names-an-absolute-resource-in-draft-7",
            named_back(D7, "$ref", "", Some("https://h.invalid/e")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "bare-fragment-reference-names-an-absolute-resource",
            named_back(D2020, "$ref", "#", Some("https://h.invalid/e")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "bare-fragment-reference-names-a-relative-resource-in-draft-7",
            named_back(D7, "$ref", "#", Some("e.json")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "own-id-reference-names-an-absolute-resource",
            named_back(
                D2020,
                "$ref",
                "https://h.invalid/e",
                Some("https://h.invalid/e"),
            ),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "own-id-reference-names-a-relative-resource",
            named_back(D2020, "$ref", "e.json", Some("e.json")),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "own-id-reference-names-an-absolute-resource-in-draft-7",
            named_back(
                D7,
                "$ref",
                "https://h.invalid/e",
                Some("https://h.invalid/e"),
            ),
            json!({"e": {"k": 1}}),
            Some(BROKEN),
        ),
        (
            "empty-reference-beside-a-type-in-draft-7",
            json!({
                "$schema": D7,
                "type": "object",
                "properties": {"k": {"$ref": "", "type": "string"}},
            }),
            json!({"k": {}}),
            None,
        ),
        (
            "empty-reference-written-in-a-constant",
            json!({
                "$schema": D2020,
                "type": "object",
                "properties": {"k": {"const": {"$ref": ""}}},
            }),
            json!({"k": {"$ref": ""}}),
            None,
        ),
        (
            "empty-reference-goes-round",
            json!({"$schema": D2020, "allOf": [{"$ref": ""}]}),
            json!({}),
            Some(INVALID),
        ),
        (
            "empty-reference-goes-round-in-draft-7",
            json!({"$schema": D7, "allOf": [{"$ref": ""}]}),
            json!({}),
            Some(INVALID),
        ),
        (
            "dynamic-anchor-beside-an-anchor-in-the-root-s-resource",
            json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$ref": "#/$defs/r",
                "$defs": {
                    "r": {
                        "$anchor": "a",
                        "$dynamicAnchor": "n",
                        "type": "object",
                        "properties": {"x": {"$ref": "https://h.invalid/t"}},
                    },
                    "t": landing_resource(),
                },
            }),
            json!({"x": [1]}),
            None,
        ),
        (
            "draft-4-pointer-to-a-sibling-of-a-reference-of-a-cycle",
            sibling_of_a_cycle("http://json-schema.org/draft-04/schema#", "extra"),
            json!({"y": 1}),
            None,
        ),
        (
            "draft-7-pointer-to-a-sibling-of-a-reference-of-a-cycle",
            sibling_of_a_cycle(D7, "extra"),
            json!({"y": 1}),
            None,
        ),
        (
            "draft-7-pointer-to-a-sibling-of-a-reference-of-a-cycle-checked",
            sibling_of_a_cycle(D7, "extra"),
            json!({"y": "s"}),
            Some(BROKEN),
        ),
        (
            "draft-7-pointer-into-the-all-of-beside-a-reference-of-a-cycle",
            sibling_of_a_cycle(D7, "allOf"),
            json!({"y": "s"}),
            None,
        ),
        (
            "draft-7-pointer-into-the-all-of-beside-a-reference-of-a-cycle-checked",
            sibling_of_a_cycle(D7, "allOf"),
            json!({"y": 1}),
            Some(BROKEN),
        ),
    ]
}

/// A schema whose `x` reaches, through `m`, a resource `t` whose dynamic
/// reference (2020-12's `$dynamicRef`, else 2019-09's `$recursiveRef`)
/// names its own anchor, which the root declares too, the root naming
/// itself by `$id` when `root_id`, typed an object when `typed`. Python's
/// dynamic scope holds the resources a URI names: the reference lands on
/// the root when it has an `$id`, else on `t` itself, round and round.
fn landing(dynamic: bool, root_id: bool, typed: bool) -> Value {
    let (dialect, anchor, anchored, reference) = if dynamic {
        (
            "https://json-schema.org/draft/2020-12/schema",
            "$dynamicAnchor",
            json!("n"),
            json!({"$dynamicRef": "#n"}),
        )
    } else {
        (
            "https://json-schema.org/draft/2019-09/schema",
            "$recursiveAnchor",
            json!(true),
            json!({"$recursiveRef": "#"}),
        )
    };
    let mut root = Map::new();
    root.insert("$schema".to_owned(), json!(dialect));
    if root_id {
        root.insert("$id".to_owned(), json!("https://h.invalid/root"));
    }
    root.insert(anchor.to_owned(), anchored.clone());
    if typed {
        root.insert("type".to_owned(), json!("object"));
    }
    root.insert("properties".to_owned(), json!({"x": {"$ref": "#/$defs/m"}}));
    let mut t = Map::new();
    t.insert("$id".to_owned(), json!("https://h.invalid/t"));
    t.insert(anchor.to_owned(), anchored);
    t.insert("allOf".to_owned(), json!([reference]));
    root.insert(
        "$defs".to_owned(),
        json!({"m": {"allOf": [{"$ref": "#/$defs/t"}]}, "t": t}),
    );
    Value::Object(root)
}

/// The resource `t`, an integer or an array of what its `$dynamicRef` to
/// its own anchor lands on.
fn landing_resource() -> Value {
    json!({
        "$id": "https://h.invalid/t",
        "$dynamicAnchor": "n",
        "anyOf": [{"type": "integer"}, {"type": "array", "items": {"$dynamicRef": "#n"}}],
    })
}

/// A 2020-12 object schema whose root writes `named` (an `$id`, anchors)
/// and declares no resource of its own: `x` names [`landing_resource`] by
/// its URI, `y` the root by `#n`, `z` by `#a` where the root writes that
/// `$anchor`. Python's dynamic scope holds no resource at no URI: `t`'s
/// reference lands on `t`, so `{"x": [1]}` holds.
fn unnamed_root(named: Value) -> Value {
    let mut root = Map::new();
    root.insert(
        "$schema".to_owned(),
        json!("https://json-schema.org/draft/2020-12/schema"),
    );
    if let Value::Object(named) = named {
        root.extend(named);
    }
    root.insert("type".to_owned(), json!("object"));
    let mut properties = json!({"x": {"$ref": "https://h.invalid/t"}, "y": {"$ref": "#n"}});
    if root.get("$anchor") == Some(&json!("a")) {
        properties["z"] = json!({"$ref": "#a"});
    }
    root.insert("properties".to_owned(), properties);
    root.insert("$defs".to_owned(), json!({"t": landing_resource()}));
    Value::Object(root)
}

/// A 2020-12 object schema without `$id` whose `x` names
/// [`landing_resource`] by its URI, and whose definition `r` writes `id`,
/// which names no resource (`""`, `"#"`), and the dynamic anchor `t`'s
/// reference names. Python holds `r` at no URI, in no dynamic scope: `t`'s
/// reference lands on `t`, so `{"x": [1]}` holds.
fn unnamed_definition(id: &str) -> Value {
    json!({
        "$schema": D2020,
        "type": "object",
        "properties": {"x": {"$ref": "https://h.invalid/t"}},
        "$defs": {
            "r": {"$id": id, "$dynamicAnchor": "n", "type": "object"},
            "t": landing_resource(),
        },
    })
}

/// An object schema in `dialect` whose `k` names, by `reference` written
/// with `keyword`, the resource holding it: the root when `id` is `None`,
/// else the definition `e` that `id` names, which `e` names.
fn named_back(dialect: &str, keyword: &str, reference: &str, id: Option<&str>) -> Value {
    let mut named = json!({"type": "object", "properties": {"k": {keyword: reference}}});
    let Some(id) = id else {
        named["$schema"] = json!(dialect);
        return named;
    };
    named["$id"] = json!(id);
    let definitions = if dialect == D2019 || dialect == D2020 {
        "$defs"
    } else {
        "definitions"
    };
    json!({
        "$schema": dialect,
        "properties": {"e": {"$ref": format!("#/{definitions}/e")}},
        definitions: {"e": named},
    })
}

/// `schema` naming itself `id`.
fn with_id(mut schema: Value, id: &str) -> Value {
    schema["$id"] = json!(id);
    schema
}

/// A schema in `dialect` (Draft 4 to 7) whose `a` references itself beside
/// `sibling`, which a `$ref` hides: `extra`, an integer, or an `allOf` of a
/// string. `y` names that sibling's schema by a JSON pointer.
fn sibling_of_a_cycle(dialect: &str, sibling: &str) -> Value {
    let (beside, named) = if sibling == "allOf" {
        (json!([{"type": "string"}]), "#/definitions/a/allOf/0")
    } else {
        (json!({"type": "integer"}), "#/definitions/a/extra")
    };
    json!({
        "$schema": dialect,
        "definitions": {"a": {"$ref": "#/definitions/a", sibling: beside}},
        "properties": {"x": {"$ref": "#/definitions/a"}, "y": {"$ref": named}},
    })
}

#[test]
fn an_output_schema_is_read_as_the_reference_implementation_reads_it() {
    let mut wrong = Vec::new();
    for (case, schema, content, expected) in readings().into_iter().chain(review_cases()) {
        let checked = read(schema).check_now("count", Some(&content));
        let kept = match (&checked, expected) {
            (Ok(()), None) => true,
            (Err(error), Some(start)) => error.starts_with(start),
            (Ok(()), Some(_)) | (Err(_), None) => false,
        };
        if !kept {
            wrong.push(format!("{case}: expected {expected:?}, got {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A schema whose `n` is an object whose `x` holds the schema again,
/// through `length` references.
fn looping(length: usize) -> Value {
    let mut schema = chain(length);
    let last = format!("d{length}");
    schema["$defs"][last] = json!({"properties": {"x": {"$ref": "#/$defs/d0"}}});
    schema
}

/// A result whose `n` nests `depth` objects in `x`.
fn nested(depth: usize) -> Value {
    let mut nested = json!({});
    for _ in 0..depth {
        nested = json!({ "x": nested });
    }
    json!({ "n": nested })
}

/// A reference chain the engine would build too deep for any stack is an
/// invalid schema, never read: a server's schema cannot overflow the stack
/// of the host's thread, which would end the process.
#[test]
fn a_reference_chain_past_the_bound_is_an_invalid_schema() {
    let checked = read(chain(60_000)).check_now("count", Some(&json!({})));
    assert_eq!(
        checked,
        Err("Invalid schema for tool count: it nests too deep to be read".to_owned())
    );
}

/// A chain within the bound, deeper than a thread's stack holds, is read,
/// checked and dropped on a thread with a stack of its own: reached or not,
/// the result keeps it.
#[test]
fn a_long_reference_chain_is_read_on_a_stack_of_its_own() {
    let schema = read(chain(4_000));
    assert_eq!(schema.check_now("count", Some(&json!({}))), Ok(()));
    assert_eq!(schema.check_now("count", Some(&json!({"n": 1}))), Ok(()));
    drop(schema);
}

/// A schema applied again at each level of a result goes as deep as the
/// result nests: a result nesting past the bound fails as the schema does,
/// never overflowing the stack; one within it is checked.
#[test]
fn a_result_nesting_past_the_bound_of_a_recursive_schema_fails() {
    let schema = read(looping(1_000));
    assert_eq!(schema.check_now("count", Some(&nested(3))), Ok(()));
    assert_eq!(
        schema.check_now("count", Some(&nested(300))),
        Err("Invalid schema for tool count: it nests too deep to be read".to_owned())
    );
}

/// A schema of `models` models, each with five optional fields
/// referencing the models after it, as Pydantic writes them.
fn models(models: usize) -> Value {
    let defs: Map<String, Value> = (0..models)
        .map(|model| {
            let fields: Map<String, Value> = (1..=5)
                .map(|field| {
                    let target = (model + field).min(models - 1);
                    let any = json!([{"$ref": format!("#/$defs/M{target}")}, {"type": "null"}]);
                    (
                        format!("f{field}"),
                        json!({ "anyOf": any, "default": null }),
                    )
                })
                .collect();
            (
                format!("M{model}"),
                json!({"type": "object", "properties": fields}),
            )
        })
        .collect();
    json!({"$defs": defs, "$ref": "#/$defs/M0"})
}

/// A result whose `f1` nests `depth` objects.
fn fields(depth: usize) -> Value {
    let mut nested = json!({});
    for _ in 0..depth {
        nested = json!({ "f1": nested });
    }
    nested
}

/// An ordinary large schema, 400 models of five references each, checks a
/// result eight objects deep: its depth is its longest path, not every
/// reference it writes.
#[test]
fn a_large_schema_of_many_references_checks_a_nested_result() {
    let schema = read(models(400));
    assert_eq!(schema.check_now("count", Some(&fields(8))), Ok(()));
    let properties: Map<String, Value> = (0..34_000)
        .map(|n| (format!("p{n}"), json!({"$ref": "#/$defs/x"})))
        .collect();
    let wide = json!({"$defs": {"x": {"type": "integer"}}, "properties": properties});
    assert_eq!(
        read(wide).check_now("count", Some(&json!({"p1": 1}))),
        Ok(())
    );
}

/// The levels of [`nested_targets`] the tests read. The engine compiles
/// each target's members again: 88 levels are the most a reading's bound
/// takes (11,484 compiles beyond the first, of 11,760), and a check's
/// estimate is 4,806 levels for one place of the result.
const NESTED: usize = 88;

/// Targets nested in one another, each `a{j}` holding the next under
/// `not`, the last applying them all (`allOf`), with `extra` among them:
/// a cycle the engine walks again from each target it enters, on one level
/// of the result. Under 5 KB, within the nesting a server's message holds.
fn nested_targets(levels: usize, extra: Option<Value>) -> Value {
    let mut all: Vec<Value> = (1..=levels)
        .map(|j| json!({"$ref": format!("#a{j}")}))
        .collect();
    all.extend(extra);
    let mut schema = json!({"$anchor": format!("a{levels}"), "allOf": all});
    for j in (1..levels).rev() {
        schema = json!({"$anchor": format!("a{j}"), "not": schema});
    }
    schema
}

/// A result whose `x` nests `depth` objects.
fn xs(depth: usize) -> Value {
    let mut nested = json!(1);
    for _ in 0..depth {
        nested = json!({ "x": nested });
    }
    nested
}

/// A cycle whose targets nest in one another costs, on one level of the
/// result, every target's members again: the schema is read and checked on
/// a stack that holds them, never the caller's, which they would overflow.
#[test]
fn a_cycle_of_targets_nested_in_one_another_is_read_on_a_stack_of_its_own() {
    let checked = read(nested_targets(NESTED, None)).check_now("count", Some(&json!({})));
    assert_eq!(checked, Err(ROUND.to_owned()));
}

/// Ten targets nested in one another, applied again at each of twenty
/// levels of the result: the engine would walk every path round them, in
/// time exponential in their number (about a minute, built without
/// optimization); the check stops at its first turn round the cycle.
#[test]
fn a_check_going_round_a_branching_cycle_stops_at_its_first_turn() {
    let schema = nested_targets(10, Some(json!({"properties": {"x": {"$ref": "#a1"}}})));
    let checked = read(schema).check_now("count", Some(&json!({ "x": xs(20) })));
    assert_eq!(checked, Err(ROUND.to_owned()));
}

/// The same cycle again at each of a hundred levels of the result is past
/// the bound: the schema nests too deep for that result, never read. One
/// level fewer than [`NESTED`], which the locations of its subschemas make
/// too costly to read, as in Python's reading.
#[test]
fn a_cycle_of_nested_targets_again_at_each_level_of_the_result_is_too_deep() {
    let extra = json!({"properties": {"x": {"$ref": "#a1"}}});
    let schema = nested_targets(NESTED - 1, Some(extra));
    assert_eq!(
        read(schema).check_now("count", Some(&xs(100))),
        Err("Invalid schema for tool count: it nests too deep to be read".to_owned())
    );
}

/// A schema of `models` models in a ring, each with five optional fields
/// referencing the five models after it, as Pydantic writes recursive
/// models.
fn ring(models: usize) -> Value {
    let defs: Map<String, Value> = (0..models)
        .map(|model| {
            let fields: Map<String, Value> = (1..=5)
                .map(|field| {
                    let target = (model + field) % models;
                    let any = json!([{"$ref": format!("#/$defs/M{target}")}, {"type": "null"}]);
                    (
                        format!("f{field}"),
                        json!({ "anyOf": any, "default": null }),
                    )
                })
                .collect();
            (
                format!("M{model}"),
                json!({"type": "object", "properties": fields}),
            )
        })
        .collect();
    json!({"$defs": defs, "$ref": "#/$defs/M0"})
}

/// A ring of 400 recursive models checks a result twenty objects deep: a
/// ring costs each model's own members on a level of the result, not all
/// of them.
#[test]
fn a_ring_of_recursive_models_checks_a_deep_result() {
    assert_eq!(
        read(ring(400)).check_now("count", Some(&fields(20))),
        Ok(())
    );
}

/// The resources a `$dynamicRef` may land on are one node of the depth's
/// graph, whatever the references naming them: the graph grows with the
/// schema, not with the square of its anchors.
#[test]
fn dynamic_landings_keep_the_depth_s_graph_linear() {
    let resources: Vec<Value> = (0..2_000)
        .map(|n| {
            json!({
                "$id": format!("https://r.invalid/{n}"),
                "$dynamicAnchor": "a",
                "$dynamicRef": "#a",
            })
        })
        .collect();
    let schema = json!({"$dynamicAnchor": "a", "allOf": resources, "$recursiveAnchor": true});
    let reach = super::reach::Reach::of(jsonschema::Draft::Draft202012, &schema);
    let graph = reach.graph();
    let edges: usize = (0..graph.nodes())
        .map(|node| graph.edges_of(node).len())
        .sum();
    assert!(
        edges <= 4 * graph.nodes(),
        "{edges} edges, {} nodes",
        graph.nodes()
    );
}

/// A reading whose thread could not start is not kept: the next call reads
/// the schema again.
#[test]
fn a_reading_whose_thread_could_not_start_is_read_again() {
    // 150 `not`s: every result kept.
    let nots = (0..150).fold(json!({}), |schema, _| json!({ "not": schema }));
    let schema = read(nots);
    super::depth::refuse_threads(true);
    let refused = schema.check_now("count", Some(&json!({})));
    super::depth::refuse_threads(false);
    assert_eq!(
        refused,
        Err(
            "Invalid schema for tool count: it could not be read: no thread could be started \
             to read it"
                .to_owned()
        )
    );
    assert_eq!(schema.check_now("count", Some(&json!({}))), Ok(()));
}

/// `unevaluatedProperties` (or `unevaluatedItems`) over a chain of
/// `length` references: the engine builds the keyword's own tree by
/// following every reference again, past the references it defers.
fn unevaluated_over_a_chain(keyword: &str, length: usize) -> Value {
    let mut schema = chain(length);
    let defs = schema["$defs"].as_object_mut().unwrap();
    defs.insert(format!("d{length}"), json!({}));
    let object = schema.as_object_mut().unwrap();
    object.shift_remove("properties");
    object.insert(keyword.to_owned(), json!(false));
    object.insert("$ref".to_owned(), json!("#/$defs/d0"));
    schema
}

/// The tree `unevaluatedProperties` and `unevaluatedItems` build by
/// following each reference again is counted: a chain of two thousand
/// references under one of them is built on a stack that holds it (the
/// build overflowed a 2 MiB stack past 400, without optimization).
#[test]
fn the_tree_an_unevaluated_keyword_builds_is_counted() {
    for (keyword, content) in [
        ("unevaluatedProperties", json!({})),
        ("unevaluatedItems", json!([])),
    ] {
        let schema = read(unevaluated_over_a_chain(keyword, 2_000));
        assert_eq!(
            schema.check_now("count", Some(&content)),
            Ok(()),
            "{keyword}"
        );
    }
}

/// A 2019-09 chain of `length` resources, each refusing unevaluated members
/// and naming the next one's subschema by a `$ref` and a `$recursiveRef`;
/// the last one types `q`.
fn recursive_chain(length: usize) -> Value {
    let uri = |i: usize| format!("https://schemas.invalid/r{i}");
    let mut defs: Map<String, Value> = (0..length)
        .map(|i| {
            let next = format!("{}#/$defs/e", uri(i + 1));
            let e = json!({"unevaluatedProperties": false, "$ref": next, "$recursiveRef": next});
            (format!("r{i}"), json!({"$id": uri(i), "$defs": {"e": e}}))
        })
        .collect();
    defs.insert(
        format!("r{length}"),
        json!({"$id": uri(length), "$defs": {"e": {"properties": {"q": {"type": "string"}}}}}),
    );
    json!({
        "$schema": D2019,
        "$defs": defs,
        "properties": {"p": {"$ref": format!("{}#/$defs/e", uri(0))}},
    })
}

/// What a `$recursiveRef` other than `#` names, which the engine is given
/// as a `$ref` too, is compiled where it is written and never gathered
/// there again: the engine builds a chain of resources gathering through
/// one in compiles growing with the square of its length, as the reading
/// counts it (RMK-2595: `unevaluatedProperties` reached that `$ref`, and
/// twelve levels compiled 98,176 objects, sixteen held 2.9 GB).
#[test]
fn a_gathering_chain_through_recursive_references_builds_without_doubling() {
    let schema = recursive_chain(12);
    let Plan::Ready(ready) = super::plan::plan("count", &schema) else {
        panic!("a chain the reading accepts")
    };
    let (compiles, _, _) = super::cost_tests::compiles(ready.given(&schema));
    assert!(compiles < 2_000, "{compiles} compiles");
    assert_eq!(read(schema).check_now("count", Some(&json!({}))), Ok(()));
}

/// Nine definitions, each 120 `unevaluatedProperties` nested around a
/// reference to the next: each level of them takes more stack than any
/// other keyword's, which the stack is sized for (the build overflowed a
/// stack sized at 6 KiB a level, without optimization).
#[test]
fn nested_unevaluated_keywords_are_built_on_a_stack_that_holds_them() {
    let defs: Map<String, Value> = (1..=9)
        .map(|i| {
            let leaf = if i == 9 {
                json!({"type": "integer"})
            } else {
                json!({"$ref": format!("#/$defs/a{}", i + 1)})
            };
            let nested = (0..120).fold(leaf, |inner, _| json!({ "unevaluatedProperties": inner }));
            (format!("a{i}"), nested)
        })
        .collect();
    let schema = read(json!({"$defs": defs, "$ref": "#/$defs/a1"}));
    assert_eq!(schema.check_now("count", Some(&json!({}))), Ok(()));
}

/// An OpenAPI-like schema of `components` components of about twenty
/// members each, each composing a base, with optional parents and lists of
/// children referencing other components.
fn openapi(components: usize) -> Value {
    let mut defs: Map<String, Value> = (0..components)
        .map(|c| {
            let parent = format!("#/$defs/C{}", (c + 1) % components);
            let child = format!("#/$defs/C{}", (c + 3) % components);
            let component = json!({
                "type": "object",
                "allOf": [{"$ref": "#/$defs/Base"}],
                "required": ["id"],
                "properties": {
                    "id": {"type": "string"},
                    "name": {"type": "string", "maxLength": 100},
                    "tags": {"type": "array", "items": {"type": "string"}},
                    "parent": {"anyOf": [{"$ref": parent}, {"type": "null"}]},
                    "children": {"type": "array", "items": {"$ref": child}},
                    "meta": {"type": "object", "additionalProperties": {"type": "string"}},
                    "kind": {"enum": ["a", "b"]},
                },
            });
            (format!("C{c}"), component)
        })
        .collect();
    defs.insert(
        "Base".to_owned(),
        json!({"properties": {"created": {"type": "string", "format": "date-time"}}}),
    );
    json!({"$defs": defs, "$ref": "#/$defs/C0"})
}

/// A result of `depth` components, each the only child of the one above.
fn children(depth: usize) -> Value {
    (0..depth).fold(
        json!({"id": "leaf"}),
        |child, n| json!({"id": format!("c{n}"), "children": [child]}),
    )
}

/// The stacks a reading of `schema` takes, its build's and its check's of
/// `content`, in KiB, after a first check.
fn stacks(schema: &OutputSchema, content: &Value) -> (usize, usize) {
    let Some(Plan::Ready(ready)) = schema.plan.get() else {
        panic!("not read: {:?}", schema.plan.get());
    };
    let build = ready.depth.build_stack().unwrap_or(usize::MAX);
    let check = ready.depth.check_stack(content).unwrap_or(usize::MAX);
    (build >> 10, check >> 10)
}

/// Ordinary schemas, nesting results as deep as ordinary results do, are
/// read and checked on stacks of a few MiB (the stacks it prints, with
/// `--nocapture`).
#[test]
fn ordinary_schemas_are_read_on_modest_stacks() {
    let list = json!({
        "$defs": {"n": {"type": "object", "properties": {"next": {"$ref": "#/$defs/n"}}}},
        "$ref": "#/$defs/n",
    });
    let cases = [
        ("30 models, 8 deep", models(30), fields(8)),
        ("400 models, 8 deep", models(400), fields(8)),
        ("ring of 400 models, 20 deep", ring(400), fields(20)),
        (
            "OpenAPI-like, 100 components, 20 deep",
            openapi(100),
            children(20),
        ),
        (
            "list, 60 deep",
            list,
            (0..60).fold(json!({}), |next, _| json!({ "next": next })),
        ),
    ];
    for (case, schema, content) in cases {
        let schema = read(schema);
        assert_eq!(schema.check_now("count", Some(&content)), Ok(()), "{case}");
        let (build, check) = stacks(&schema, &content);
        println!("{case}: build {build} KiB, check {check} KiB");
        assert!(
            build.max(check) < 64 << 10,
            "{case}: {build} KiB, {check} KiB"
        );
    }
}

/// A check runs on a thread of its own: the caller's first poll of it
/// returns at once, the caller's thread left free, and the outcome comes
/// when that thread is done.
#[test]
fn a_check_leaves_the_caller_s_thread_free_while_it_runs() {
    let schema = read(models(400));
    let content = fields(8);
    let mut check = std::pin::pin!(schema.check("count", Some(&content)));
    let mut waking = Context::from_waker(Waker::noop());
    assert!(check.as_mut().poll(&mut waking).is_pending());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert_eq!(runtime.block_on(check), Ok(()));
}

/// Concurrent first checks of a schema build its validator once: one
/// reading takes the build's stack, the others wait for it, holding no
/// thread, then check on the check's stack.
#[test]
fn concurrent_first_checks_build_the_schema_once() {
    let schema = read(models(400));
    let content = fields(8);
    let hold = super::depth::Hold::readings();
    let mut checks: Vec<_> = (0..6)
        .map(|_| Box::pin(schema.check("count", Some(&content))))
        .collect();
    let mut waking = Context::from_waker(Waker::noop());
    for check in &mut checks {
        assert!(check.as_mut().poll(&mut waking).is_pending());
    }
    hold.0.release();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for check in checks {
        assert_eq!(runtime.block_on(check), Ok(()));
    }
    let (build, _) = stacks(&schema, &content);
    let started = hold.0.started();
    drop(hold);
    let builds = started
        .iter()
        .filter(|stack| **stack >> 10 >= build)
        .count();
    assert_eq!(builds, 1, "stacks started: {started:?}, build {build} KiB");
}

/// Checks run on a bounded number of threads at once: calls past the
/// bound wait for one, holding none, and a call dropped while it waits
/// never starts one. A thread already running is not stopped.
#[test]
fn checks_past_the_bound_wait_and_a_dropped_one_starts_no_thread() {
    let schema = read(models(30));
    let content = fields(8);
    assert_eq!(schema.check_now("count", Some(&content)), Ok(()));
    let readers = super::depth::readers();
    let hold = super::depth::Hold::readings();
    let mut checks: Vec<_> = (0..2 * readers)
        .map(|_| Box::pin(schema.check("count", Some(&content))))
        .collect();
    let mut waking = Context::from_waker(Waker::noop());
    for check in &mut checks {
        assert!(check.as_mut().poll(&mut waking).is_pending());
    }
    let started = hold.0.started().len();
    drop(checks);
    hold.0.release();
    let finished = hold.0.wait_finished();
    let after = hold.0.started().len();
    drop(hold);
    assert!(
        started <= readers,
        "{started} threads started for {} calls, at most {readers}",
        2 * readers
    );
    assert_eq!((after, finished), (started, started));
    assert_eq!(schema.check_now("count", Some(&content)), Ok(()));
}

/// A reference that reaches no schema, the result checked, and why the
/// call fails, in the words the reference implementation gives too: the
/// reference as written, or the URI of the document it names (RMK-2554,
/// RMK-2569). With [`unresolvable`] and [`through_written_targets`],
/// Python's `_UNREACHED`
/// (`tests/test_mcp_listing.py`), case for case.
fn unreached() -> Vec<(&'static str, Value, Value, &'static str)> {
    vec![
        (
            "a-pointer-naming-nothing",
            json!({"allOf": [{"$ref": "#/$defs/nope"}]}),
            json!({}),
            "a reference names nothing ('#/$defs/nope')",
        ),
        (
            "an-anchor-naming-nothing",
            json!({"properties": {"p": {"$ref": "#x"}}}),
            json!({}),
            "a reference names nothing ('#x')",
        ),
        (
            "an-anchor-naming-nothing-under-an-identifier",
            json!({"$id": "http://a.invalid/r", "properties": {"p": {"$ref": "#x"}}}),
            json!({}),
            "a reference names nothing ('#x')",
        ),
        (
            "a-pointer-naming-nothing-in-an-embedded-document",
            json!({
                "$id": "http://a.invalid/r",
                "$defs": {"b": {"$id": "b"}},
                "properties": {"p": {"$ref": "b#/nope"}},
            }),
            json!({}),
            "a reference names nothing ('b#/nope')",
        ),
        (
            "a-document-not-held",
            json!({"$id": "http://other.invalid/root", "properties": {"p": {"$ref": "z"}}}),
            json!({"p": 1}),
            "a reference names a document not held ('http://other.invalid/z')",
        ),
        (
            "a-document-not-held-without-a-base",
            json!({"properties": {"p": {"$ref": "z"}}}),
            json!({"p": 1}),
            "a reference names a document not held ('z')",
        ),
        // A pointer into a document not held a dynamic reference names, by
        // the URI it names.
        (
            "a-dynamic-reference-to-a-pointer-in-a-document-not-held",
            json!({"properties": {"n": {"$dynamicRef": "https://x.invalid/a#/x"}}}),
            json!({}),
            "a reference names nothing ('https://x.invalid/a#/x')",
        ),
        (
            "a-recursive-reference-to-a-pointer-in-a-document-not-held",
            json!({
                "$schema": D2019,
                "properties": {"n": {"$recursiveRef": "https://x.invalid/a#/x"}},
            }),
            json!({}),
            "a reference names nothing ('https://x.invalid/a#/x')",
        ),
        (
            "draft-3-reached-by-a-relative-reference",
            json!({"$id": "http://json-schema.org/draft-03/x", "$defs": {"u": {"$ref": "schema#/type"}}}),
            json!({}),
            "JSON Schema Draft 3 is not read ('http://json-schema.org/draft-03/schema')",
        ),
        (
            "a-reference-to-a-value-that-is-no-schema",
            json!({"x-data": [1], "properties": {"p": {"$ref": "#/x-data"}}}),
            json!({}),
            "a reference names no schema ('#/x-data')",
        ),
        (
            "a-reference-to-an-array-of-schemas",
            json!({"allOf": [{"anyOf": [{}]}], "properties": {"p": {"$ref": "#/allOf"}}}),
            json!({}),
            "a reference names no schema ('#/allOf')",
        ),
        (
            "of-two-references-to-equal-values-the-one-applied",
            json!({
                "properties": {"p": {"$ref": "#/x-b"}},
                "$defs": {"c": {"$ref": "#/x-a"}},
                "x-a": 5,
                "x-b": 5,
            }),
            json!({}),
            "a reference names no schema ('#/x-b')",
        ),
        (
            "of-two-references-naming-nothing-alike-the-one-applied",
            json!({
                "$id": "http://a.invalid/r",
                "properties": {"p": {"$ref": "#k"}},
                "$defs": {"b": {"$id": "b"}, "u": {"$ref": "b#k"}},
            }),
            json!({}),
            "a reference names nothing ('#k')",
        ),
    ]
}

/// Schemas whose reference reaches no schema, or names nothing, only
/// through the root of the resource of a 2019-09 `$recursiveRef` other than
/// `#`, which the engine applies in its place (RMK-2597).
fn through_the_resource_root() -> Vec<(&'static str, Value, Value, &'static str)> {
    [
        (
            "a-recursive-reference-through-its-resource-s-root-to-no-schema",
            "#/x-data",
            false,
            "a reference names no schema ('#/x-data')",
        ),
        (
            "a-recursive-reference-through-its-resource-s-root-to-one-naming-nothing",
            "b#/nope",
            false,
            "a reference names nothing ('b#/nope')",
        ),
        (
            "a-recursive-reference-through-its-resource-s-root-to-no-schema-read-in-2020-12",
            "#/x-data",
            true,
            "a reference names no schema ('#/x-data')",
        ),
    ]
    .into_iter()
    .map(|(case, reference, named, why)| {
        let mut schema = json!({
            "$schema": D2019,
            "$defs": {"r": {
                "$id": "http://a.invalid/r",
                "properties": {"q": {"$ref": reference}},
                "x-data": 5,
                "$defs": {
                    "b": {"$id": "b"},
                    "x": {"type": "object"},
                    "s": {"$recursiveRef": "#/$defs/x"},
                },
            }},
            "properties": {"p": {"$ref": "http://a.invalid/r#/$defs/s"}},
        });
        if named {
            schema["$defs"]["r"]["$schema"] = json!(D2020);
        }
        (case, schema, json!({}), why)
    })
    .collect()
}

/// Schemas whose reference reaches no schema, or names nothing, only
/// through a 2019-09 `$recursiveRef` or an empty `$ref` read as written,
/// as [`unreached`] gives them (RMK-2593).
fn through_written_targets() -> Vec<(&'static str, Value, Value, &'static str)> {
    vec![
        (
            "a-recursive-reference-as-written-to-no-schema",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "properties": {"p": {"$recursiveRef": "#/$defs/x"}},
                "$defs": {"x": {"$ref": "#/x-data"}},
                "x-data": 5,
            }),
            json!({}),
            "a reference names no schema ('#/x-data')",
        ),
        (
            "an-empty-reference-to-a-root-reaching-no-schema",
            json!({
                "$defs": {"r": {
                    "$id": "http://a.invalid/r",
                    "properties": {"q": {"$ref": "#/x-data"}},
                    "x-data": 5,
                    "$defs": {"e": {"$ref": ""}},
                }},
                "properties": {"p": {"$ref": "http://a.invalid/r#/$defs/e"}},
            }),
            json!({}),
            "a reference names no schema ('#/x-data')",
        ),
        (
            "a-recursive-reference-as-written-to-one-naming-nothing",
            json!({
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$id": "http://a.invalid/r",
                "properties": {"p": {"$recursiveRef": "#/$defs/x"}},
                "$defs": {"b": {"$id": "b"}, "x": {"$ref": "b#/nope"}},
            }),
            json!({}),
            "a reference names nothing ('b#/nope')",
        ),
        (
            "an-empty-reference-to-a-root-naming-nothing",
            json!({
                "$defs": {"r": {
                    "$id": "http://a.invalid/r",
                    "properties": {"q": {"$ref": "b#/nope"}},
                    "$defs": {"b": {"$id": "b"}, "e": {"$ref": ""}},
                }},
                "properties": {"p": {"$ref": "http://a.invalid/r#/$defs/e"}},
            }),
            json!({}),
            "a reference names nothing ('b#/nope')",
        ),
    ]
}

/// Schemas whose identifier or reference no base resolves, as
/// [`unreached`] gives them.
fn unresolvable() -> Vec<(&'static str, Value, Value, &'static str)> {
    vec![
        (
            "a-relative-reference-under-a-urn",
            json!({"$id": "urn:example:root", "$defs": {"u": {"$ref": "other"}}}),
            json!({}),
            "a URI reference cannot be resolved against its base ('other')",
        ),
        (
            "a-relative-identifier-under-a-urn",
            json!({"$id": "urn:example:root", "$defs": {"a": {"$id": "x"}}}),
            json!({}),
            "a URI reference cannot be resolved against its base ('x')",
        ),
        (
            "an-identifier-that-is-no-uri-reference",
            json!({"$defs": {"a": {"$id": "http://[x/"}}}),
            json!({}),
            "a reference is no URI reference ('http://[x/')",
        ),
        (
            "a-root-identifier-that-is-no-uri-reference",
            json!({"$id": "http://[x/", "properties": {"p": {"type": "string"}}}),
            json!({}),
            "a reference is no URI reference ('http://[x/')",
        ),
    ]
}

/// Schemas whose reference reaches no schema only where the root's dialect
/// applies nothing, an object below the root naming a dialect: read as
/// Python reads them, in the root's dialect, and accepted (RMK-2554).
/// Python's `_OUTSIDE_THE_ROOT_DIALECT`, case for case.
fn outside_the_root_dialect() -> Vec<(&'static str, Value)> {
    vec![
        (
            "dependencies-in-2020-12",
            json!({
                "x-meta": {"$schema": "https://json-schema.org/draft/2020-12/schema"},
                "dependencies": {"a": {"$ref": "#/x-data"}},
                "x-data": 5,
            }),
        ),
        (
            "a-ref-sibling-in-draft-7",
            json!({
                "$schema": "http://json-schema.org/draft-07/schema#",
                "definitions": {"d": {"$schema": "http://json-schema.org/draft-07/schema#"}},
                "properties": {"p": {"$ref": "#/definitions/d", "items": {"$ref": "#/x-data"}}},
                "x-data": 5,
            }),
        ),
        (
            "additional-items-in-2020-12",
            json!({
                "x-meta": {"$schema": "https://json-schema.org/draft/2020-12/schema"},
                "additionalItems": {"$ref": "#/x-data"},
                "x-data": 5,
            }),
        ),
    ]
}

#[test]
fn a_reference_the_root_dialect_does_not_apply_is_not_read() {
    let mut wrong = Vec::new();
    for (case, schema) in outside_the_root_dialect() {
        let checked = read(schema).check_now("count", Some(&json!({})));
        if checked.is_err() {
            wrong.push(format!("{case}: expected Ok, got {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[test]
fn a_reference_reaching_no_schema_is_named_as_written() {
    let mut wrong = Vec::new();
    for (case, schema, content, why) in unreached()
        .into_iter()
        .chain(unresolvable())
        .chain(through_written_targets())
        .chain(through_the_resource_root())
    {
        let checked = read(schema).check_now("count", Some(&content));
        let expected = format!("{INVALID}{why}");
        if checked.as_ref().err() != Some(&expected) {
            wrong.push(format!("{case}: expected {expected:?}, got {checked:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[test]
fn a_schema_breaking_its_meta_schema_is_refused_in_the_engine_s_words() {
    // jsonschema-rs's words; the reference implementation gives its own
    // engine's (RMK-2554).
    let checked = read(json!({"type": 5})).check_now("count", Some(&json!({})));
    assert_eq!(
        checked,
        Err(format!(
            "{INVALID}5 is not valid under any of the schemas listed in the 'anyOf' keyword"
        ))
    );
}
