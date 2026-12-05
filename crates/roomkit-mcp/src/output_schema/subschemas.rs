//! Where each dialect writes subschemas, as the reference implementation's
//! `referencing` specifications list them, `dependencies` read in every
//! dialect whatever the kind of its first value (its `_subschemas`), or
//! only in drafts 4 to 7, where an identifier declares something
//! ([`Keywords::declaring`]).

use jsonschema::Draft;
use serde_json::{Map, Value};

/// Where a dialect writes subschemas, as the reference implementation's
/// `referencing` specifications list them, and its keywords that reference
/// a schema.
pub(super) struct Keywords {
    /// A subschema as the member's value.
    in_value: &'static [&'static str],
    /// Subschemas as the member's items.
    in_array: &'static [&'static str],
    /// Subschemas as the member's values.
    in_values: &'static [&'static str],
    /// Whether `items` holds a subschema or an array of them.
    either_items: bool,
    /// Whether `dependencies` holds subschemas.
    dependencies: bool,
    pub(super) references: &'static [&'static str],
}

impl Keywords {
    pub(super) fn of(draft: Draft) -> Self {
        const ARRAYS: &[&str] = &["allOf", "anyOf", "oneOf"];
        const LEGACY_VALUES: &[&str] = &["definitions", "patternProperties", "properties"];
        const VALUES: &[&str] = &[
            "$defs",
            "definitions",
            "dependentSchemas",
            "patternProperties",
            "properties",
        ];
        match draft {
            Draft::Draft4 => Self {
                in_value: &["not", "additionalItems", "additionalProperties"],
                in_array: ARRAYS,
                in_values: LEGACY_VALUES,
                either_items: true,
                dependencies: true,
                references: &["$ref"],
            },
            Draft::Draft6 => Self {
                in_value: &[
                    "additionalItems",
                    "additionalProperties",
                    "contains",
                    "not",
                    "propertyNames",
                ],
                in_array: ARRAYS,
                in_values: LEGACY_VALUES,
                either_items: true,
                dependencies: true,
                references: &["$ref"],
            },
            Draft::Draft7 => Self {
                in_value: &[
                    "additionalItems",
                    "additionalProperties",
                    "contains",
                    "else",
                    "if",
                    "not",
                    "propertyNames",
                    "then",
                ],
                in_array: ARRAYS,
                in_values: LEGACY_VALUES,
                either_items: true,
                dependencies: true,
                references: &["$ref"],
            },
            Draft::Draft201909 => Self {
                in_value: &[
                    "additionalItems",
                    "additionalProperties",
                    "contains",
                    "contentSchema",
                    "else",
                    "if",
                    "not",
                    "propertyNames",
                    "then",
                    "unevaluatedItems",
                    "unevaluatedProperties",
                ],
                in_array: ARRAYS,
                in_values: VALUES,
                either_items: true,
                dependencies: true,
                references: &["$ref", "$recursiveRef"],
            },
            // 2020-12, and any dialect read as it.
            Draft::Draft202012 | Draft::Unknown | _ => Self {
                in_value: &[
                    "additionalProperties",
                    "contains",
                    "contentSchema",
                    "else",
                    "if",
                    "items",
                    "not",
                    "propertyNames",
                    "then",
                    "unevaluatedItems",
                    "unevaluatedProperties",
                ],
                in_array: &["allOf", "anyOf", "oneOf", "prefixItems"],
                in_values: VALUES,
                either_items: false,
                dependencies: true,
                references: &["$ref", "$dynamicRef"],
            },
        }
    }

    /// Where `draft` writes subschemas, as `referencing` crawls a schema:
    /// where an identifier or an anchor declares something, `dependencies`
    /// in drafts 4 to 7 only (Python's `DECLARING`).
    pub(super) fn declaring(draft: Draft) -> Self {
        let legacy = matches!(draft, Draft::Draft4 | Draft::Draft6 | Draft::Draft7);
        Self {
            dependencies: legacy,
            ..Self::of(draft)
        }
    }

    /// Where any dialect writes subschemas, and every keyword that
    /// references a schema: for a schema naming a dialect below its root,
    /// where the engine switches dialect.
    pub(super) fn every() -> Self {
        Self {
            in_value: &[
                "additionalItems",
                "additionalProperties",
                "contains",
                "contentSchema",
                "else",
                "if",
                "not",
                "propertyNames",
                "then",
                "unevaluatedItems",
                "unevaluatedProperties",
            ],
            in_array: &["allOf", "anyOf", "oneOf", "prefixItems"],
            in_values: &[
                "$defs",
                "definitions",
                "dependentSchemas",
                "patternProperties",
                "properties",
            ],
            either_items: true,
            dependencies: true,
            references: &["$ref", "$dynamicRef", "$recursiveRef"],
        }
    }

    /// How `key` holds subschemas in this dialect, if it does: the values
    /// of `dependencies`, whatever the kind of the first, where it holds
    /// some.
    fn holding(&self, key: &str) -> Option<Holding> {
        if self.in_value.contains(&key) {
            Some(Holding::Value)
        } else if self.in_array.contains(&key) {
            Some(Holding::Items)
        } else if self.in_values.contains(&key) || (self.dependencies && key == "dependencies") {
            Some(Holding::Values)
        } else if self.either_items && key == "items" {
            Some(Holding::Either)
        } else {
            None
        }
    }

    /// Pushes onto `pending` the subschemas `subschema` writes.
    pub(super) fn push_subschemas<'a>(
        &self,
        subschema: &'a Map<String, Value>,
        pending: &mut Vec<&'a Value>,
    ) {
        for (key, value) in subschema {
            match (self.holding(key), value) {
                (Some(Holding::Value), value)
                | (Some(Holding::Either), value @ Value::Object(_)) => {
                    pending.push(value);
                }
                (Some(Holding::Items | Holding::Either), Value::Array(items)) => {
                    pending.extend(items);
                }
                (Some(Holding::Values), Value::Object(values)) => pending.extend(values.values()),
                _ => {}
            }
        }
    }

    /// Pushes onto `pending` the subschemas `subschema` applies to a result,
    /// as the reference implementation's `_applied_subresources` yields
    /// them: those held as a value, then as items, then as values, then
    /// `items` where it holds either, then `dependencies` where it holds
    /// some. A definition, `contentSchema`, and a `then` or `else` without
    /// `if` apply nothing.
    pub(super) fn push_applied<'a>(
        &self,
        subschema: &'a Map<String, Value>,
        pending: &mut Vec<&'a Value>,
    ) {
        let conditional = subschema.contains_key("if");
        let applied = |keys: &'static [&'static str]| {
            keys.iter()
                .filter(move |key| match **key {
                    "$defs" | "definitions" | "contentSchema" => false,
                    "then" | "else" => conditional,
                    _ => true,
                })
                .filter_map(|key| subschema.get(*key))
        };
        pending.extend(applied(self.in_value));
        for items in applied(self.in_array) {
            pending.extend(items.as_array().into_iter().flatten());
        }
        for values in applied(self.in_values) {
            pending.extend(values.as_object().into_iter().flat_map(Map::values));
        }
        match subschema.get("items") {
            Some(Value::Array(items)) if self.either_items => pending.extend(items),
            Some(items) if self.either_items => pending.push(items),
            _ => {}
        }
        if let (true, Some(Value::Object(values))) =
            (self.dependencies, subschema.get("dependencies"))
        {
            pending.extend(values.values());
        }
    }
}

/// How a member holds subschemas.
#[derive(Clone, Copy)]
enum Holding {
    /// As its value.
    Value,
    /// As its items.
    Items,
    /// As its values.
    Values,
    /// As its value, or as its items (`items` before 2020-12).
    Either,
}
