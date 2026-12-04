//! The result as the engine reads it in a check: `serde_json`'s values,
//! each read of them spending the check's steps ([`super::budget`]) before
//! the engine works on what it read. The engine reads a result only
//! through this, its own representation of JSON: its keywords, its
//! gathering of what was evaluated, its errors.

use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};

use jsonschema::json::{self, Json, NodeIdentity};
use jsonschema::types::JsonType;
use serde_json::{Map, Number, Value};

use super::budget::{charge, length, read};

/// The representation whose reads spend the check's steps.
#[derive(Debug)]
pub(super) struct Metered;

/// A value of the result.
#[derive(Clone, Copy, Debug)]
pub(super) struct Instance<'a>(pub(super) &'a Value);

/// An object of the result.
pub(super) struct Members<'a>(&'a Map<String, Value>);

/// An array of the result.
pub(super) struct Items<'a>(&'a [Value]);

/// The members of an object, each walked spending a step and the read of
/// its name.
pub(super) struct MembersWalked<'a>(serde_json::map::Iter<'a>);

/// The items of an array, each walked spending a step.
pub(super) struct ItemsWalked<'a>(std::slice::Iter<'a, Value>);

impl Json for Metered {
    type Node<'a> = Instance<'a>;
    type PreparedKey = String;
    type StringBuffer = ();

    const KEYS_PER_LOOKUP: usize = 2;
    const ACYCLIC: bool = true;

    fn prepare_key(key: &str) -> String {
        key.to_owned()
    }

    fn with_string_node<T>((): &mut (), string: &str, f: impl FnOnce(Instance<'_>) -> T) -> T {
        let name = Value::String(string.to_owned());
        f(Instance(&name))
    }
}

impl<'a> json::Node<'a, Metered> for Instance<'a> {
    type Object = Members<'a>;
    type Array = Items<'a>;
    type Number = &'a Number;

    fn as_object(&self) -> Option<Members<'a>> {
        charge(1);
        self.0.as_object().map(Members)
    }

    fn as_array(&self) -> Option<Items<'a>> {
        charge(1);
        self.0.as_array().map(|items| Items(items))
    }

    fn as_string(&self) -> Option<Cow<'a, str>> {
        let Value::String(text) = self.0 else {
            charge(1);
            return None;
        };
        charge(read(text));
        Some(Cow::Borrowed(text))
    }

    fn as_number(&self) -> Option<&'a Number> {
        charge(1);
        self.0.as_number()
    }

    fn as_boolean(&self) -> Option<bool> {
        charge(1);
        self.0.as_bool()
    }

    fn is_null(&self) -> bool {
        charge(1);
        self.0.is_null()
    }

    fn json_type(&self) -> JsonType {
        charge(1);
        match self.0 {
            Value::Null => JsonType::Null,
            Value::Bool(_) => JsonType::Boolean,
            Value::Number(_) => JsonType::Number,
            Value::String(_) => JsonType::String,
            Value::Array(_) => JsonType::Array,
            Value::Object(_) => JsonType::Object,
        }
    }

    fn string_length(&self) -> Option<u64> {
        let Value::String(text) = self.0 else {
            charge(1);
            return None;
        };
        charge(read(text));
        Some(u64::try_from(text.chars().count()).unwrap_or(u64::MAX))
    }

    fn equals_value(&self, expected: &Value) -> bool {
        equal(self.0, expected)
    }

    /// The value whole, which the engine reads only for an error: it costs
    /// what copying it does, which the engine does for each error an
    /// `anyOf` or a `oneOf` keeps.
    fn to_value(&self) -> Cow<'a, Value> {
        charge(size(self.0));
        Cow::Borrowed(self.0)
    }

    fn identity(&self) -> Option<NodeIdentity> {
        Some(NodeIdentity::new(std::ptr::from_ref(self.0) as usize))
    }

    /// None: the engine keeps no result of a subschema applied to a value,
    /// and applies it again, spending its steps again, each time a schema
    /// applies it, as the reference implementation's engine does. A schema
    /// applying a subschema twice at each level of a result costs 2^n for n
    /// levels in both, and its check stops past the budget in both.
    fn container_identity(&self) -> Option<NodeIdentity> {
        None
    }
}

impl<'a> json::Object<'a, Metered> for Members<'a> {
    type Node = Instance<'a>;
    type MemberName = &'a str;
    type MembersIter = MembersWalked<'a>;

    fn len(&self) -> usize {
        self.0.len()
    }

    fn get(&self, key: &String) -> Option<Instance<'a>> {
        charge(read(key));
        self.0.get(key).map(Instance)
    }

    fn members(&self) -> MembersWalked<'a> {
        MembersWalked(self.0.iter())
    }
}

impl<'a> Iterator for MembersWalked<'a> {
    type Item = (&'a str, Instance<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let (name, value) = self.0.next()?;
        charge(read(name));
        Some((name.as_str(), Instance(value)))
    }
}

impl<'a> json::Array<'a, Metered> for Items<'a> {
    type Node = Instance<'a>;
    type ElementsIter = ItemsWalked<'a>;

    fn len(&self) -> usize {
        self.0.len()
    }

    fn elements(&self) -> ItemsWalked<'a> {
        ItemsWalked(self.0.iter())
    }

    fn is_unique(&self) -> bool {
        unique(self.0)
    }
}

impl<'a> Iterator for ItemsWalked<'a> {
    type Item = Instance<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.0.next()?;
        charge(1);
        Some(Instance(item))
    }
}

/// What copying `value` costs: a step for each value it holds, and one for
/// each 256 characters of its strings and members' names.
fn size(value: &Value) -> u64 {
    let mut size = 0_u64;
    let mut pending = vec![value];
    while let Some(each) = pending.pop() {
        size = size.saturating_add(1);
        match each {
            Value::String(text) => size = size.saturating_add(length(text)),
            Value::Object(members) => {
                for (name, member) in members {
                    size = size.saturating_add(length(name));
                    pending.push(member);
                }
            }
            Value::Array(items) => pending.extend(items),
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }
    size
}

/// Whether `left` and `right` are equal as JSON Schema compares values,
/// numbers by their value: a step for each pair of values compared, and the
/// read of each string and member's name.
pub(super) fn equal(left: &Value, right: &Value) -> bool {
    charge(1);
    match (left, right) {
        (Value::String(left), Value::String(right)) => {
            charge(read(left));
            left == right
        }
        (Value::Bool(left), Value::Bool(right)) => left == right,
        (Value::Null, Value::Null) => true,
        (Value::Number(left), Value::Number(right)) => json::cmp::equal_numbers(left, right),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| equal(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(name, left)| {
                    charge(read(name));
                    right.get(name).is_some_and(|right| equal(left, right))
                })
        }
        _ => false,
    }
}

/// Whether the items of `items` are all different, as `uniqueItems`
/// compares them: each item hashed, those of one hash compared, each step
/// spent. The hash's keys are this process's own, which a server cannot
/// aim collisions at.
fn unique(items: &[Value]) -> bool {
    if items.len() <= 15 {
        return items
            .iter()
            .enumerate()
            .all(|(at, item)| items.iter().skip(at + 1).all(|other| !equal(item, other)));
    }
    let keys = RandomState::new();
    let mut seen: HashMap<u64, Vec<&Value>> = HashMap::with_capacity(items.len());
    for item in items {
        let mut hasher = keys.build_hasher();
        hash(item, &keys, &mut hasher);
        let same = seen.entry(hasher.finish()).or_default();
        if same.iter().any(|other| equal(item, other)) {
            return false;
        }
        same.push(item);
    }
    true
}

/// Hashes `value` into `hasher` so that equal values hash alike: a number
/// by its value as a float, an object's members in any order. A step for
/// each value, and the read of each string and member's name.
fn hash(value: &Value, keys: &RandomState, hasher: &mut impl Hasher) {
    charge(1);
    match value {
        Value::Null => 0_u8.hash(hasher),
        Value::Bool(flag) => (1_u8, flag).hash(hasher),
        Value::Number(number) => {
            // -0.0 and 0.0 are equal; a number past f64 hashes as its
            // nearest float, which only makes more of them compared.
            let float = number.as_f64().unwrap_or(0.0);
            let float = float + 0.0;
            (2_u8, float.to_bits()).hash(hasher);
        }
        Value::String(text) => {
            charge(read(text));
            (3_u8, text).hash(hasher);
        }
        Value::Array(items) => {
            (4_u8, items.len()).hash(hasher);
            for item in items {
                hash(item, keys, hasher);
            }
        }
        Value::Object(members) => {
            let mut sum = 0_u64;
            for (name, member) in members {
                charge(read(name));
                let mut own = keys.build_hasher();
                name.hash(&mut own);
                hash(member, keys, &mut own);
                sum = sum.wrapping_add(own.finish());
            }
            (5_u8, members.len(), sum).hash(hasher);
        }
    }
}
