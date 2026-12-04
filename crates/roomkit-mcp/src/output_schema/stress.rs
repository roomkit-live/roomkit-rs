//! Random output schemas, read and checked against random results on the
//! stack the depth bound gives them ([`super::depth`]): a stack the bound
//! sizes too small overflows, which aborts the test's process. The schemas
//! nest every applicator of their dialect, Draft 4 to 2020-12, as deep as a
//! server's message holds, with references in chains and cycles, by
//! pointer, anchor, embedded resource and dynamic anchor.
//!
//! Paths of references that part and meet again, which the engine checks
//! in time exponential in their levels, are a family of their own
//! ([`diamonds`]): the reading refuses those its count bounds, the check's
//! budget stops the others.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::OutputSchema;
use super::plan::Plan;

/// A seeded generator (splitmix64): the same seed gives the same cases.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `bound`, which is not zero.
    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Dialect {
    Draft4,
    Draft6,
    Draft7,
    Draft201909,
    Draft202012,
}

const DIALECTS: [Dialect; 5] = [
    Dialect::Draft4,
    Dialect::Draft6,
    Dialect::Draft7,
    Dialect::Draft201909,
    Dialect::Draft202012,
];

impl Dialect {
    fn uri(self) -> &'static str {
        match self {
            Self::Draft4 => "http://json-schema.org/draft-04/schema#",
            Self::Draft6 => "http://json-schema.org/draft-06/schema#",
            Self::Draft7 => "http://json-schema.org/draft-07/schema#",
            Self::Draft201909 => "https://json-schema.org/draft/2019-09/schema",
            Self::Draft202012 => "https://json-schema.org/draft/2020-12/schema",
        }
    }

    /// The member holding the definitions.
    fn defs(self) -> &'static str {
        if self < Self::Draft201909 {
            "definitions"
        } else {
            "$defs"
        }
    }

    /// The member naming an embedded resource.
    fn id(self) -> &'static str {
        if self == Self::Draft4 { "id" } else { "$id" }
    }

    /// The applicators that take the most stack a level as the engine
    /// builds them.
    fn heavy(self) -> Vec<&'static str> {
        if self >= Self::Draft201909 {
            vec![
                "unevaluatedProperties",
                "unevaluatedItems",
                "additionalProperties",
            ]
        } else {
            vec!["additionalProperties", "additionalItems"]
        }
    }

    /// The applicators of one subschema the dialect has.
    fn wrappers(self) -> Vec<&'static str> {
        let mut wrappers = vec![
            "not",
            "allOf",
            "anyOf",
            "oneOf",
            "items",
            "additionalProperties",
            "properties",
            "patternProperties",
        ];
        if self < Self::Draft202012 {
            wrappers.extend(["itemsArray", "additionalItems"]);
        } else {
            wrappers.push("prefixItems");
        }
        if self < Self::Draft201909 {
            wrappers.push("dependencies");
        } else {
            wrappers.extend([
                "dependentSchemas",
                "unevaluatedProperties",
                "unevaluatedItems",
            ]);
        }
        if self >= Self::Draft6 {
            wrappers.extend(["contains", "propertyNames"]);
        }
        if self >= Self::Draft7 {
            wrappers.extend(["if", "then", "else"]);
        }
        wrappers
    }
}

/// The base URI of a random schema's root.
const ROOT: &str = "https://s.invalid/root";

/// What makes one random schema.
struct Generator<'a> {
    rng: &'a mut Rng,
    dialect: Dialect,
    /// How many definitions the schema holds.
    defs: usize,
    /// The definitions that name a dynamic anchor, or a recursive one.
    dynamic: Vec<usize>,
    /// Whether the root names the dynamic anchor.
    root_dynamic: bool,
    /// The definitions that are embedded resources.
    embedded: Vec<usize>,
    /// The embedded definition being written, if one is.
    current: Option<usize>,
    /// The subschemas still to write.
    budget: usize,
    /// The references each definition may still write: a few, so that
    /// the paths through them stay few.
    references: usize,
    /// The family of shapes the schema is of ([`Family`]).
    family: Family,
    /// The applicator a definition repeats, if it repeats one.
    run: Option<&'static str>,
    /// The definition the innermost subschema of the one being written
    /// references, if it references one.
    next: Option<usize>,
    /// The definition the last of a chain references, closing a cycle, if
    /// it closes one.
    back: Option<usize>,
    /// Whether the innermost reference steps into the result first.
    step: bool,
}

const FAMILIES: [Family; 3] = [Family::Mixed, Family::Runs, Family::Chain];

/// The shapes a random schema takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    /// A few definitions of random applicators, each referencing another
    /// at random.
    Mixed,
    /// A few definitions, each one applicator repeated as deep as a
    /// message holds, around a reference to the next, most of them the
    /// same: the keyword that takes the most stack a level, in a long run;
    /// the last at times stepping into the result and back to the first.
    Runs,
    /// Hundreds of small definitions, each referencing the next, the last
    /// at times an earlier one. (Paths that part and meet again are the
    /// family of [`diamonds`].)
    Chain,
}

impl Generator<'_> {
    /// The resource the definition `target` lives in.
    fn resource(&self, target: usize) -> String {
        if self.embedded.contains(&target) {
            format!("https://s.invalid/d{target}")
        } else {
            ROOT.to_owned()
        }
    }

    /// `fragment` in the resource `resource`, relative where it is the one
    /// being written.
    fn within(&self, resource: &str, fragment: &str) -> String {
        let current = self.current.map(|current| self.resource(current));
        if current.as_deref().unwrap_or(ROOT) == resource {
            format!("#{fragment}")
        } else {
            format!("{resource}#{fragment}")
        }
    }

    /// A reference to a definition, in one of the forms the dialect has.
    fn reference(&mut self) -> Value {
        let target = self.rng.below(self.defs);
        self.reference_to(target)
    }

    /// A reference to the definition `target`, in one of the forms the
    /// dialect has.
    fn reference_to(&mut self, target: usize) -> Value {
        let dialect = self.dialect;
        let dynamic_here = match self.current {
            Some(current) => self.dynamic.contains(&current),
            None => self.root_dynamic,
        };
        if dialect == Dialect::Draft202012 && dynamic_here && self.rng.chance(25) {
            return json!({"$dynamicRef": "#node"});
        }
        if dialect == Dialect::Draft201909 && self.rng.chance(15) {
            return json!({"$recursiveRef": "#"});
        }
        if self.embedded.contains(&target) && self.rng.chance(40) {
            return json!({"$ref": format!("https://s.invalid/d{target}")});
        }
        if self.rng.chance(30) {
            // Before 2019-09, anchors are definitions of the root naming
            // themselves by an `$id` fragment ([`schema`]).
            let resource = if dialect >= Dialect::Draft201909 {
                self.resource(target)
            } else {
                ROOT.to_owned()
            };
            return json!({"$ref": self.within(&resource, &format!("a{target}"))});
        }
        let pointer = format!("/{}/d{target}", dialect.defs());
        json!({"$ref": self.within(ROOT, &pointer)})
    }

    /// A subschema that applies nothing further, or a reference.
    fn leaf(&mut self) -> Value {
        if self.references > 0 && self.rng.chance(60) {
            self.references -= 1;
            return self.reference();
        }
        let leaves = [
            json!({}),
            json!({"type": "integer"}),
            json!({"type": "object"}),
            json!({"type": "array"}),
            json!({"type": ["object", "array", "integer"]}),
            json!({"required": ["x"]}),
            json!({"minProperties": 1}),
        ];
        let leaf = self.rng.pick(&leaves).clone();
        if self.dialect >= Dialect::Draft6 && self.rng.chance(10) {
            return Value::Bool(self.rng.chance(70));
        }
        leaf
    }

    /// The innermost subschema of a definition: a reference to the next
    /// one, or a leaf.
    fn innermost(&mut self) -> Value {
        match self.next.take() {
            Some(next) if std::mem::take(&mut self.step) => {
                json!({"properties": {"x": self.reference_to(next)}})
            }
            Some(next) => self.reference_to(next),
            None => self.leaf(),
        }
    }

    /// A subschema nesting `depth` applicators, within `nesting` levels of
    /// a message.
    fn schema(&mut self, depth: usize, nesting: usize) -> Value {
        let wrapper = self
            .run
            .unwrap_or_else(|| *self.rng.pick(&self.dialect.wrappers()));
        let cost = match wrapper {
            "not"
            | "items"
            | "additionalProperties"
            | "additionalItems"
            | "contains"
            | "propertyNames"
            | "if"
            | "then"
            | "else"
            | "unevaluatedProperties"
            | "unevaluatedItems" => 1,
            _ => 2,
        };
        if depth == 0 || self.budget == 0 || nesting < cost + 2 {
            return self.innermost();
        }
        self.budget -= 1;
        let inner = self.schema(depth - 1, nesting - cost);
        let mut schema = match wrapper {
            "allOf" | "anyOf" | "oneOf" => {
                let other = self.leaf();
                let mut branches = vec![inner, other];
                if self.rng.chance(50) {
                    branches.reverse();
                }
                json!({ wrapper: branches })
            }
            "properties" => json!({"properties": {"x": inner, "y": self.leaf()}}),
            "patternProperties" => json!({"patternProperties": {"^x": inner}}),
            "dependencies" | "dependentSchemas" => json!({ wrapper: {"x": inner} }),
            "itemsArray" => json!({"items": [inner, self.leaf()]}),
            "additionalItems" => json!({"items": [self.leaf()], "additionalItems": inner}),
            "prefixItems" => json!({"prefixItems": [inner, self.leaf()]}),
            "if" => json!({"if": inner, "then": self.leaf()}),
            "then" => json!({"if": self.leaf(), "then": inner, "else": self.leaf()}),
            "else" => json!({"if": self.leaf(), "else": inner}),
            _ => json!({ wrapper: inner }),
        };
        // Only among few levels: the engine checks `unevaluated*` nested
        // in one another in time exponential in their nesting.
        if self.family == Family::Mixed
            && self.dialect >= Dialect::Draft201909
            && self.rng.chance(5)
        {
            let sibling = *self
                .rng
                .pick(&["unevaluatedProperties", "unevaluatedItems"]);
            schema[sibling] = json!(false);
        }
        schema
    }

    /// How many applicators a definition nests: mostly a few, at times
    /// fifty, within the nesting a server's message holds.
    fn depth(&mut self) -> usize {
        match self.rng.below(10) {
            0..=5 => self.rng.below(8),
            6..=8 => 10 + self.rng.below(30),
            _ => 40 + self.rng.below(15),
        }
    }

    /// The definition `index`, with the names it may be referenced by.
    fn definition(&mut self, index: usize) -> Value {
        self.current = self.embedded.contains(&index).then_some(index);
        let chained = (index + 1 < self.defs).then_some(index + 1);
        let depth = match self.family {
            Family::Mixed => {
                self.references = 1;
                self.next = None;
                self.run = None;
                self.depth()
            }
            Family::Runs => {
                self.references = 0;
                self.next = chained;
                if chained.is_none() && self.back.is_some() {
                    // The last steps into the result's `x` and comes back
                    // to the first: the whole chain again at each level.
                    self.next = Some(0);
                    self.step = true;
                }
                if self.run.is_none() || self.rng.chance(20) {
                    let pool = if self.rng.chance(70) {
                        self.dialect.heavy()
                    } else {
                        self.dialect.wrappers()
                    };
                    self.run = Some(*self.rng.pick(&pool));
                }
                60 + self.rng.below(80)
            }
            Family::Chain => {
                self.references = 0;
                self.next = chained.or(self.back);
                self.run = None;
                self.rng.below(3)
            }
        };
        let mut definition = self.schema(depth, NESTING);
        if !definition.is_object() || definition.get("$ref").is_some() {
            // A reference's siblings are not read before 2019-09.
            definition = json!({"allOf": [definition]});
        }
        let Some(object) = definition.as_object_mut() else {
            return definition;
        };
        let dialect = self.dialect;
        if dialect >= Dialect::Draft201909 {
            object.insert("$anchor".to_owned(), json!(format!("a{index}")));
        }
        if self.embedded.contains(&index) {
            object.insert(
                dialect.id().to_owned(),
                json!(format!("https://s.invalid/d{index}")),
            );
        }
        if self.dynamic.contains(&index) {
            match dialect {
                Dialect::Draft202012 => {
                    object.insert("$dynamicAnchor".to_owned(), json!("node"));
                }
                Dialect::Draft201909 => {
                    object.insert("$recursiveAnchor".to_owned(), json!(true));
                }
                Dialect::Draft4 | Dialect::Draft6 | Dialect::Draft7 => {}
            }
        }
        definition
    }
}

/// How deep a definition's own members may nest: a server's message
/// nests 128 levels at most, three of them above a definition.
const NESTING: usize = 122;

/// A random schema of `family` in `dialect`.
fn schema(rng: &mut Rng, dialect: Dialect, family: Family) -> Value {
    let defs = match family {
        Family::Mixed => 1 + rng.below(10),
        Family::Runs => 6 + rng.below(7),
        Family::Chain => 100 + rng.below(1_400),
    };
    let embedded = (0..defs).filter(|_| rng.chance(20)).collect();
    let dynamic = if dialect >= Dialect::Draft201909 {
        (0..defs).filter(|_| rng.chance(30)).collect()
    } else {
        Vec::new()
    };
    let root_dynamic = rng.chance(50);
    let mut generator = Generator {
        rng,
        dialect,
        defs,
        dynamic,
        root_dynamic,
        embedded,
        current: None,
        budget: 5_000,
        references: 0,
        family,
        run: None,
        next: None,
        back: None,
        step: false,
    };
    if family != Family::Mixed && generator.rng.chance(50) {
        generator.back = Some(generator.rng.below(defs));
    }
    let definitions: Map<String, Value> = (0..defs)
        .map(|index| (format!("d{index}"), generator.definition(index)))
        .collect();
    let mut anchored = Map::new();
    if dialect < Dialect::Draft201909 {
        // An anchor is an `$id` (`id`) fragment before 2019-09.
        for index in 0..defs {
            let id = dialect.id();
            anchored.insert(
                format!("a{index}"),
                json!({ id: format!("#a{index}"), "allOf": [{"$ref": format!("#/{}/d{index}", dialect.defs())}] }),
            );
        }
    }
    let mut definitions = definitions;
    definitions.extend(anchored);
    generator.current = None;
    let entry = format!("#/{}/d0", dialect.defs());
    let mut root = json!({
        "$schema": dialect.uri(),
        dialect.id(): ROOT,
        dialect.defs(): definitions,
        "allOf": [{"$ref": entry}],
    });
    if generator.rng.chance(30) {
        generator.references = 1;
        root["properties"] = json!({"x": generator.reference()});
    }
    if dialect >= Dialect::Draft201909 && generator.rng.chance(20) {
        root["unevaluatedProperties"] = json!(false);
    }
    if root_dynamic {
        match dialect {
            Dialect::Draft202012 => root["$dynamicAnchor"] = json!("node"),
            Dialect::Draft201909 => root["$recursiveAnchor"] = json!(true),
            Dialect::Draft4 | Dialect::Draft6 | Dialect::Draft7 => {}
        }
    }
    root
}

/// A random result nesting at most `depth` levels.
fn result(rng: &mut Rng, depth: usize) -> Value {
    if depth == 0 {
        return json!(rng.below(3));
    }
    match rng.below(10) {
        0 => json!(1),
        1 => json!("s"),
        2..=5 => {
            let mut object = Map::new();
            object.insert("x".to_owned(), result(rng, depth - 1));
            if rng.chance(30) {
                object.insert("y".to_owned(), result(rng, depth.min(3) - 1));
            }
            Value::Object(object)
        }
        _ => {
            let mut items = vec![result(rng, depth - 1)];
            if rng.chance(30) {
                items.push(result(rng, depth.min(3) - 1));
            }
            Value::Array(items)
        }
    }
}

/// Paths that part and meet again: definitions `l0` to `l{levels}`, each
/// applying the next twice or more through one applicator of `dialect`, to
/// the same value or to its member `x`, the last a leaf a value may fail.
/// In 2019-09 and 2020-12, at times a gatherer (`unevaluated*`) on each of
/// the first levels: over a few levels, read and built; over many, each
/// level applying the next in place, refused by the reading's count.
fn diamonds(rng: &mut Rng, dialect: Dialect) -> Value {
    let gathered = dialect >= Dialect::Draft201909 && rng.chance(40);
    let many = rng.chance(50);
    let levels = if many {
        20 + rng.below(10)
    } else {
        2 + rng.below(7)
    };
    let defs = dialect.defs();
    let mut definitions = Map::new();
    for level in 0..levels {
        let next = json!({"$ref": format!("#/{defs}/l{}", level + 1)});
        let mut applied = if gathered && many {
            let applicator = *rng.pick(&["allOf", "anyOf", "oneOf"]);
            json!({ applicator: [next, next] })
        } else {
            split(rng, dialect, &next)
        };
        if gathered && level < 5 {
            let keyword = *rng.pick(&["unevaluatedProperties", "unevaluatedItems"]);
            applied[keyword] = json!(false);
        }
        definitions.insert(format!("l{level}"), applied);
    }
    let leaves = [
        json!({}),
        json!({"type": "object"}),
        json!({"required": ["a"]}),
        json!({"type": "string"}),
        json!({"maxProperties": 1}),
    ];
    definitions.insert(format!("l{levels}"), rng.pick(&leaves).clone());
    json!({
        "$schema": dialect.uri(),
        defs: definitions,
        "allOf": [{"$ref": format!("#/{defs}/l0")}],
    })
}

/// `next` applied twice or more by one applicator of `dialect`: to the same
/// value, or to its member `x`.
fn split(rng: &mut Rng, dialect: Dialect, next: &Value) -> Value {
    let mut applicators = vec!["allOf", "anyOf", "oneOf", "x"];
    if dialect >= Dialect::Draft7 {
        applicators.push("if");
    }
    applicators.push(if dialect >= Dialect::Draft201909 {
        "dependentSchemas"
    } else {
        "dependencies"
    });
    match *rng.pick(&applicators) {
        "x" => json!({"properties": {"x": next}, "patternProperties": {"^x": next}}),
        "if" => json!({"if": next, "then": next, "else": next}),
        dependent @ ("dependentSchemas" | "dependencies") => {
            json!({ dependent: {"x": next, "a": next} })
        }
        applicator => json!({ applicator: [next, next] }),
    }
}

/// Reads and checks the cases of seeds `seeds`, counting their outcomes,
/// and the schemas built on a stack past the reading's base by how much:
/// an overflow aborts before any count.
fn run(seeds: impl IntoIterator<Item = u64>, trace: bool) -> BTreeMap<String, usize> {
    let mut outcomes = BTreeMap::new();
    for seed in seeds {
        let mut rng = Rng(seed);
        // Each family in each dialect, in turn.
        let case = usize::try_from(seed).unwrap();
        let family = FAMILIES[case % FAMILIES.len()];
        let dialect = DIALECTS[case / FAMILIES.len() % DIALECTS.len()];
        if trace {
            println!("seed {seed}: {family:?} {dialect:?}, {}", resident());
        }
        let written = schema(&mut rng, dialect, family);
        // As a server's message carries it, within the parser's nesting.
        let sent = serde_json::from_str(&written.to_string()).expect("a message carries it");
        let schema = Arc::new(OutputSchema::new(sent));
        for _ in 0..3 {
            // At times objects in `x` as deep as a message holds, which
            // a schema stepping into `x` checks at each level.
            let content = if rng.chance(30) {
                let depth = 60 + rng.below(50);
                (0..depth).fold(json!({}), |x, _| json!({ "x": x }))
            } else {
                let depth = rng.below(40);
                result(&mut rng, depth)
            };
            let outcome = match schema.check_now("count", Some(&content)) {
                Ok(()) => "kept".to_owned(),
                Err(error) if error.starts_with("Invalid structured content") => {
                    "broken".to_owned()
                }
                Err(error) => error.chars().skip(31).take(40).collect(),
            };
            *outcomes
                .entry(format!("{dialect:?} {outcome}"))
                .or_default() += 1;
        }
        if let Some(Plan::Ready(ready)) = schema.plan.get()
            && let Some(stack) = ready.depth.build_stack()
        {
            let past = (stack >> 20).saturating_sub(4);
            let band = [0, 1, 4, 16, 64, 256]
                .into_iter()
                .rfind(|band| past >= *band)
                .unwrap_or(0);
            *outcomes
                .entry(format!("build stack past base, MiB >= {band:>3}"))
                .or_default() += 1;
        }
    }
    outcomes
}

/// The memory this process holds, as Linux says it.
fn resident() -> String {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .filter(|line| line.starts_with("VmRSS") || line.starts_with("VmHWM"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Set in the child process a stress test runs in ([`in_a_child`]).
const CHILD: &str = "ROOMKIT_MCP_SCHEMA_STRESS_CHILD";

/// Runs the test `name` of this binary in a child process, with glibc's
/// cache of thread stacks off: a thread may otherwise be given a cached
/// stack up to four times the one asked, which hides a bound too small.
/// An overflow aborts the child, which fails the test, its output shown.
fn in_a_child(name: &str, ignored: bool) {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child.args([name, "--exact", "--test-threads=1", "--nocapture"]);
    if ignored {
        child.arg("--ignored");
    }
    let output = child
        .env(CHILD, "1")
        .env("GLIBC_TUNABLES", "glibc.pthread.stack_cache_size=0")
        .output()
        .unwrap();
    let shown = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes);
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(60)..].join("\n")
    };
    println!("{}", shown(&output.stdout));
    assert!(
        output.status.success(),
        "{}: {}\n{}",
        name,
        output.status,
        shown(&output.stderr)
    );
}

/// A seeded sample of random schemas is read and checked without an
/// overflow: the depth bound holds them. The sample ends with a run of
/// `unevaluatedProperties` that overflows a bound of 3 KiB a build level.
#[test]
fn random_schemas_are_read_and_checked_within_their_stack() {
    if std::env::var_os(CHILD).is_none() {
        in_a_child(
            "output_schema::stress::random_schemas_are_read_and_checked_within_their_stack",
            false,
        );
        return;
    }
    let outcomes = run((0..44).chain([1_000_258]), false);
    let checks: usize = outcomes
        .iter()
        .filter(|(outcome, _)| !outcome.starts_with("build stack"))
        .map(|(_, count)| count)
        .sum();
    assert_eq!(checks, 135, "{outcomes:#?}");
}

/// Paths that part and meet again ([`diamonds`]), each dialect in turn,
/// each schema checked against results nesting `x` as deep as its levels:
/// each read, then checked or stopped, kept, broken or too costly.
#[test]
fn random_diamonds_are_read_and_checked_within_their_budget() {
    if std::env::var_os(CHILD).is_none() {
        in_a_child(
            "output_schema::stress::random_diamonds_are_read_and_checked_within_their_budget",
            false,
        );
        return;
    }
    let mut outcomes: BTreeMap<String, usize> = BTreeMap::new();
    for seed in 0..60_u64 {
        let mut rng = Rng(seed);
        let dialect = DIALECTS[usize::try_from(seed).unwrap() % DIALECTS.len()];
        let schema = Arc::new(OutputSchema::new(diamonds(&mut rng, dialect)));
        for _ in 0..3 {
            let depth = rng.below(30);
            let content = if rng.chance(50) {
                (0..depth).fold(json!({}), |x, _| json!({ "x": x, "a": 1 }))
            } else {
                result(&mut rng, depth)
            };
            let outcome = match schema.check_now("count", Some(&content)) {
                Ok(()) => "kept",
                Err(error) if error.starts_with("Invalid structured content") => "broken",
                Err(error) if error.contains("checking this result is too costly") => {
                    "too costly to check"
                }
                Err(error) if error.contains("it is too costly to check") => "too costly to read",
                Err(error) => panic!("seed {seed}: {error}"),
            };
            *outcomes.entry(outcome.to_owned()).or_default() += 1;
        }
    }
    assert_eq!(outcomes.values().sum::<usize>(), 180, "{outcomes:#?}");
    assert_eq!(outcomes.len(), 4, "{outcomes:#?}");
}

/// The same over many seeds, `ROOMKIT_MCP_SCHEMA_STRESS` of them (500 by
/// default) from `ROOMKIT_MCP_SCHEMA_STRESS_FROM` (1,000,000 by default),
/// each traced with the memory the process holds: run by hand, with
/// `--ignored --nocapture`, under a memory cap.
#[test]
#[ignore = "long: run by hand"]
#[expect(
    clippy::disallowed_methods,
    reason = "a run by hand says how long it took"
)]
fn many_random_schemas_are_read_and_checked_within_their_stack() {
    if std::env::var_os(CHILD).is_none() {
        in_a_child(
            "output_schema::stress::many_random_schemas_are_read_and_checked_within_their_stack",
            true,
        );
        return;
    }
    let number = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let count = number("ROOMKIT_MCP_SCHEMA_STRESS", 500);
    let from = number("ROOMKIT_MCP_SCHEMA_STRESS_FROM", 1_000_000);
    let started = std::time::Instant::now();
    let outcomes = run(from..from + count, true);
    println!("{count} schemas in {:?}: {outcomes:#?}", started.elapsed());
}

/// What the engine's build of each random diamond costs, beside what its
/// reading counts: `ROOMKIT_MCP_SCHEMA_SEEDS` seeds (500 by default), each
/// read, then built when its reading stays within the bound. Run by hand,
/// in a release build, with `--ignored --nocapture`.
#[test]
#[ignore = "a measure: run by hand"]
fn measure_diamond_builds() {
    let seeds: u64 = std::env::var("ROOMKIT_MCP_SCHEMA_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(500);
    let (mut built, mut refused, mut slowest) = (0_u32, 0_u32, (std::time::Duration::ZERO, 0, 0));
    let (mut least, mut most) = (f64::INFINITY, 0.0_f64);
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let dialect = DIALECTS[usize::try_from(seed).unwrap() % DIALECTS.len()];
        let schema = diamonds(&mut rng, dialect);
        let measured = super::budget_tests::measured(&schema, &json!({}), Some(super::budget::CAP));
        if measured
            .outcome
            .as_ref()
            .is_err_and(|error| error.contains("it is too costly to check"))
        {
            refused += 1;
            continue;
        }
        built += 1;
        let draft = match dialect {
            Dialect::Draft4 => jsonschema::Draft::Draft4,
            Dialect::Draft6 => jsonschema::Draft::Draft6,
            Dialect::Draft7 => jsonschema::Draft::Draft7,
            Dialect::Draft201909 => jsonschema::Draft::Draft201909,
            Dialect::Draft202012 => jsonschema::Draft::Draft202012,
        };
        let count = super::cost::counted(draft, &schema).0.unwrap_or(0);
        if measured.build > slowest.0 {
            slowest = (measured.build, seed, count);
        }
        if count >= 1_000 {
            #[expect(clippy::cast_precision_loss, reason = "a measure's ratio")]
            let per_step = measured.build.as_secs_f64() * 1e6 / count as f64;
            least = least.min(per_step);
            most = most.max(per_step);
        }
    }
    println!(
        "{built} built, {refused} refused; slowest {:?} (seed {}, count {}); \
         us of build per counted step, counts from 1,000: {least:.2} to {most:.2}",
        slowest.0, slowest.1, slowest.2
    );
}
