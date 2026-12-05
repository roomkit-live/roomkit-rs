//! A document an output schema references that the host does not hold:
//! retrieved as a placeholder, nothing fetched, whose keyword marks the
//! schema invalid for the result that visits it (RFC §21.2, RK-21.2-062).
//!
//! The engine resolves a reference's fragment as it builds the validator,
//! so a pointer or an anchor into the placeholder names nothing and fails
//! the build; a reference to the whole document compiles to the
//! placeholder, which fails only where a result reaches it. The visit is
//! recorded per thread: a validation runs on one thread from start to end,
//! so one validator serves concurrent calls.

use std::cell::RefCell;
use std::hash::{BuildHasher, RandomState};

use jsonschema::{Keyword, Retrieve, Uri, ValidationError};
use serde_json::{Value, json};

use super::is_draft_3;
use super::metered::{Instance, Metered};

/// The placeholder's keyword. A schema that writes it itself reads as no
/// keyword: the placeholder carries a secret of its reading besides the
/// document's URI.
pub(super) const KEYWORD: &str = "x-roomkit-unresolvable";

thread_local! {
    /// The first document not held the validation running on this thread
    /// reached.
    static REACHED: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// A secret for one reading, which no server sees.
pub(super) fn secret() -> String {
    format!("{:016x}", RandomState::new().hash_one(0_u8))
}

/// Runs `validate`, and gives the first document not held it reached.
pub(super) fn watching(validate: impl FnOnce()) -> Option<String> {
    REACHED.with_borrow_mut(|reached| *reached = None);
    validate();
    REACHED.with_borrow_mut(Option::take)
}

/// The retriever of a reading: every document it is asked for is not
/// held, the placeholder answers for it; the Draft 3 meta-schema is not
/// read, so the schema referencing it fails to build.
pub(super) struct Placeholder {
    secret: String,
}

impl Placeholder {
    pub(super) fn new(secret: String) -> Self {
        Self { secret }
    }
}

impl Retrieve for Placeholder {
    fn retrieve(
        &self,
        uri: &Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        if is_draft_3(uri.as_str()) {
            return Err("JSON Schema Draft 3 is not read".into());
        }
        Ok(json!({ KEYWORD: [self.secret, uri.as_str()] }))
    }
}

/// What [`KEYWORD`] holding `value` compiles to in a reading whose secret
/// is `secret`: the mark of the document not held its placeholder stands
/// for, or no keyword when a schema wrote it.
pub(super) fn keyword(secret: &str, value: &Value) -> Box<dyn for<'i> Keyword<'i, Metered>> {
    match not_held(secret, value) {
        Some(document) => Box::new(NotHeld(document.to_owned())),
        None => Box::new(super::NoKeyword),
    }
}

/// Whether `contents` is the placeholder of a document not held, in a
/// reading whose secret is `secret`.
pub(super) fn is_placeholder(secret: &str, contents: &Value) -> bool {
    contents
        .get(KEYWORD)
        .is_some_and(|value| not_held(secret, value).is_some())
}

/// The document not held [`KEYWORD`] holding `value` stands for, in a
/// reading whose secret is `secret`; `None` where a schema wrote it.
fn not_held<'v>(secret: &str, value: &'v Value) -> Option<&'v str> {
    value
        .as_array()
        .filter(|pair| pair.len() == 2 && pair.first().and_then(Value::as_str) == Some(secret))
        .and_then(|pair| pair.get(1))
        .and_then(Value::as_str)
}

/// The placeholder of a document not held, which a result visits.
struct NotHeld(String);

impl NotHeld {
    fn reached(&self) {
        REACHED.with_borrow_mut(|reached| {
            reached.get_or_insert_with(|| self.0.clone());
        });
    }
}

impl<'i> Keyword<'i, Metered> for NotHeld {
    fn validate(&self, _instance: Instance<'i>) -> Result<(), ValidationError<'i>> {
        self.reached();
        Err(ValidationError::custom(
            "a reference names a document not held",
        ))
    }

    fn is_valid(&self, _instance: Instance<'i>) -> bool {
        self.reached();
        false
    }
}
