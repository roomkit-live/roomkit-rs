//! A JSON text read as the Python implementation's models read it
//! (RMK-2470).
//!
//! Pydantic reads a key given twice in an object as its last value, kept
//! in its first place. A model serde derives refuses it (`duplicate
//! field`). Neither implementation writes such a text, but a text another
//! process wrote may hold one that Python reads: the runtime reads a turn's
//! messages through [`read`], and the providers' stores will read their
//! rows through it (RMK-2470). A direct `serde_json::from_str` of a model
//! stays strict.

use serde::de::DeserializeOwned;
use serde_json::Value;

/// Reads `text` as a `T`, a key given twice in an object read as its last
/// value in its first place, as Python reads it.
///
/// The strict read comes first, so a text with no key given twice costs
/// nothing more. Only if it fails is the text read again through a
/// [`Value`], whose objects keep each key once, at its first place, with
/// its last value (`serde_json`'s `preserve_order`).
///
/// # Errors
///
/// The strict read's error, when the second read fails too: a text that is
/// no JSON, or no `T`.
pub fn read<T: DeserializeOwned>(text: &str) -> Result<T, serde_json::Error> {
    let strict = match serde_json::from_str(text) {
        Ok(read) => return Ok(read),
        Err(error) => error,
    };
    serde_json::from_str::<Value>(text)
        .and_then(serde_json::from_value)
        .map_err(|_| strict)
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde::Deserialize;
    use serde_json::Map;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Pair {
        a: u8,
        b: u8,
        #[serde(default)]
        extra: Map<String, Value>,
    }

    #[test]
    fn a_member_given_twice_reads_as_its_last_value() {
        let text = r#"{"a":1,"b":2,"a":3}"#;
        let strict = serde_json::from_str::<Pair>(text).map_err(|error| error.to_string());
        assert_eq!(
            (strict, read::<Pair>(text).ok()),
            (
                Err("duplicate field `a` at line 1 column 16".to_owned()),
                Some(Pair {
                    a: 3,
                    b: 2,
                    extra: Map::new()
                })
            )
        );
    }

    /// Python's dict keeps a key at the place it first took: the map a
    /// model holds, read again whole, keeps that order.
    #[test]
    fn a_key_given_twice_keeps_its_first_place() {
        let text = r#"{"a":1,"a":1,"b":2,"extra":{"x":1,"y":2,"x":3}}"#;
        let read: Pair = read(text).unwrap();
        let keys: Vec<&str> = read.extra.keys().map(String::as_str).collect();
        assert_eq!(
            (keys, read.extra.get("x")),
            (vec!["x", "y"], Some(&Value::from(3)))
        );
    }

    #[test]
    fn a_text_neither_read_takes_fails_with_the_strict_error() {
        for text in [r#"{"a":1,"a":"one","b":2}"#, r#"{"a":1,"b":"#] {
            let strict = serde_json::from_str::<Pair>(text).unwrap_err().to_string();
            let read = read::<Pair>(text).unwrap_err().to_string();
            assert_eq!(read, strict);
        }
    }
}
