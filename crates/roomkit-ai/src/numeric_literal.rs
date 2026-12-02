//! The spelling accepted by Python's decimal numeric constructors.

/// Normalize Unicode decimal digits and underscores between digits before parsing.
pub fn numeric_literal(text: &str) -> Option<String> {
    let ascii = crate::decimal_digits::ascii(text);
    let text = ascii.trim();
    let bytes = text.as_bytes();
    for (at, byte) in bytes.iter().enumerate() {
        if *byte == b'_'
            && !(at
                .checked_sub(1)
                .and_then(|at| bytes.get(at))
                .is_some_and(u8::is_ascii_digit)
                && bytes.get(at + 1).is_some_and(u8::is_ascii_digit))
        {
            return None;
        }
    }
    Some(text.replace('_', ""))
}
