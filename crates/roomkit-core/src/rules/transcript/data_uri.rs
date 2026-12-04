//! A `data:` URI's payload, as the Python implementation's providers write
//! it and read it (`roomkit.providers.utils.to_data_uri` and
//! `parse_data_uri`): standard base64 with its padding written, whitespace
//! and a missing padding repaired when read; percent-encoded octets where
//! the header does not say `;base64` (RFC 2397).

use std::fmt;

/// The standard base64 alphabet.
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// The type a `data:` URI declaring none is read as, with no fallback.
const DEFAULT_TYPE: &str = "image/png";

/// `data` as a base64 `data:` URI of the type `kind`: standard base64 with
/// its padding. Python's `to_data_uri`.
#[must_use]
pub fn to_data_uri(data: &[u8], kind: &str) -> String {
    let mut encoded = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let byte = |at: usize| chunk.get(at).copied().unwrap_or(0);
        let word = u32::from_be_bytes([0, byte(0), byte(1), byte(2)]);
        for position in 0..4 {
            let index = (word >> (18 - 6 * position)) & 0x3f;
            let digit = usize::try_from(index)
                .ok()
                .and_then(|at| ALPHABET.get(at))
                .copied();
            match digit.filter(|_| position <= chunk.len()) {
                Some(digit) => encoded.push(char::from(digit)),
                None => encoded.push('='),
            }
        }
    }
    format!("data:{kind};base64,{encoded}")
}

/// Why a `data:` URI does not read: Python's `ValueError` of
/// `parse_data_uri`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataUriError {
    /// The URL is no `data:` URI.
    NotADataUri,
    /// It carries no payload: none at all, or whitespace alone where it is
    /// base64.
    NoPayload,
    /// Its payload is no base64: a character outside the standard
    /// alphabet (the URL-safe one's `-` and `_` included), or a length no
    /// padding completes.
    NotBase64,
}

impl fmt::Display for DataUriError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotADataUri => "expected a data: URI",
            Self::NoPayload => "data URI carries no payload",
            Self::NotBase64 => "data URI payload is not valid base64",
        })
    }
}

impl std::error::Error for DataUriError {}

/// The media type and the bytes of the `data:` URI `url`, its type the
/// header's, else `fallback`, else `image/png`. The payload is base64 when
/// the header's last parameter is `base64` (in any case, whitespace
/// around it aside), and percent-encoded octets otherwise (RFC 2397):
/// `data:text/plain,a%20b` holds `a b`. In base64, whitespace (an encoder
/// that wrapped its lines) and a missing padding are repaired; anything
/// else is refused. Python's `parse_data_uri`.
///
/// # Errors
///
/// [`DataUriError`] for a URL that is no `data:` URI, carries no payload,
/// or whose base64 payload does not decode.
pub fn parse_data_uri(
    url: &str,
    fallback: Option<&str>,
) -> Result<(String, Vec<u8>), DataUriError> {
    let rest = url.strip_prefix("data:").ok_or(DataUriError::NotADataUri)?;
    let (header, payload) = rest.split_once(',').unwrap_or((rest, ""));
    let (declared, parameters) = header.split_once(';').unwrap_or((header, ""));
    let kind = [Some(declared), fallback]
        .into_iter()
        .flatten()
        .find(|kind| !kind.is_empty())
        .unwrap_or(DEFAULT_TYPE)
        .to_owned();
    if is_base64_marker(parameters) {
        return Ok((kind, base64_payload(payload)?));
    }
    if payload.is_empty() {
        return Err(DataUriError::NoPayload);
    }
    Ok((kind, percent_decoded(payload)))
}

/// Whether the payload of the `data:` URI `url` is base64: its header's
/// last parameter is `base64`, as [`parse_data_uri`] reads it. Python's
/// `is_base64_data_uri`.
#[must_use]
pub(super) fn is_base64_data_uri(url: &str) -> bool {
    let header = url.split_once(',').map_or(url, |(header, _)| header);
    header
        .split_once(';')
        .is_some_and(|(_, parameters)| is_base64_marker(parameters))
}

/// The number of octets the percent-encoded `text` writes, each `%` and
/// two hex digits one, as [`percent_decoded`] reads them, without
/// decoding them.
pub(super) fn percent_decoded_len(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut octets = 0;
    let mut at = 0;
    while at < bytes.len() {
        let escape = bytes.get(at) == Some(&b'%')
            && bytes.get(at + 1).is_some_and(u8::is_ascii_hexdigit)
            && bytes.get(at + 2).is_some_and(u8::is_ascii_hexdigit);
        at += if escape { 3 } else { 1 };
        octets += 1;
    }
    octets
}

/// Whether the last of a header's `parameters` (what follows its type's
/// `;`) is `base64`, as Python's `strip().lower()` reads it.
fn is_base64_marker(parameters: &str) -> bool {
    let last = parameters.rsplit(';').next().unwrap_or_default();
    last.trim_matches(is_space).eq_ignore_ascii_case("base64")
}

/// The bytes of a base64 `payload`, whitespace and a missing padding
/// repaired.
fn base64_payload(payload: &str) -> Result<Vec<u8>, DataUriError> {
    let mut compact: String = payload.chars().filter(|c| !is_space(*c)).collect();
    if compact.is_empty() {
        return Err(DataUriError::NoPayload);
    }
    while !compact.len().is_multiple_of(4) {
        compact.push('=');
    }
    decode(&compact).ok_or(DataUriError::NotBase64)
}

/// The octets `text` percent-encodes, its UTF-8 bytes with each `%` and two
/// hex digits read as the byte they write; a `%` not followed by two stays
/// as written. Python's `urllib.parse.unquote_to_bytes`.
fn percent_decoded(text: &str) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut ahead = bytes.clone();
            let high = ahead.next().and_then(hex_value);
            let low = ahead.next().and_then(hex_value);
            if let (Some(high), Some(low)) = (high, low) {
                decoded.push((high << 4) | low);
                bytes = ahead;
                continue;
            }
        }
        decoded.push(byte);
    }
    decoded
}

/// The value of the hex digit `digit`, in either case.
fn hex_value(digit: u8) -> Option<u8> {
    char::from(digit)
        .to_digit(16)
        .and_then(|value| u8::try_from(value).ok())
}

/// Whether `c` is whitespace as Python's `str.split()` reads it: Unicode's,
/// and the separators U+001C to U+001F, which Python counts and Rust's
/// `char::is_whitespace` does not.
pub(super) fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// The bytes of `text`, standard base64 of a length a multiple of four,
/// at most two `=` closing it; `None` for any other text. Bits past the
/// last whole byte are dropped, as Python's `b64decode` drops them.
fn decode(text: &str) -> Option<Vec<u8>> {
    let digits = text.trim_end_matches('=');
    if !text.len().is_multiple_of(4) || text.len() - digits.len() > 2 {
        return None;
    }
    let mut bytes = Vec::with_capacity(digits.len() * 3 / 4);
    let (mut word, mut bits) = (0_u32, 0_u32);
    for digit in digits.bytes() {
        word = (word << 6) | sextet(digit)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push(u8::try_from((word >> bits) & 0xff).ok()?);
        }
    }
    Some(bytes)
}

/// The six bits a base64 digit stands for.
fn sextet(digit: u8) -> Option<u32> {
    let value = match digit {
        b'A'..=b'Z' => digit - b'A',
        b'a'..=b'z' => digit - b'a' + 26,
        b'0'..=b'9' => digit - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    // Python: tests/test_providers/test_image.py::test_to_data_uri_round_trips
    #[test]
    fn to_data_uri_round_trips() {
        for data in [&b""[..], b"A", b"AB", b"ABC", b"ABC1", b"\x00\xff\x10"] {
            let url = to_data_uri(data, "image/png");
            assert_eq!(
                parse_data_uri(&url, None).ok(),
                (!data.is_empty()).then(|| ("image/png".to_owned(), data.to_vec())),
                "{url}"
            );
        }
    }

    // Python: tests/test_providers/test_image.py::test_parse_data_uri_repairs_whitespace
    #[test]
    fn parse_data_uri_repairs_whitespace() {
        for payload in [
            "QUJDMTIz",
            "QUJD\nMTIz",
            "QUJDMTIz\r\n",
            " QUJD MTIz ",
            "QUJD\u{1f}MTIz",
        ] {
            assert_eq!(
                parse_data_uri(&format!("data:image/png;base64,{payload}"), None),
                Ok(("image/png".to_owned(), b"ABC123".to_vec())),
                "{payload:?}"
            );
        }
    }

    // Python: tests/test_providers/test_image.py::test_parse_data_uri_repairs_missing_padding
    #[test]
    fn parse_data_uri_repairs_missing_padding() {
        for url in [
            "data:image/png;base64,QUJDMQ",
            "data:image/png;base64,QUJDMQ==",
        ] {
            assert_eq!(
                parse_data_uri(url, None),
                Ok(("image/png".to_owned(), b"ABC1".to_vec()))
            );
        }
    }

    // Python: tests/test_providers/test_image.py::test_parse_data_uri_reads_base64_only_where_the_header_says_so
    #[test]
    fn parse_data_uri_reads_base64_only_where_the_header_says_so() {
        for (url, data) in [
            ("data:text/plain,abcd", &b"abcd"[..]),
            (
                "data:text/plain;charset=utf-8,caf%C3%A9%20au%20lait",
                "caf\u{e9} au lait".as_bytes(),
            ),
            ("data:image/png,%89PNG%0D%0A%1A%0A", b"\x89PNG\r\n\x1a\n"),
            ("data:text/plain,not*base64", b"not*base64"),
            ("data:text/plain,100%", b"100%"),
            ("data:text/plain;base64;charset=utf-8,QUJD", b"QUJD"),
            ("data:image/png;name=a.png;base64,QUJD", b"ABC"),
            ("data:image/png;BASE64,QUJD", b"ABC"),
            ("data:image/png; base64 ,QUJD", b"ABC"),
            ("data:image/png;\u{1c}base64\u{1f},QUJD", b"ABC"),
        ] {
            assert_eq!(
                parse_data_uri(url, None).map(|(_, bytes)| bytes),
                Ok(data.to_vec()),
                "{url}"
            );
        }
    }

    // Python's `str.isspace()`, which its `strip()` and `split()` read:
    // every character it counts, and no other.
    #[test]
    fn is_space_is_python_s_whitespace() {
        let python: Vec<u32> = [
            0x09..=0x0d,
            0x1c..=0x20,
            0x85..=0x85,
            0xa0..=0xa0,
            0x1680..=0x1680,
            0x2000..=0x200a,
            0x2028..=0x2029,
            0x202f..=0x202f,
            0x205f..=0x205f,
            0x3000..=0x3000,
        ]
        .into_iter()
        .flatten()
        .collect();
        let rust: Vec<u32> = (0..=0x10_ffff)
            .filter(|&code| char::from_u32(code).is_some_and(is_space))
            .collect();
        assert_eq!(rust, python);
    }

    // Python's `unquote_to_bytes`, past the cases above: an escape in
    // either case, one cut short at the end, and text past ASCII as its
    // UTF-8 bytes.
    #[test]
    fn percent_decoding_reads_as_python_s() {
        for (text, bytes) in [
            ("%e9%C3%a9", &b"\xe9\xc3\xa9"[..]),
            ("a%4", b"a%4"),
            ("a%", b"a%"),
            ("%%41", b"%A"),
            ("%g1", b"%g1"),
            ("caf\u{e9}", "caf\u{e9}".as_bytes()),
        ] {
            assert_eq!(percent_decoded(text), bytes, "{text}");
            assert_eq!(percent_decoded_len(text), bytes.len(), "{text}");
        }
    }

    // Python: tests/test_providers/test_image.py::test_parse_data_uri_takes_the_media_type_from_the_header_then_the_fallback
    #[test]
    fn parse_data_uri_takes_the_media_type_from_the_header_then_the_fallback() {
        let kind = |url: &str, fallback| parse_data_uri(url, fallback).map(|(kind, _)| kind);
        assert_eq!(
            [
                kind("data:image/jpeg;base64,QUJD", Some("image/png")),
                kind("data:;base64,QUJD", Some("image/webp")),
                kind("data:;base64,QUJD", None),
                kind("data:image/png;name=a.png;base64,QUJD", None),
            ],
            [
                Ok("image/jpeg".to_owned()),
                Ok("image/webp".to_owned()),
                Ok("image/png".to_owned()),
                Ok("image/png".to_owned()),
            ]
        );
    }

    // Python: tests/test_providers/test_image.py::test_parse_data_uri_refuses_what_it_cannot_repair
    #[test]
    fn parse_data_uri_refuses_what_it_cannot_repair() {
        let refused = [
            "https://example.com/a.png",
            "data:image/png;base64,",
            "data:image/png;base64,  \n ",
            "data:image/png;base64",
            "data:text/plain,",
            "data:text/plain",
            "data:image/png;base64,not*base64",
            "data:image/png;base64,QUJDM",
            "data:image/png;base64,QUJD-_==",
        ]
        .map(|url| parse_data_uri(url, None).err());
        assert_eq!(
            refused,
            [
                Some(DataUriError::NotADataUri),
                Some(DataUriError::NoPayload),
                Some(DataUriError::NoPayload),
                Some(DataUriError::NoPayload),
                Some(DataUriError::NoPayload),
                Some(DataUriError::NoPayload),
                Some(DataUriError::NotBase64),
                Some(DataUriError::NotBase64),
                Some(DataUriError::NotBase64),
            ]
        );
    }
}
