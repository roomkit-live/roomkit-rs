//! Python's `urllib.parse.urljoin`, as Python 3.13 writes it: the URI the
//! reference implementation declares a resource of an output schema at,
//! by which it groups the anchors a resource declares (RFC §21.2,
//! [`super::declarations`]).
//!
//! Only the scheme is lowercased, dot segments go only where `urljoin`
//! removes them, and nothing is percent-decoded nor a host normalized. The
//! checks by which `urljoin` raises are not made: a bracketed host that is
//! no IPv6 address, a host that NFKC normalization changes. An identifier
//! they refuse is no URI reference, which the engine refuses as it builds:
//! the schema is invalid in both (`a reference is no URI reference (…)`
//! here, `a reference cannot be read (ValueError)` in Python).

/// The schemes whose URLs resolve a relative reference.
const USES_RELATIVE: [&str; 20] = [
    "", "ftp", "http", "gopher", "nntp", "imap", "wais", "file", "https", "shttp", "mms",
    "prospero", "rtsp", "rtsps", "rtspu", "sftp", "svn", "svn+ssh", "ws", "wss",
];

/// The schemes whose URLs write a network location.
const USES_NETLOC: [&str; 27] = [
    "",
    "ftp",
    "http",
    "gopher",
    "nntp",
    "telnet",
    "imap",
    "wais",
    "file",
    "mms",
    "https",
    "shttp",
    "snews",
    "prospero",
    "rtsp",
    "rtsps",
    "rtspu",
    "rsync",
    "svn",
    "svn+ssh",
    "sftp",
    "nfs",
    "git",
    "git+ssh",
    "ws",
    "wss",
    "itms-services",
];

/// The schemes whose URLs write parameters after the last segment.
const USES_PARAMS: [&str; 16] = [
    "", "ftp", "hdl", "prospero", "http", "imap", "https", "shttp", "rtsp", "rtsps", "rtspu",
    "sip", "sips", "mms", "sftp", "tel",
];

/// A URL's parts, as `urlparse` splits it.
#[derive(Default)]
struct Parts {
    scheme: String,
    netloc: String,
    path: String,
    params: String,
    query: String,
    fragment: String,
}

/// `url` resolved against `base`, as `urljoin(base, url)` resolves it.
pub(super) fn urljoin(base: &str, url: &str) -> String {
    if base.is_empty() {
        return url.to_owned();
    }
    if url.is_empty() {
        return base.to_owned();
    }
    let based = parsed(base, "");
    let mut joined = parsed(url, &based.scheme);
    if joined.scheme != based.scheme || !USES_RELATIVE.contains(&joined.scheme.as_str()) {
        return url.to_owned();
    }
    if USES_NETLOC.contains(&joined.scheme.as_str()) {
        if !joined.netloc.is_empty() {
            return unparsed(&joined);
        }
        joined.netloc.clone_from(&based.netloc);
    }
    if joined.path.is_empty() && joined.params.is_empty() {
        joined.path = based.path;
        joined.params = based.params;
        if joined.query.is_empty() {
            joined.query = based.query;
        }
        return unparsed(&joined);
    }
    joined.path = merged(&based.path, &joined.path);
    unparsed(&joined)
}

/// The path `path` gives against the base path `base`, its dot segments
/// removed, as `urljoin` merges them.
fn merged(base: &str, path: &str) -> String {
    let segments: Vec<&str> = if path.starts_with('/') {
        path.split('/').collect()
    } else {
        let mut directory: Vec<&str> = base.split('/').collect();
        if directory.last() != Some(&"") {
            // The last segment is no directory.
            directory.pop();
        }
        let all: Vec<&str> = directory.into_iter().chain(path.split('/')).collect();
        // Empty segments between the first and the last would write
        // redundant slashes.
        match all.as_slice() {
            [first, middle @ .., last] if !middle.is_empty() => std::iter::once(*first)
                .chain(middle.iter().copied().filter(|segment| !segment.is_empty()))
                .chain(std::iter::once(*last))
                .collect(),
            _ => all,
        }
    };
    let mut resolved = Vec::new();
    for segment in &segments {
        match *segment {
            ".." => {
                resolved.pop();
            }
            "." => {}
            segment => resolved.push(segment),
        }
    }
    if matches!(segments.last(), Some(&("." | ".."))) {
        resolved.push("");
    }
    let path = resolved.join("/");
    if path.is_empty() {
        "/".to_owned()
    } else {
        path
    }
}

/// `url` split as `urlparse(url, scheme)` splits it: `scheme` where it
/// names none.
fn parsed(url: &str, scheme: &str) -> Parts {
    let cleaned: String = url
        .trim_start_matches(|c: char| c <= ' ')
        .chars()
        .filter(|c| !matches!(c, '\t' | '\r' | '\n'))
        .collect();
    let mut parts = Parts {
        scheme: scheme.to_owned(),
        ..Parts::default()
    };
    let mut rest = cleaned.as_str();
    if let Some((named, after)) = rest.split_once(':') {
        let starts = named
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic());
        let written = named
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        if starts && written {
            parts.scheme = named.to_ascii_lowercase();
            rest = after;
        }
    }
    if let Some(after) = rest.strip_prefix("//") {
        let (netloc, after) = after.split_at(after.find(['/', '?', '#']).unwrap_or(after.len()));
        netloc.clone_into(&mut parts.netloc);
        rest = after;
    }
    if let Some((before, fragment)) = rest.split_once('#') {
        fragment.clone_into(&mut parts.fragment);
        rest = before;
    }
    if let Some((before, query)) = rest.split_once('?') {
        query.clone_into(&mut parts.query);
        rest = before;
    }
    rest.clone_into(&mut parts.path);
    if USES_PARAMS.contains(&parts.scheme.as_str()) {
        // The parameters of the last segment.
        let (head, last) = rest.split_at(rest.rfind('/').unwrap_or(0));
        if let Some((before, params)) = last.split_once(';') {
            parts.path = format!("{head}{before}");
            params.clone_into(&mut parts.params);
        }
    }
    parts
}

/// The URL `parts` write, as `urlunparse` writes it.
fn unparsed(parts: &Parts) -> String {
    let mut url = if parts.params.is_empty() {
        parts.path.clone()
    } else {
        format!("{};{}", parts.path, parts.params)
    };
    if !parts.netloc.is_empty() {
        if !url.is_empty() && !url.starts_with('/') {
            url.insert(0, '/');
        }
        url = format!("//{}{url}", parts.netloc);
    } else if url.starts_with("//")
        || (!parts.scheme.is_empty()
            && USES_NETLOC.contains(&parts.scheme.as_str())
            && (url.is_empty() || url.starts_with('/')))
    {
        url = format!("//{url}");
    }
    if !parts.scheme.is_empty() {
        url = format!("{}:{url}", parts.scheme);
    }
    if !parts.query.is_empty() {
        url = format!("{url}?{}", parts.query);
    }
    if !parts.fragment.is_empty() {
        url = format!("{url}#{}", parts.fragment);
    }
    url
}

#[cfg(test)]
mod tests {
    use super::urljoin;

    /// `urljoin(base, url)` as Python 3.13.3 gives it, for each pair.
    const JOINED: [(&str, &str, &str); 77] = [
        ("", "./x", "./x"),
        ("", "x", "x"),
        ("", "a/../x", "a/../x"),
        ("", "http://e.com/a/../x", "http://e.com/a/../x"),
        ("", "HTTP://E.com/x", "HTTP://E.com/x"),
        ("", "%7Ex", "%7Ex"),
        ("", "json-schema:///x", "json-schema:///x"),
        ("", "#f", "#f"),
        ("", "", ""),
        ("https://e.com/s/root.json", "./x", "https://e.com/s/x"),
        ("https://e.com/s/root.json", "x", "https://e.com/s/x"),
        ("https://e.com/s/root.json", "a/../x", "https://e.com/s/x"),
        ("https://e.com/s/root.json", "../../../x", "https://e.com/x"),
        (
            "https://e.com/s/root.json",
            "#f",
            "https://e.com/s/root.json#f",
        ),
        (
            "https://e.com/s/root.json",
            "?q=1",
            "https://e.com/s/root.json?q=1",
        ),
        (
            "https://e.com/s/root.json",
            "x?q#f",
            "https://e.com/s/x?q#f",
        ),
        (
            "https://e.com/s/root.json",
            "//other.com/x",
            "https://other.com/x",
        ),
        (
            "https://e.com/s/root.json",
            "/abs/./x/../y",
            "https://e.com/abs/y",
        ),
        (
            "https://e.com/s/root.json",
            "HTTPS://E.com/x",
            "https://E.com/x",
        ),
        (
            "https://e.com/s/root.json",
            "http://e.com/a/../x",
            "http://e.com/a/../x",
        ),
        ("https://e.com/s/root.json", "https:x", "https://e.com/s/x"),
        ("https://e.com/s/root.json", ".", "https://e.com/s/"),
        ("https://e.com/s/root.json", "..", "https://e.com/"),
        ("https://e.com/s/root.json", "", "https://e.com/s/root.json"),
        ("https://e.com/s/root.json", "x/.", "https://e.com/s/x/"),
        ("https://e.com/s/root.json", "x/..", "https://e.com/s/"),
        ("https://e.com/s/root.json", "%7Ex", "https://e.com/s/%7Ex"),
        ("https://e.com/s/root.json", "~x", "https://e.com/s/~x"),
        ("https://e.com/s/", "x", "https://e.com/s/x"),
        ("https://e.com", "x", "https://e.com/x"),
        ("https://e.com", "#f", "https://e.com#f"),
        ("https://e.com/s/a;p/b", "c;q", "https://e.com/s/a;p/c;q"),
        ("https://e.com/s/root.json;p", "x", "https://e.com/s/x"),
        ("https://e.com/a;p?q", ";x", "https://e.com/;x"),
        ("https://e.com/a;p?q", "?r", "https://e.com/a;p?r"),
        (
            "https://e.com/s/root.json?bq",
            "#f",
            "https://e.com/s/root.json?bq#f",
        ),
        ("https://e.com/a/b", "../..", "https://e.com/"),
        ("https://e.com/a/b", "../../..", "https://e.com/"),
        ("https://e.com/a/b", "./", "https://e.com/a/"),
        ("https://e.com/a/b", "g;x=1/../y", "https://e.com/a/y"),
        ("https://e.com/a//b", "c", "https://e.com/a/c"),
        ("https://e.com/a/b", "c//d", "https://e.com/a/c/d"),
        ("https://e.com/a/", "x:y", "x:y"),
        ("https://e.com/a/", "1x:y", "https://e.com/a/1x:y"),
        ("https://e.com/a/", "\u{e9}", "https://e.com/a/\u{e9}"),
        ("HTTP://E.com/a/b", "c", "http://E.com/a/c"),
        ("http://e.com", "//f.com", "http://f.com"),
        ("http://e.com/a", "//f.com", "http://f.com"),
        ("https://e.com/s/r", " x", "https://e.com/s/x"),
        ("https://e.com/s/r", "x\ty", "https://e.com/s/xy"),
        (" https://e.com/s/r", "x", "https://e.com/s/x"),
        ("file:///a/b", "c", "file:///a/c"),
        ("file:///a/b", "/c", "file:///c"),
        ("root", "../root", "root"),
        ("root", "x", "x"),
        ("a/b", "../../../x", "x"),
        ("a/b/", "c", "a/b/c"),
        ("x", "#n", "x#n"),
        ("/a/b", "c", "/a/c"),
        ("a/b", "/c", "/c"),
        ("a//b", "c", "a/c"),
        ("a", "./", "/"),
        ("a", "b/..", "/"),
        ("a", "//h/x", "//h/x"),
        ("urn:example:root", "x", "x"),
        ("urn:example:root", "#f", "#f"),
        ("urn:x", "urn:y", "urn:y"),
        ("https://e.com/r", "urn:example:x", "urn:example:x"),
        (
            "urn:example:root",
            "urn:example:root#f",
            "urn:example:root#f",
        ),
        ("json-schema:///", "x", "x"),
        ("json-schema:///r", "#f", "#f"),
        ("tag:e.com,2024:r", "x", "x"),
        ("https://e.com/s/r", "HTTPS:x", "https://e.com/s/x"),
        ("https://e.com/s/r", "ws://e.com/x", "ws://e.com/x"),
        ("ws://e.com/a/b", "c", "ws://e.com/a/c"),
        ("mailto:a@e.com", "b", "b"),
        ("https://e.com/s/r", "%2e%2e/x", "https://e.com/s/%2e%2e/x"),
    ];

    #[test]
    fn a_url_joins_as_python_joins_it() {
        let wrong: Vec<String> = JOINED
            .iter()
            .filter(|(base, url, joined)| urljoin(base, url) != *joined)
            .map(|(base, url, joined)| {
                format!("{base:?} {url:?}: {:?}, not {joined:?}", urljoin(base, url))
            })
            .collect();
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
