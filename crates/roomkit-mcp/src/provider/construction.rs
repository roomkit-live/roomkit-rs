//! Construction validates Python's options in source order, without I/O.

use std::collections::HashSet;
use std::time::Duration;

use rmcp::model::ExtensionCapabilities;
use roomkit::model::Metadata;
use serde_json::Value;

use super::{McpToolProviderOptions, Target};
use crate::command::McpCommand;
use crate::protocol::Protocol;
use crate::{McpError, McpHeaders};

pub(super) fn command_at_entry(
    command: &McpCommand,
    environment: Option<&crate::McpEnvironment>,
) -> McpCommand {
    let mut command = command.clone();
    if let Some(environment) = environment {
        for (key, value) in environment.get() {
            command = command.env(key, value);
        }
    }
    command
}

/// How the provider reaches its server and agrees on the MCP revision with
/// it: the transport checked first, the protocol next, then the transport's
/// own options, in Python's order.
pub(super) fn target(
    url: Option<&str>,
    options: &McpToolProviderOptions,
) -> Result<(Target, Protocol), McpError> {
    let stdio = match options.transport.as_str() {
        "stdio" => true,
        "streamable_http" | "sse" => false,
        _ => return Err(invalid("unsupported transport")),
    };
    let protocol = Protocol::new(&options.protocol, options.propagate_trace_context)?;
    let target = if stdio {
        command(url, options)?
    } else {
        http(url, options)?
    };
    Ok((target, protocol))
}

fn command(url: Option<&str>, options: &McpToolProviderOptions) -> Result<Target, McpError> {
    let Some(program) = options
        .command
        .as_ref()
        .filter(|program| !program.is_empty())
    else {
        return Err(McpError::Command {
            reason: "the program is empty".to_owned(),
        });
    };
    if url.is_some_and(|url| !url.is_empty())
        || options
            .headers
            .as_ref()
            .is_some_and(|headers| !headers.get().is_empty())
    {
        return Err(invalid(
            "URL and headers are for HTTP transports, not stdio",
        ));
    }
    let mut command = McpCommand::new(program.clone())
        .args(options.args.clone())
        .connect_timeout(options.connect_timeout.unwrap_or(Duration::from_secs(60)));
    if let Some(cwd) = &options.cwd {
        command = command.current_dir(cwd.clone());
    }
    Ok(Target::Command {
        command,
        environment: options.env.clone(),
    })
}

fn http(url: Option<&str>, options: &McpToolProviderOptions) -> Result<Target, McpError> {
    let Some(url) = url.filter(|url| !url.is_empty()) else {
        return Err(invalid("HTTP transport needs a URL"));
    };
    if options
        .command
        .as_ref()
        .is_some_and(|command| !command.is_empty())
        || !options.args.is_empty()
        || options.env.is_some()
        || options.cwd.is_some()
    {
        return Err(invalid(
            "command, arguments, environment and directory are for stdio",
        ));
    }
    endpoint(url)?;
    let headers = options
        .headers
        .as_ref()
        .map(McpHeaders::get)
        .unwrap_or_default();
    check_headers(&headers)?;
    #[cfg(feature = "http")]
    {
        let retained = if headers.is_empty() {
            McpHeaders::default()
        } else {
            options.headers.clone().unwrap_or_default()
        };
        let legacy = options.transport == "sse";
        if legacy {
            // Python's `DeprecationWarning`, at each construction too.
            tracing::warn!(
                target: "roomkit::mcp",
                "MCP's HTTP+SSE transport is deprecated by the MCP 2026-07-28 revision: \
                 use streamable_http"
            );
        }
        Ok(Target::Url {
            url: url.to_owned(),
            headers: retained,
            timeout: options.connect_timeout.unwrap_or(Duration::from_secs(60)),
            legacy,
        })
    }
    #[cfg(not(feature = "http"))]
    Err(invalid("HTTP transports require the http feature"))
}

fn endpoint(value: &str) -> Result<(), McpError> {
    let parsed = url::Url::parse(value).map_err(|_| invalid("invalid endpoint URL"))?;
    let authority = authority(value);
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || authority.is_empty()
        || authority.contains('@')
        || value.contains('#')
    {
        return Err(invalid(
            "use an HTTP(S) endpoint without URL credentials or a fragment",
        ));
    }
    Ok(())
}

/// The host and the port of the URL `value`, as written: Python's
/// `urlsplit(value).netloc`.
fn authority(value: &str) -> String {
    let clean: String = value
        .trim_start_matches(|character: char| character <= ' ')
        .chars()
        .filter(|character| !matches!(character, '\t' | '\r' | '\n'))
        .collect();
    clean
        .split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .unwrap_or_default()
        .to_owned()
}

/// The server `target` reaches, as a person the host asks reads it: the
/// host's `label` for it, or where it is reached. The URL's host alone, as
/// its path and its query may hold secrets too.
pub(super) fn named(label: Option<&str>, target: &Target) -> String {
    match (label, target) {
        (Some(label), _) => label.to_owned(),
        (None, Target::Command { command, .. }) => command.program(),
        #[cfg(feature = "http")]
        (None, Target::Url { url, .. }) => authority(url),
    }
}

fn check_headers(headers: &[(String, String)]) -> Result<(), McpError> {
    let mut names = HashSet::new();
    for (name, value) in headers {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
        {
            return Err(invalid("invalid header name"));
        }
        let lowered = name.to_ascii_lowercase();
        if lowered.starts_with("mcp-")
            || matches!(
                lowered.as_str(),
                "accept"
                    | "content-type"
                    | "content-length"
                    | "host"
                    | "connection"
                    | "transfer-encoding"
                    | "last-event-id"
                    | "upgrade"
                    | "te"
                    | "trailer"
                    | "proxy-authorization"
            )
        {
            return Err(invalid("header is reserved for the transport"));
        }
        if value.len() > 8192 {
            return Err(invalid("header value exceeds 8192 bytes"));
        }
        if !value
            .bytes()
            .all(|byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
        {
            return Err(invalid("invalid header value"));
        }
        names.insert(lowered);
    }
    if names.len() > 32 {
        return Err(invalid("more than 32 custom headers"));
    }
    Ok(())
}

/// The extensions a host has its client declare, by identifier, with their
/// settings, as the client's capabilities carry them: Python's
/// `checked_client_extensions`. `None` declares none. A JSON value has no
/// key that is no text and no number that is not finite, which Python's
/// refuses in settings.
///
/// # Errors
/// Returns [`McpError::Configuration`] for an identifier that is not
/// `<reverse-DNS prefix>/<name>` (`io.modelcontextprotocol/ui`), or settings
/// that are not an object.
pub(super) fn client_extensions(
    declared: Option<Metadata>,
) -> Result<ExtensionCapabilities, McpError> {
    let mut kept = ExtensionCapabilities::new();
    for (identifier, settings) in declared.unwrap_or_default() {
        if !is_extension_identifier(&identifier) {
            return Err(invalid(
                "an MCP extension identifier is not '<reverse-DNS prefix>/<name>'",
            ));
        }
        let Value::Object(settings) = settings else {
            return Err(invalid("an MCP extension's settings are not an object"));
        };
        kept.insert(identifier, settings);
    }
    Ok(kept)
}

/// Whether `identifier` names an extension (SEP-2133, the grammar of a
/// `_meta` key with its prefix required): dot-separated labels, each
/// starting with a letter and ending with a letter or digit, then `/` and a
/// name that starts and ends alphanumeric.
fn is_extension_identifier(identifier: &str) -> bool {
    let Some((prefix, name)) = identifier.split_once('/') else {
        return false;
    };
    prefix.split('.').all(|label| {
        bounded_by(label, |first| first.is_ascii_alphabetic())
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    }) && bounded_by(name, |first| first.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

/// Whether `part` is not empty, starts with a byte `first` admits and ends
/// with a letter or digit.
fn bounded_by(part: &str, first: impl Fn(u8) -> bool) -> bool {
    match (part.bytes().next(), part.bytes().last()) {
        (Some(start), Some(end)) => first(start) && end.is_ascii_alphanumeric(),
        _ => false,
    }
}

fn invalid(reason: &'static str) -> McpError {
    McpError::Configuration { reason }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Python: tests/tools/test_mcp_questions.py::test_a_server_without_a_label_is_named_by_its_host_alone
    /// A person reads who asks: the host as written, not the URL's path or
    /// query, which may hold a key.
    #[cfg(feature = "http")]
    #[test]
    fn a_server_without_a_label_is_named_by_its_host_alone() {
        for (url, host) in [
            (
                "https://Bank.example:443/mcp?key=secret",
                "Bank.example:443",
            ),
            ("http://127.0.0.1:8080?key=secret", "127.0.0.1:8080"),
        ] {
            let target = http(Some(url), &McpToolProviderOptions::default()).unwrap();
            assert_eq!(named(None, &target), host);
            assert_eq!(named(Some("bank"), &target), "bank");
        }
    }

    // Python: tools/_mcp_wire.py's _EXTENSION_ID, the grammar it fully matches.
    #[test]
    fn an_extension_identifier_is_a_reverse_dns_prefix_and_a_name() {
        for identifier in [
            "io.modelcontextprotocol/ui",
            "com.example/audit",
            "com.example/My_Ext",
            "example/x",
            "a/b",
            "x-1.b2/n_a.m-e",
            "a/0",
        ] {
            assert!(is_extension_identifier(identifier), "{identifier}");
        }
        for identifier in [
            "ui",
            "io.modelcontextprotocol/",
            "/ui",
            "io..example/ui",
            "1io.example/ui",
            "1com.example/x",
            "com.example/x-",
            "io-.example/ui",
            "io.example/ui-",
            "io.example/.ui",
            "io.example/ui/view",
            "io_x.example/ui",
            "io.example/u i",
            "\u{e9}.example/ui",
        ] {
            assert!(!is_extension_identifier(identifier), "{identifier}");
        }
    }
}
