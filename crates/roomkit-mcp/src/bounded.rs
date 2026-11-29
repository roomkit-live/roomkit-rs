//! A server's output over stdio, bounded at a message a line (RFC §21.2).
//!
//! rmcp's line reader drops a line past its bound unread, which leaves the
//! request it answers waiting for its call's bound. This reader sits
//! under it instead: a line within the bound passes whole; one past it
//! never does, and when it answers a request, an error for that request
//! takes its place, which fails the request at once, the connection going
//! on. A line past the bound that answers nothing (a request or a
//! notification of the server's, or no message) is dropped. The Python
//! implementation refuses such a message the same way, once its SDK has
//! read it (`roomkit.tools._mcp_capture.WireCapture`).
//!
//! The line past the bound is read on, never kept: only the top-level
//! members that name it (`id`, `method`) are, as the scan comes to them.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use serde_json::{Value, json};
use tokio::io::{AsyncRead, ReadBuf};

/// How much of the server's output is read at a time.
const CHUNK: usize = 64 * 1024;

/// The JSON-RPC code of the error that stands for a message past the
/// bound: an internal error, as Python's (`mcp.types.INTERNAL_ERROR`).
const INTERNAL_ERROR: i64 = -32603;

/// The longest key the scan keeps: `method`, the longest it reads.
const KEY: usize = 8;

/// The longest id the scan keeps, as JSON; a longer one answers nothing.
const ID: usize = 1024;

/// The words of the error that fails a request answered past `limit`
/// bytes, as Python's.
pub(crate) fn past_the_bound(limit: usize) -> String {
    format!("the server's message exceeded the {limit} byte limit")
}

/// The server's output `inner`, each of its lines within `limit` bytes,
/// its newline aside.
pub(crate) struct Bounded<R> {
    inner: R,
    chunk: Box<[u8]>,
    lines: Lines,
}

impl<R> Bounded<R> {
    pub(crate) fn new(inner: R, limit: usize) -> Self {
        Self {
            inner,
            chunk: vec![0; CHUNK].into_boxed_slice(),
            lines: Lines {
                limit,
                ..Lines::default()
            },
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Bounded<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.lines.hand(out) || this.lines.ended {
                return Poll::Ready(Ok(()));
            }
            let mut read = ReadBuf::new(&mut this.chunk);
            match Pin::new(&mut this.inner).poll_read(cx, &mut read) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    let read = read.filled().len();
                    // A last line with no newline is an incomplete message,
                    // which rmcp drops at the end of its input too.
                    this.lines.ended = read == 0;
                    this.lines
                        .absorb(this.chunk.get(..read).unwrap_or_default());
                }
            }
        }
    }
}

/// The lines read so far: those ready for the transport, and the one being
/// read.
#[derive(Default)]
struct Lines {
    limit: usize,
    /// The line being read, while it is within the bound.
    line: Vec<u8>,
    /// The scan of the line being read, once it passed the bound.
    past: Option<Scan>,
    /// What the transport reads next, whole lines, from `handed` on.
    ready: Vec<u8>,
    handed: usize,
    /// Whether the server's output ended.
    ended: bool,
}

impl Lines {
    /// Hands `out` what is ready; whether there was any.
    fn hand(&mut self, out: &mut ReadBuf<'_>) -> bool {
        let rest = self.ready.get(self.handed..).unwrap_or_default();
        if rest.is_empty() {
            return false;
        }
        let taken = rest.len().min(out.remaining());
        out.put_slice(rest.get(..taken).unwrap_or_default());
        self.handed += taken;
        if self.handed == self.ready.len() {
            // Not the capacity a long line left: a connection keeps it.
            self.ready.clear();
            self.ready.shrink_to(CHUNK);
            self.handed = 0;
        }
        true
    }

    /// Reads `bytes` of the server's output.
    fn absorb(&mut self, bytes: &[u8]) {
        for piece in bytes.split_inclusive(|byte| *byte == b'\n') {
            let (part, ends) = match piece.strip_suffix(b"\n") {
                Some(part) => (part, true),
                None => (piece, false),
            };
            if let Some(scan) = &mut self.past {
                scan.feed(part);
            } else if self.line.len().saturating_add(part.len()) > self.limit {
                let mut scan = Scan::default();
                scan.feed(&self.line);
                scan.feed(part);
                self.line = Vec::new();
                self.past = Some(scan);
            } else {
                self.line.extend_from_slice(part);
            }
            if ends {
                self.end_line();
            }
        }
    }

    /// The line read ends: it is ready whole, or its refusal is.
    fn end_line(&mut self) {
        let line = match self.past.take() {
            Some(scan) => {
                let refusal = scan.refusal(self.limit);
                tracing::warn!(
                    limit = self.limit,
                    answers = refusal.is_some(),
                    "MCP message past the byte limit refused"
                );
                refusal.map(String::into_bytes)
            }
            None => Some(std::mem::take(&mut self.line)),
        };
        if let Some(line) = line {
            self.ready.extend_from_slice(&line);
            self.ready.push(b'\n');
        }
    }
}

/// Where a byte of the line stands against its strings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Text {
    #[default]
    Outside,
    Inside,
    /// Inside, right after a backslash.
    Escaped,
}

/// What a value of the top-level object is the value of.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Member {
    #[default]
    Other,
    Id,
    Method,
}

/// A scan of one JSON line for the members of its top-level object that
/// say what it answers: its `id`, and whether it has a `method`.
#[derive(Default)]
struct Scan {
    depth: usize,
    text: Text,
    /// Whether the line opened an object.
    object: bool,
    /// Whether a key of the top-level object comes next.
    expecting_key: bool,
    /// The key being read, kept up to [`KEY`] bytes.
    key: Option<Vec<u8>>,
    /// The member whose value comes after the next `:`.
    keyed: Member,
    /// The member whose value is being read.
    value: Option<Member>,
    /// The id, as written, up to [`ID`] bytes past which it reads as none.
    id: Vec<u8>,
    method: bool,
}

impl Scan {
    fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.step(byte);
        }
    }

    fn step(&mut self, byte: u8) {
        let at_top = self.depth == 1;
        if self.text != Text::Outside {
            self.string(byte);
            return;
        }
        match byte {
            b'"' => {
                self.text = Text::Inside;
                if at_top && self.expecting_key {
                    self.key = Some(Vec::new());
                } else {
                    self.keep(byte);
                }
            }
            b'{' | b'[' => {
                self.keep(byte);
                self.depth += 1;
                if self.depth == 1 && byte == b'{' {
                    self.object = true;
                    self.expecting_key = true;
                }
            }
            b'}' | b']' => {
                if at_top {
                    self.value = None;
                }
                self.depth = self.depth.saturating_sub(1);
                self.keep(byte);
            }
            b':' if at_top => {
                self.value = Some(self.keyed);
                self.method |= self.keyed == Member::Method;
                if self.keyed == Member::Id {
                    // The last of two ids is the one JSON readers keep.
                    self.id.clear();
                }
            }
            b',' if at_top => {
                self.value = None;
                self.expecting_key = true;
            }
            _ if byte.is_ascii_whitespace() => {}
            _ => self.keep(byte),
        }
    }

    /// A byte within a string: a key's, kept, or the id's.
    fn string(&mut self, byte: u8) {
        let escaped = self.text == Text::Escaped;
        let closing = !escaped && byte == b'"';
        self.text = if !escaped && byte == b'\\' {
            Text::Escaped
        } else {
            Text::Inside
        };
        if let Some(key) = &mut self.key {
            if closing {
                self.keyed = match key.as_slice() {
                    b"id" => Member::Id,
                    b"method" => Member::Method,
                    _ => Member::Other,
                };
                self.key = None;
                self.expecting_key = false;
            } else if key.len() <= KEY {
                key.push(byte);
            }
        } else {
            self.keep(byte);
        }
        if closing {
            self.text = Text::Outside;
        }
    }

    /// `byte`, kept when it is the id's.
    fn keep(&mut self, byte: u8) {
        if self.value == Some(Member::Id) && self.id.len() <= ID {
            self.id.push(byte);
        }
    }

    /// The error that stands for the line, past `limit` bytes, when it
    /// answers a request: a message with an id, a number or a text, and no
    /// method.
    fn refusal(self, limit: usize) -> Option<String> {
        if !self.object || self.method || self.id.len() > ID {
            return None;
        }
        let id: Value = serde_json::from_slice(&self.id).ok()?;
        if !(id.is_number() || id.is_string()) {
            return None;
        }
        let error = json!({ "code": INTERNAL_ERROR, "message": past_the_bound(limit) });
        Some(json!({ "jsonrpc": "2.0", "id": id, "error": error }).to_string())
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;

    /// What the transport reads of `output`, read `step` bytes at a time,
    /// each line bounded at `limit`.
    async fn read(output: &[u8], limit: usize, step: usize) -> String {
        let mut lines = Lines {
            limit,
            ..Lines::default()
        };
        for part in output.chunks(step) {
            lines.absorb(part);
        }
        let mut bounded = Bounded::new(output, limit);
        let mut read = Vec::new();
        bounded.read_to_end(&mut read).await.unwrap();
        assert_eq!(read, lines.ready, "a read whole reads as one in parts");
        String::from_utf8(read).unwrap()
    }

    fn refused(id: &str) -> String {
        format!(
            r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32603,"message":"the server's message exceeded the 40 byte limit"}}}}"#
        )
    }

    #[tokio::test]
    async fn a_line_within_the_bound_passes_whole() {
        let line = r#"{"jsonrpc":"2.0","id":1,"result":{}}"#;
        assert_eq!(
            read(format!("{line}\n").as_bytes(), 40, 3).await,
            format!("{line}\n")
        );
    }

    #[tokio::test]
    async fn an_answer_past_the_bound_is_its_request_s_refusal() {
        let id_first = format!(
            r#"{{"jsonrpc":"2.0","id":7,"result":"{}"}}"#,
            "x".repeat(60)
        );
        let id_last = format!(
            r#"{{"result":{{"id":3,"text":"{}"}},"id":"seven"}}"#,
            "x".repeat(60)
        );
        let twice = format!(r#"{{"id":1,"result":"{}","id":2}}"#, "x".repeat(60));
        let output = format!("{id_first}\n{id_last}\n{twice}\n");
        for step in [1, 5, 1000] {
            assert_eq!(
                read(output.as_bytes(), 40, step).await,
                format!(
                    "{}\n{}\n{}\n",
                    refused("7"),
                    refused(r#""seven""#),
                    refused("2")
                ),
            );
        }
    }

    #[tokio::test]
    async fn a_line_past_the_bound_that_answers_nothing_is_dropped() {
        let request = format!(
            r#"{{"id":1,"method":"ping","params":{{"a":"{}"}}}}"#,
            "x".repeat(60)
        );
        let nested = format!(r#"{{"result":{{"id":9}},"pad":"{}"}}"#, "x".repeat(60));
        let quoted = format!(r#"{{"pad":"\"id\":4 {}","result":1}}"#, "x".repeat(60));
        let output = format!(
            "{request}\n{nested}\n{quoted}\nnot json {}\n",
            "y".repeat(60)
        );
        assert_eq!(read(output.as_bytes(), 40, 7).await, "");
    }

    #[tokio::test]
    async fn the_bound_counts_the_line_without_its_newline() {
        let line = "a".repeat(40);
        assert_eq!(
            read(format!("{line}\n").as_bytes(), 40, 9).await,
            format!("{line}\n")
        );
        assert_eq!(read(format!("{line}b\n").as_bytes(), 40, 9).await, "");
    }
}
