//! A scripted MCP server's answers (roomkit-specs conformance/README.md,
//! "Scripted agents", `mcp_servers`), shared by the conformance runner's
//! servers in process over HTTP and its fixture process over stdio.
//!
//! It speaks MCP 2026-07-28 to a client that discovers it and the
//! handshake's revision to one that shakes hands, as Python's runner's
//! server (an SDK server) does. A tool's `changes_tools` changes the
//! listing before its call is answered, and a server with `list_changed`
//! announces it: on each `subscriptions/listen` stream that asked for it
//! (2026-07-28), or as `notifications/tools/list_changed` on a handshake's
//! connection. Its listing carries the spec's `ttl_ms` on 2026-07-28.

use serde_json::{Map, Value, json};

/// The revision a discovery agrees on.
const MODERN: &str = "2026-07-28";

/// The `_meta` key naming the revision a 2026-07-28 request speaks.
const PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";

/// The `_meta` key naming the listen stream a frame belongs to.
const SUBSCRIPTION_ID: &str = "io.modelcontextprotocol/subscriptionId";

/// The server a spec describes, as its calls leave it.
pub(crate) struct Wire {
    spec: Value,
    /// The listing as it stands: a call may change it (`changes_tools`).
    tools: Vec<Value>,
    /// The listings asked for from the start (`tools/list` without a cursor).
    listings: u64,
    /// The listen streams open, by the id of the request that opened each.
    listens: Vec<Value>,
}

/// What the server sends for one message.
#[derive(Debug, Default)]
pub(crate) struct Sent {
    /// What it writes back, in order: an earlier revision's announcement on
    /// the connection, then the answer.
    pub(crate) replies: Vec<Value>,
    /// What it writes on its listen streams, each frame with the id of the
    /// stream it goes on: an opening stream's acknowledgment, the
    /// announcements of a change.
    pub(crate) streamed: Vec<(Value, Value)>,
    /// The listen streams the client cancelled.
    pub(crate) closed: Vec<Value>,
}

impl Wire {
    pub(crate) fn new(spec: &Value) -> Self {
        Self {
            spec: spec.clone(),
            tools: spec["tools"].as_array().cloned().unwrap_or_default(),
            listings: 0,
            listens: Vec::new(),
        }
    }

    /// How many times it was asked for its listing from the start.
    pub(crate) fn listings(&self) -> u64 {
        self.listings
    }

    /// What the server sends for `message`: its discovery or its handshake,
    /// its tools as the listing stands, each call answered with the tool's
    /// `returns` or `content`, and its `structured_content`, a result that
    /// says `isError` when the tool's `is_error` is true. It validates
    /// nothing it sends.
    pub(crate) fn answer(&mut self, message: &Value) -> Sent {
        let name = message["method"].as_str().unwrap_or_default();
        let mut sent = Sent::default();
        if name == "notifications/cancelled" {
            let cancelled = &message["params"]["requestId"];
            if let Some(at) = self.listens.iter().position(|id| id == cancelled) {
                sent.closed.push(self.listens.remove(at));
            }
            return sent;
        }
        let Some(id) = message.get("id").cloned() else {
            return sent;
        };
        let modern = message["params"]["_meta"][PROTOCOL_VERSION] == MODERN;
        let result = match name {
            "server/discover" => Some(self.discovered()),
            "initialize" => Some(self.initialized()),
            "tools/list" => Some(self.listed(&message["params"], modern)),
            "tools/call" => Some(self.called(&message["params"], modern, &mut sent)),
            "subscriptions/listen" if self.announces() => {
                let honored = json!({ "toolsListChanged": true });
                let frame = notification(
                    "notifications/subscriptions/acknowledged",
                    &json!({ "notifications": honored, "_meta": { SUBSCRIPTION_ID: id } }),
                );
                sent.streamed.push((id.clone(), frame));
                self.listens.push(id);
                return sent;
            }
            "subscriptions/listen" => None,
            _ => Some(json!({})),
        };
        sent.replies.push(match result {
            Some(mut result) => {
                if modern && let Some(members) = result.as_object_mut() {
                    members.insert("resultType".to_owned(), json!("complete"));
                }
                json!({ "jsonrpc": "2.0", "id": id, "result": result })
            }
            None => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": "Method not found" },
            }),
        });
        sent
    }

    /// Whether the server declares `tools.listChanged` and announces each
    /// change a call makes to its tools.
    fn announces(&self) -> bool {
        self.spec["list_changed"] == true
    }

    /// The server's name for itself: its label when the spec gives no
    /// `server_name`.
    fn server_info(&self) -> Value {
        let label = self.spec["label"].as_str().unwrap_or("scripted");
        json!({ "name": self.spec["server_name"].as_str().unwrap_or(label), "version": "1" })
    }

    /// The tools capability, `listChanged` when it announces its changes.
    fn capabilities(&self) -> Value {
        if self.announces() {
            json!({ "tools": { "listChanged": true } })
        } else {
            json!({ "tools": {} })
        }
    }

    /// The discovery's result: the revision it speaks, its capabilities,
    /// its name in its `_meta` and its `instructions`.
    fn discovered(&self) -> Value {
        let mut result = json!({
            "supportedVersions": [MODERN],
            "capabilities": self.capabilities(),
            "ttlMs": 0,
            "cacheScope": "private",
            "_meta": { "io.modelcontextprotocol/serverInfo": self.server_info() },
        });
        if let Some(instructions) = self.spec.get("instructions") {
            result["instructions"] = instructions.clone();
        }
        result
    }

    /// The handshake's result: its name and its `instructions`.
    fn initialized(&self) -> Value {
        let mut result = json!({
            "protocolVersion": "2025-03-26",
            "capabilities": self.capabilities(),
            "serverInfo": self.server_info(),
        });
        if let Some(instructions) = self.spec.get("instructions") {
            result["instructions"] = instructions.clone();
        }
        result
    }

    /// The listing as it stands, counted when asked for from the start; on
    /// 2026-07-28 it carries the spec's `ttl_ms`.
    fn listed(&mut self, params: &Value, modern: bool) -> Value {
        if params.get("cursor").is_none_or(Value::is_null) {
            self.listings += 1;
        }
        let mut result = json!({ "tools": self.tools.iter().map(listed).collect::<Vec<_>>() });
        if modern {
            result["ttlMs"] = json!(self.spec["ttl_ms"].as_u64().unwrap_or(0));
            result["cacheScope"] = json!("private");
        }
        result
    }

    /// The result of a call, the listing changed first as the tool's
    /// `changes_tools` says, and the change announced.
    fn called(&mut self, params: &Value, modern: bool, sent: &mut Sent) -> Value {
        let called = &params["name"];
        let Some(tool) = self
            .tools
            .iter()
            .find(|tool| &tool["name"] == called)
            .cloned()
        else {
            return json!({
                "content": [{ "type": "text", "text": format!("Unknown tool: {called}") }],
                "isError": true,
            });
        };
        if let Some(changes) = tool.get("changes_tools") {
            self.change(changes);
            if self.announces() {
                self.announce(modern, sent);
            }
        }
        result(&tool)
    }

    /// Applies `changes` to the listing: its additions, then its removals.
    fn change(&mut self, changes: &Value) {
        self.tools
            .extend(changes["add"].as_array().into_iter().flatten().cloned());
        let removed: Vec<&Value> = changes["remove"].as_array().into_iter().flatten().collect();
        self.tools.retain(|tool| !removed.contains(&&tool["name"]));
    }

    /// Announces a change of the tools: on each listen stream on
    /// 2026-07-28, on the connection to a client that shook hands.
    fn announce(&self, modern: bool, sent: &mut Sent) {
        if !modern {
            sent.replies.push(notification(
                "notifications/tools/list_changed",
                &Value::Object(Map::new()),
            ));
            return;
        }
        for id in &self.listens {
            let frame = notification(
                "notifications/tools/list_changed",
                &json!({ "_meta": { SUBSCRIPTION_ID: id } }),
            );
            sent.streamed.push((id.clone(), frame));
        }
    }
}

/// A notification of `method` with `params`.
fn notification(method: &str, params: &Value) -> Value {
    json!({ "jsonrpc": "2.0", "method": method, "params": params })
}

/// A tool of the spec as the server lists it.
fn listed(tool: &Value) -> Value {
    let mut listed = json!({
        "name": tool["name"],
        "inputSchema": tool.get("input_schema").cloned().unwrap_or_else(|| json!({ "type": "object" })),
    });
    if let Some(description) = tool.get("description") {
        listed["description"] = description.clone();
    }
    if let Some(schema) = tool.get("output_schema") {
        listed["outputSchema"] = schema.clone();
    }
    listed
}

/// The result of a call of `tool`.
fn result(tool: &Value) -> Value {
    let content = match tool["content"].as_array() {
        Some(blocks) => blocks.iter().map(block).collect(),
        None => vec![json!({ "type": "text", "text": tool["returns"] })],
    };
    let mut result = json!({ "content": content, "isError": tool["is_error"] == true });
    if let Some(structured) = tool.get("structured_content") {
        result["structuredContent"] = structured.clone();
    }
    result
}

/// A content block as the scenario writes it, its shorthands written out:
/// `text_chars` n characters `x`, `data_chars` n characters `A`.
fn block(block: &Value) -> Value {
    let mut written = block.clone();
    let Some(map) = written.as_object_mut() else {
        return written;
    };
    if let Some(count) = map
        .shift_remove("text_chars")
        .and_then(|count| count.as_u64())
    {
        map.insert("text".to_owned(), json!("x".repeat(length(count))));
    }
    if let Some(count) = map
        .shift_remove("data_chars")
        .and_then(|count| count.as_u64())
    {
        map.insert("data".to_owned(), json!("A".repeat(length(count))));
    }
    written
}

fn length(count: u64) -> usize {
    usize::try_from(count).unwrap_or(usize::MAX)
}
