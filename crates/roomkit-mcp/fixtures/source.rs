//! A server whose tools change, for a provider read as a tool source:
//! Python's server of `tests/test_mcp_tool_source.py`. It speaks MCP
//! 2026-07-28 and counts the listings and the listen requests it receives.
//!
//! `--source <json>`: `ttl_ms`, the `ttlMs` its listing carries (0 when
//! absent); `listen`, `"serve"` to serve `subscriptions/listen`, `"refuse"`
//! to refuse it with an error, absent to declare no `tools.listChanged`.
//!
//! Its tools: `grow` adds the tool its `name` argument names and announces
//! it on every open stream, `grow_silently` adds it unannounced;
//! `fail_listing` fails every listing until `mend_listing`; `slow_listing`
//! sends each later listing 300 ms after taking it; `drop_stream` cancels
//! the last stream, as a server does that drops it; `hang_up` ends every
//! stream with its final result; `count` answers the listings and the
//! listen requests received so far; `crash` exits at once.

use std::io::{self, BufRead, Write};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::{Value, json};

/// Where the server writes, one message per line, from its reading loop
/// and from a late listing's thread.
#[derive(Clone)]
struct Out(Arc<Mutex<io::Stdout>>);

impl Out {
    fn send(&self, message: &Value) {
        let stdout = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut stdout = stdout.lock();
        let _written = writeln!(stdout, "{message}").and_then(|()| stdout.flush());
    }
}

/// What the server holds as calls change it.
struct State {
    names: Vec<String>,
    listings: u64,
    listens: u64,
    failing: bool,
    slow: bool,
    /// The ids of the listen streams open.
    streams: Vec<Value>,
}

const SUBSCRIPTION_ID: &str = "io.modelcontextprotocol/subscriptionId";

pub(super) fn serve(spec: &str) {
    let Ok(spec) = serde_json::from_str::<Value>(spec) else {
        return;
    };
    let out = Out(Arc::new(Mutex::new(io::stdout())));
    let names = [
        "a",
        "grow",
        "grow_silently",
        "fail_listing",
        "mend_listing",
        "slow_listing",
        "drop_stream",
        "hang_up",
        "count",
        "crash",
    ];
    let mut state = State {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        listings: 0,
        listens: 0,
        failing: false,
        slow: false,
        streams: Vec::new(),
    };
    for line in io::stdin().lock().lines().map_while(Result::ok) {
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = message["method"].as_str().unwrap_or_default();
        if method == "notifications/cancelled" {
            let cancelled = &message["params"]["requestId"];
            state.streams.retain(|id| id != cancelled);
            continue;
        }
        let Some(id) = message.get("id").cloned() else {
            continue;
        };
        let answer = match method {
            "server/discover" => Ok(discovered(&spec)),
            "tools/list" => match listing(&spec, &mut state) {
                Some(listed) if state.slow => {
                    // The listing is taken now, then sent once the delay
                    // is over.
                    let out = out.clone();
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(300));
                        out.send(&json!({ "jsonrpc": "2.0", "id": id, "result": listed }));
                    });
                    continue;
                }
                Some(listed) => Ok(listed),
                None => Err((-32603, "listing unavailable")),
            },
            "tools/call" => Ok(call(&message["params"], &mut state, &out)),
            "subscriptions/listen" => match spec["listen"].as_str() {
                Some("serve") => {
                    state.listens += 1;
                    state.streams.push(id.clone());
                    out.send(&json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/subscriptions/acknowledged",
                        "params": {
                            "notifications": { "toolsListChanged": true },
                            "_meta": { SUBSCRIPTION_ID: id },
                        },
                    }));
                    continue;
                }
                Some(_) => {
                    state.listens += 1;
                    Err((-32600, "not listening"))
                }
                None => Err((-32601, "Method not found")),
            },
            _ => Err((-32601, "Method not found")),
        };
        out.send(&match answer {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err((code, words)) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": code, "message": words },
            }),
        });
    }
}

/// The discovery: 2026-07-28, `tools.listChanged` when it serves or
/// refuses `subscriptions/listen`.
fn discovered(spec: &Value) -> Value {
    json!({
        "supportedVersions": ["2026-07-28"],
        "capabilities": { "tools": { "listChanged": spec.get("listen").is_some() } },
        "resultType": "complete",
        "ttlMs": 0,
        "cacheScope": "private",
        "_meta": { "io.modelcontextprotocol/serverInfo": { "name": "source", "version": "1" } },
    })
}

/// The listing as it stands, counted; none while listings fail.
fn listing(spec: &Value, state: &mut State) -> Option<Value> {
    state.listings += 1;
    if state.failing {
        return None;
    }
    let tools: Vec<Value> = state
        .names
        .iter()
        .map(|name| json!({ "name": name, "inputSchema": { "type": "object" } }))
        .collect();
    Some(json!({
        "tools": tools,
        "ttlMs": spec["ttl_ms"].as_u64().unwrap_or(0),
        "cacheScope": "private",
        "resultType": "complete",
    }))
}

/// A call of one of its tools, answered with the counts so far.
fn call(params: &Value, state: &mut State, out: &Out) -> Value {
    match params["name"].as_str().unwrap_or_default() {
        name @ ("grow" | "grow_silently") => {
            let added = params["arguments"]["name"].as_str().unwrap_or("b");
            state.names.push(added.to_owned());
            if name == "grow" {
                for id in &state.streams {
                    out.send(&json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/tools/list_changed",
                        "params": { "_meta": { SUBSCRIPTION_ID: id } },
                    }));
                }
            }
        }
        "crash" => std::process::exit(1),
        "slow_listing" => state.slow = true,
        "fail_listing" => state.failing = true,
        "mend_listing" => state.failing = false,
        "drop_stream" => {
            if let Some(id) = state.streams.pop() {
                out.send(&json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/cancelled",
                    "params": { "requestId": id },
                }));
            }
        }
        "hang_up" => {
            for id in state.streams.drain(..) {
                out.send(&json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "resultType": "complete", "_meta": { SUBSCRIPTION_ID: id } },
                }));
            }
        }
        _ => {}
    }
    let text = json!({ "listings": state.listings, "listens": state.listens }).to_string();
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false,
        "resultType": "complete",
    })
}
