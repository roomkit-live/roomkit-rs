//! The example's MCP server, of MCP 2026-07-28, over standard input and
//! output: `cancel_order` asks why, with a form, before it cancels an order.

use std::io::{self, BufRead, Write};

use serde_json::{Value, json};

/// Answers each request until its input closes.
pub(super) fn serve() -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let Some(id) = request.get("id") else {
            continue;
        };
        let result = match text(&request, "/method") {
            "server/discover" => json!({
                "supportedVersions": ["2026-07-28"], "capabilities": {"tools": {}},
            }),
            "tools/list" => json!({
                "resultType": "complete", "ttlMs": 60_000, "cacheScope": "private",
                "tools": [{
                    "name": "cancel_order", "description": "Cancel an order.",
                    "inputSchema": {"type": "object", "properties": {"order": {"type": "string"}}},
                }],
            }),
            "tools/call" => cancel_order(&request),
            _ => {
                let error = json!({"code": -32601, "message": "Method not found"});
                writeln!(
                    stdout,
                    "{}",
                    json!({"jsonrpc": "2.0", "id": id, "error": error})
                )?;
                continue;
            }
        };
        writeln!(
            stdout,
            "{}",
            json!({"jsonrpc": "2.0", "id": id, "result": result})
        )?;
        stdout.flush()?;
    }
    Ok(())
}

/// The text at `pointer` in `value`, empty for none.
fn text<'a>(value: &'a Value, pointer: &str) -> &'a str {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// Asks why at the first call, and cancels at the one made again with the
/// reason.
fn cancel_order(request: &Value) -> Value {
    let order = text(request, "/params/arguments/order");
    let Some(answer) = request.pointer("/params/inputResponses/reason") else {
        return json!({
            "resultType": "input_required",
            "inputRequests": {"reason": {"method": "elicitation/create", "params": {
                "message": format!("Why do you cancel order {order}?"),
                "requestedSchema": {
                    "type": "object",
                    "properties": {
                        "reason": {"type": "string", "enum": ["too late", "wrong item", "other"]},
                        "note": {"type": "string", "maxLength": 200},
                    },
                    "required": ["reason"],
                },
            }}},
        });
    };
    let outcome = if text(answer, "/action") == "accept" {
        format!(
            "Order {order} is cancelled ({}).",
            text(answer, "/content/reason")
        )
    } else {
        format!("Order {order} is kept: no reason was given.")
    };
    json!({"resultType": "complete", "content": [{"type": "text", "text": outcome}]})
}
