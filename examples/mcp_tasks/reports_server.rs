//! The example's MCP server, of MCP 2026-07-28, over standard input and
//! output: `write_report` runs as a task (the MCP Tasks extension), a month
//! written each time the client asks where it stands, twice a second;
//! `list_reports` says what came of each.

use std::io::{self, BufRead, Write};

use serde_json::{Value, json};

/// A report being written: its place in the list is its task's id.
struct Report {
    months: u64,
    written: u64,
    cancelled: bool,
}

impl Report {
    fn status(&self) -> &'static str {
        if self.cancelled {
            "cancelled"
        } else if self.written < self.months {
            "working"
        } else {
            "completed"
        }
    }

    /// Where the task `id` stands: the members every state of a task has.
    fn state(&self, result_type: &str, id: usize) -> Value {
        json!({
            "resultType": result_type, "taskId": id.to_string(), "status": self.status(),
            "ttlMs": null, "pollIntervalMs": 500,
            "result": (self.status() == "completed").then(|| text(&format!(
                "The report of the last {} months is ready: {} pages.",
                self.months, 14 * self.months
            ))),
        })
    }
}

/// Answers each request until its input closes.
pub(super) fn serve() -> io::Result<()> {
    let mut reports = Vec::new();
    let mut stdout = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let Some(id) = request.get("id") else {
            continue;
        };
        let answer = if let Some(result) = result(&request, &mut reports) {
            json!({"jsonrpc": "2.0", "id": id, "result": result})
        } else {
            let error = json!({"code": -32602, "message": "Invalid params"});
            json!({"jsonrpc": "2.0", "id": id, "error": error})
        };
        writeln!(stdout, "{answer}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// The result of `request`; none for what the server does not serve.
fn result(request: &Value, reports: &mut Vec<Report>) -> Option<Value> {
    let task = || {
        let id = request.pointer("/params/taskId")?.as_str()?;
        id.parse::<usize>().ok()
    };
    let result = match request.get("method")?.as_str()? {
        "server/discover" => json!({
            "supportedVersions": ["2026-07-28"],
            "capabilities": {"tools": {}, "extensions": {"io.modelcontextprotocol/tasks": {}}},
        }),
        "tools/list" => json!({
            "resultType": "complete", "ttlMs": 60_000, "cacheScope": "private",
            "tools": [{
                "name": "write_report", "description": "Write the report of the last months.",
                "inputSchema": {"type": "object", "properties": {"months": {"type": "integer"}}},
            }, {
                "name": "list_reports", "description": "What came of each report.",
                "inputSchema": {"type": "object"},
            }],
        }),
        "tools/call" if request.pointer("/params/name")? == "list_reports" => {
            let each = reports
                .iter()
                .map(|report| format!("{} months: {}", report.months, report.status()));
            text(&each.collect::<Vec<_>>().join(", "))
        }
        "tools/call" => {
            let report = Report {
                months: request.pointer("/params/arguments/months")?.as_u64()?,
                written: 0,
                cancelled: false,
            };
            let given = report.state("task", reports.len());
            reports.push(report);
            given
        }
        "tasks/get" => {
            let id = task()?;
            let report = reports.get_mut(id)?;
            report.written += 1;
            report.state("complete", id)
        }
        "tasks/cancel" => {
            reports.get_mut(task()?)?.cancelled = true;
            json!({"resultType": "complete"})
        }
        _ => return None,
    };
    Some(result)
}

fn text(text: &str) -> Value {
    json!({"resultType": "complete", "content": [{"type": "text", "text": text}]})
}
