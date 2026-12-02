//! A scripted agent's MCP servers (roomkit-specs conformance/README.md,
//! "Scripted agents", `mcp_servers`): each one served in process over
//! streamable HTTP, or as the runner's fixture process over stdio
//! (`process`), and reached through roomkit-mcp's own provider, connected
//! before the run, its tools listed then, and closed after it. A server
//! in process answers a `subscriptions/listen` with an event stream it
//! keeps open, and announces a change of its tools to a client that shook
//! hands in the response of the call that made it.

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::serve::ListenerExt;
use std::path::PathBuf;

use roomkit_ai::{AiTool, ToolEntry, ToolHandler, ToolSource};
use roomkit_mcp::{AsToolHandlerOptions, FromCommandOptions, FromUrlOptions, McpToolProvider};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::processes::ProcessReports;
use crate::run::lock;

#[path = "../../fixtures/mcp_wire.rs"]
mod mcp_wire;

/// The `tools/call` requests a server in process received.
type Calls = Arc<Mutex<Vec<Value>>>;

/// What a server in process serves from: its wire, the calls it received,
/// and its open listen streams, by the id of the request that opened each.
#[derive(Clone)]
struct Served {
    wire: Arc<Mutex<mcp_wire::Wire>>,
    calls: Calls,
    streams: Arc<Mutex<HashMap<String, UnboundedSender<Frame>>>>,
}

/// Where a server's `tools/call` requests and listings are read: in
/// process, or in its fixture process's report.
enum Recorded {
    Memory(Served),
    Report(PathBuf),
}

/// One server: its spec, its provider, the task serving it in process, and
/// its calls.
pub(crate) struct Server {
    spec: Value,
    provider: McpToolProvider,
    task: Option<JoinHandle<()>>,
    calls: Recorded,
}

/// Every setup channel's MCP servers, by channel id, in chain order.
#[derive(Default)]
pub(crate) struct McpServers {
    by_channel: Mutex<HashMap<String, Vec<Arc<Server>>>>,
    calls: Mutex<BTreeMap<String, Vec<Value>>>,
    listings: Mutex<BTreeMap<String, u64>>,
}

impl McpServers {
    /// Starts and connects the servers of each of `channels`, in order.
    pub(crate) async fn connect(
        &self,
        channels: &Value,
        reports: &ProcessReports,
    ) -> Result<(), String> {
        for channel in channels.as_array().into_iter().flatten() {
            let id = channel["id"].as_str().unwrap_or_default();
            let config = channel.get("realtime").unwrap_or(channel);
            for spec in config["mcp_servers"].as_array().into_iter().flatten() {
                let server = serve(spec, reports).await?;
                lock(&self.by_channel)
                    .entry(id.to_owned())
                    .or_default()
                    .push(Arc::new(server));
            }
        }
        Ok(())
    }

    /// The servers of the channel `id`, in chain order.
    pub(crate) fn of(&self, id: &str) -> Vec<Arc<Server>> {
        lock(&self.by_channel).get(id).cloned().unwrap_or_default()
    }

    /// Disconnects every provider and stops its server, keeping what each
    /// labelled one was sent: `expect.mcp_calls`.
    pub(crate) async fn close(&self) {
        let servers: Vec<Arc<Server>> = lock(&self.by_channel)
            .drain()
            .flat_map(|(_, servers)| servers)
            .collect();
        for server in servers {
            server.provider.close().await;
            if let Some(task) = &server.task {
                task.abort();
            }
            if let Some(label) = server.spec["label"].as_str() {
                let (calls, listings) = match &server.calls {
                    Recorded::Memory(served) => {
                        (lock(&served.calls).clone(), lock(&served.wire).listings())
                    }
                    Recorded::Report(path) => (
                        crate::processes::calls(path),
                        crate::processes::listings(path),
                    ),
                };
                lock(&self.calls).insert(label.to_owned(), calls);
                lock(&self.listings).insert(label.to_owned(), listings);
            }
        }
    }

    /// `expect.mcp_calls`, once the servers are closed.
    pub(crate) fn calls(&self) -> BTreeMap<String, Vec<Value>> {
        lock(&self.calls).clone()
    }

    /// `expect.mcp_listings`, once the servers are closed.
    pub(crate) fn listings(&self) -> BTreeMap<String, u64> {
        lock(&self.listings).clone()
    }
}

/// What the agent is given for `servers`, in their order, as each
/// `declare` says: the provider's own definitions as listed when it
/// connected, under their aliases, none, or the provider itself, a tool
/// source the agent reads at the start of each turn (`source`).
pub(crate) fn declared(servers: &[Arc<Server>]) -> Result<Vec<ToolEntry>, String> {
    let mut declared = Vec::new();
    for server in servers {
        let tools = server.provider.get_tools().map_err(|e| e.to_string())?;
        match server.spec["declare"].as_str().unwrap_or("bare") {
            "source" => {
                let source: Arc<dyn ToolSource> = Arc::new(server.provider.clone());
                declared.push(ToolEntry::Source(source));
            }
            "bare" => declared.extend(tools.into_iter().map(ToolEntry::from)),
            "aliases" => {
                let label = server.spec["label"].as_str().unwrap_or_default();
                for tool in tools {
                    let alias = format!("mcp__{label}__{}", tool.name);
                    let named = AiTool::new(alias, tool.description).map_err(|e| e.to_string())?;
                    declared.push(ToolEntry::from(AiTool {
                        parameters: tool.parameters,
                        tags: tool.tags,
                        ..named
                    }));
                }
            }
            _ => {}
        }
    }
    Ok(declared)
}

/// Each server's tool handler, in the chain's order: a tool source's is
/// the agent's to compose.
pub(crate) fn handlers(servers: &[Arc<Server>]) -> Result<Vec<ToolHandler>, String> {
    servers
        .iter()
        .filter(|server| server.spec["declare"] != "source")
        .map(|server| {
            let options = AsToolHandlerOptions {
                gate_discovery: server.spec["gate_discovery"] != false,
            };
            server
                .provider
                .as_tool_handler(options)
                .map_err(|e| e.to_string())
        })
        .collect()
}

/// `spec`'s server, connected: the runner's fixture process when the spec
/// names `process` (its report under the server's label), served in process
/// over HTTP at a port of its own otherwise.
async fn serve(spec: &Value, reports: &ProcessReports) -> Result<Server, String> {
    if let Some(fixture) = spec.get("process") {
        return serve_fixture(spec, fixture, reports).await;
    }
    let served = Served {
        wire: Arc::new(Mutex::new(mcp_wire::Wire::new(spec))),
        calls: Calls::default(),
        streams: Arc::default(),
    };
    let app = Router::new()
        .route("/mcp", any(answer))
        .with_state(served.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| e.to_string())?;
    let url = format!(
        "http://{}/mcp",
        listener.local_addr().map_err(|e| e.to_string())?
    );
    let task = tokio::spawn(async move {
        // Each frame of a listen stream goes out as it is written, ahead of
        // the answer of the call that made it (no Nagle delay).
        let listener = listener.tap_io(|stream| {
            let _set = stream.set_nodelay(true);
        });
        let _served = axum::serve(listener, app).await;
    });
    let options = FromUrlOptions {
        label: spec["label"].as_str().map(str::to_owned),
        propagate_trace_context: spec["propagate_trace_context"] == true,
        protocol: protocol(spec),
        ..FromUrlOptions::default()
    };
    let provider = McpToolProvider::from_url(&url, options).map_err(|e| e.to_string())?;
    if let Err(error) = provider.connect().await {
        task.abort();
        return Err(format!("mcp_servers: {error}"));
    }
    Ok(Server {
        spec: spec.clone(),
        provider,
        task: Some(task),
        calls: Recorded::Memory(served),
    })
}

/// The provider's `protocol`: the spec's, `auto` when absent.
fn protocol(spec: &Value) -> String {
    spec["protocol"].as_str().unwrap_or("auto").to_owned()
}

/// `spec`'s server as the runner's fixture process, started by the
/// provider's public command constructor from the fixture's program and
/// its own arguments, then each of `process`'s `args`.
async fn serve_fixture(
    spec: &Value,
    fixture: &Value,
    reports: &ProcessReports,
) -> Result<Server, String> {
    let label = spec["label"]
        .as_str()
        .ok_or("mcp_servers: process needs a label")?;
    let report = reports.report(label)?;
    let own = json!({ "mode": "mcp", "server": spec, "env": [] });
    let mut args = vec![report.clone().into_os_string(), own.to_string().into()];
    for arg in fixture["args"].as_array().into_iter().flatten() {
        args.push(
            arg.as_str()
                .ok_or("mcp_servers: process args are texts")?
                .into(),
        );
    }
    let options = FromCommandOptions {
        args,
        label: Some(label.to_owned()),
        propagate_trace_context: spec["propagate_trace_context"] == true,
        protocol: protocol(spec),
        ..FromCommandOptions::default()
    };
    let provider = McpToolProvider::from_command(crate::processes::FIXTURE, options)
        .map_err(|e| e.to_string())?;
    provider
        .connect()
        .await
        .map_err(|error| format!("mcp_servers: {error}"))?;
    Ok(Server {
        spec: spec.clone(),
        provider,
        task: None,
        calls: Recorded::Report(report),
    })
}

/// The server's answer to one message (`mcp_wire::Wire::answer`), each
/// `tools/call` recorded first: a listen stream it opens, kept open; what
/// it writes back, one message as JSON, several as an event stream; and
/// each frame for an open listen stream sent on it.
async fn answer(State(served): State<Served>, method: Method, body: Bytes) -> Response {
    if method == Method::DELETE {
        return StatusCode::NO_CONTENT.into_response();
    }
    if method != Method::POST {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let Ok(request) = serde_json::from_slice::<Value>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if request["method"] == "tools/call" {
        let params = &request["params"];
        lock(&served.calls).push(json!({
            "name": params["name"],
            "arguments": params.get("arguments").cloned().unwrap_or_else(|| json!({})),
            "_meta": params.get("_meta").cloned().unwrap_or_else(|| json!({})),
        }));
    }
    let sent = lock(&served.wire).answer(&request);
    let (opened, announced) = stream_frames(&served, &request, sent.streamed, &sent.closed);
    // A change announced on a listen stream goes out before the answer of
    // the call that made it, as it does on a fixture process's one pipe:
    // the answer waits until the stream took it, a second at most.
    for waiting in announced {
        let _taken = tokio::time::timeout(Duration::from_secs(1), waiting).await;
    }
    if let Some(frames) = opened {
        return event_stream(Body::from_stream(Frames(frames)));
    }
    match sent.replies.as_slice() {
        [] => StatusCode::ACCEPTED.into_response(),
        [reply] => ([("content-type", "application/json")], reply.to_string()).into_response(),
        replies => {
            let events: Vec<String> = replies
                .iter()
                .map(|reply| format!("data: {reply}\n\n"))
                .collect();
            event_stream(Body::from(events.concat()))
        }
    }
}

/// Sends each of `streamed` on its listen stream, `request`'s own opened
/// first when it is a listen request, and forgets the streams `closed`:
/// the stream `request` opens, and who waits until each of the others took
/// its frame.
fn stream_frames(
    served: &Served,
    request: &Value,
    streamed: Vec<(Value, Value)>,
    closed: &[Value],
) -> (Option<UnboundedReceiver<Frame>>, Vec<oneshot::Receiver<()>>) {
    let mut streams = lock(&served.streams);
    for closed in closed {
        streams.remove(&closed.to_string());
    }
    let mut opened = None;
    let mut announced = Vec::new();
    for (id, frame) in streamed {
        let key = id.to_string();
        if Some(&id) == request.get("id") && request["method"] == "subscriptions/listen" {
            let (stream, frames) = unbounded_channel();
            let _sent = stream.send((frame, None));
            streams.insert(key, stream);
            opened = Some(frames);
        } else if let Some(stream) = streams.get(&key) {
            let (taken, waiting) = oneshot::channel();
            if stream.send((frame, Some(taken))).is_ok() {
                announced.push(waiting);
            } else {
                streams.remove(&key);
            }
        }
    }
    (opened, announced)
}

/// `body` as an event stream.
fn event_stream(body: Body) -> Response {
    ([("content-type", "text/event-stream")], body).into_response()
}

/// A frame of a listen stream, and who waits until the stream took it.
type Frame = (Value, Option<oneshot::Sender<()>>);

/// The frames of an open listen stream, each an event, until the stream
/// is closed.
struct Frames(UnboundedReceiver<Frame>);

impl futures_core::Stream for Frames {
    type Item = Result<Bytes, std::convert::Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(context).map(|frame| {
            frame.map(|(frame, taken)| {
                if let Some(taken) = taken {
                    let _told = taken.send(());
                }
                Ok(Bytes::from(format!("data: {frame}\n\n")))
            })
        })
    }
}
