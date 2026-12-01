//! A server's tools, listed when it connects and again when a tool source
//! finds the listing stale (RFC §21.2): every page its cursor leads to,
//! within bounds, each tool a definition the model can be handed, a tool an
//! MCP App alone calls kept apart from the model's.
//!
//! Each page is read off the wire, as Python's provider reads it: rmcp's
//! model of a listing would refuse a page whose cache hints a 2026-07-28
//! server writes outside that revision's values, and its own reading of
//! `x-mcp-header` would leave out tools Python's SDK keeps.

use roomkit::model::Metadata;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use std::future::Future;

use rmcp::model::{ClientRequest, CustomRequest, ListToolsResult, ServerResult, Tool};
use rmcp::service::{Peer, RoleClient, ServiceError};
use roomkit_ai::AiTool;
use serde_json::Value;

use crate::error::McpError;
use crate::output_schema::OutputSchema;
use crate::param_headers::{self, HeaderMap};
use crate::raw::Capture;
use crate::texts::{bounded_message, bounded_text};

/// The most pages of `tools/list` read: a bound on a server whose cursor
/// never ends, far above any real catalogue, as the reference
/// implementation reads.
pub(crate) const PAGE_LIMIT: usize = 1000;

/// The most tools a server's listing keeps, a tool an MCP App alone calls
/// counted.
pub(crate) const TOOL_LIMIT: usize = 512;

/// The longest tool name kept, in characters: the longest a vendor accepts.
pub(crate) const NAME_LIMIT: usize = 128;

/// The longest tool description kept, in characters: a longer one is cut,
/// at a word.
pub(crate) const DESCRIPTION_LIMIT: usize = 4096;

/// The largest parameter schema kept, serialized, in bytes: a tool with a
/// larger one is left out.
pub(crate) const SCHEMA_LIMIT: usize = 32 * 1024;

/// Which tools of the server a provider keeps, by name.
pub(crate) type ToolFilter = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// The members of a 2026-07-28 result the listing does not read: its
/// envelope, which Python's provider leaves out of its reading too.
const ENVELOPE: [&str; 3] = ["resultType", "ttlMs", "cacheScope"];

/// Every tool the server lists that `filter` admits, following its cursor
/// (RFC §21.2), each one a definition, in the order listed: the filter
/// chooses before the bound counts, as Python filters the listing it reads.
/// The names a definition gives an MCP App alone are read from every tool
/// of the pages read, whatever the filter says. Past [`TOOL_LIMIT`] kept
/// tools the pages are still read, the catalogue bounded.
/// On a 2026-07-28 connection a tool whose `x-mcp-header` annotations are
/// invalid is left out first, with a warning, and the capture keeps what
/// each other tool mirrors into headers. The reading stops where it stands,
/// with a warning naming the server, at a page that brings nothing new (an
/// empty page that still carries a cursor, a cursor handed out twice), or
/// past [`PAGE_LIMIT`] pages.
///
/// # Errors
///
/// Returns [`McpError::Listing`] when a page's request fails, or a page is
/// no listing.
pub(crate) async fn tools(
    peer: &Peer<RoleClient>,
    capture: &Capture,
    program: &str,
    filter: Option<&ToolFilter>,
) -> Result<Listed, McpError> {
    tools_by(
        |request| peer.send_request(request),
        capture,
        program,
        filter,
    )
    .await
}

/// [`tools`], each page's request sent by `send`.
///
/// The listing records the least `ttlMs` of its pages, and the
/// announcements the server had made before it was asked for (RFC §21.2).
///
/// # Errors
///
/// As [`tools`].
pub(crate) async fn tools_by<F, Sent>(
    send: F,
    capture: &Capture,
    program: &str,
    filter: Option<&ToolFilter>,
) -> Result<Listed, McpError>
where
    F: Fn(ClientRequest) -> Sent,
    Sent: Future<Output = Result<ServerResult, ServiceError>>,
{
    let announcements = capture.announcements();
    let mut ttl_ms: Option<u64> = None;
    let modern = capture.modern();
    let mut kept = Catalogue::new(program);
    let mut seen: HashSet<String> = HashSet::new();
    let mut cursor: Option<String> = None;
    // Past the bound the catalogue keeps, pages are still read: every listed
    // tool is noted, so a tool for its MCP App alone stays refused wherever
    // the server lists it, as Python reads the whole listing.
    let mut full = false;
    for _ in 0..PAGE_LIMIT {
        let (page, ttl) = page(&send, capture, cursor.take())
            .await
            .map_err(|message| McpError::Listing {
                program: program.to_owned(),
                message: bounded_message(&message),
            })?;
        // A listing is as fresh as its least fresh page.
        ttl_ms = Some(ttl_ms.map_or(ttl, |least| least.min(ttl)));
        let brought = !page.tools.is_empty();
        if modern {
            capture.keep_tool_headers(mirrored(&page.tools));
        }
        let listed = page
            .tools
            .iter()
            .filter(|tool| !modern || well_headed(tool, program));
        for tool in listed {
            kept.note(tool);
            kept.keep_output_schema(tool);
            if !full && filter.is_none_or(|admits| admits(tool.name.as_ref())) {
                full = !kept.take(tool);
            }
        }
        let Some(next) = page.next_cursor.filter(|cursor| !cursor.is_empty()) else {
            return Ok(kept.listed(ttl_ms.unwrap_or(0), announcements));
        };
        if !brought || !seen.insert(next.clone()) {
            break;
        }
        cursor = Some(next);
    }
    tracing::warn!(
        target: "roomkit::mcp",
        server = program,
        tools = kept.names.len(),
        "an MCP server pages tools/list without end; the tools read are kept"
    );
    Ok(kept.listed(ttl_ms.unwrap_or(0), announcements))
}

/// One page of `tools/list`, after `cursor`, sent by `send` and read off
/// the wire: its envelope left out, the rest read as rmcp models a
/// listing; and its `ttlMs`.
async fn page<F, Sent>(
    send: &F,
    capture: &Capture,
    cursor: Option<String>,
) -> Result<(ListToolsResult, u64), String>
where
    F: Fn(ClientRequest) -> Sent,
    Sent: Future<Output = Result<ServerResult, ServiceError>>,
{
    let params = cursor.map(|cursor| Metadata::from_iter([("cursor".into(), cursor.into())]));
    let params = if capture.propagates() {
        crate::trace::stamped(params, &crate::trace::host_context())
    } else {
        params
    };
    let ticket = capture.ticket();
    let mut request = CustomRequest::new("tools/list", params.clone().map(Value::Object));
    request.extensions.insert(ticket.marker(params));
    send(ClientRequest::CustomRequest(request))
        .await
        .map_err(|error| failure_words(&error))?;
    let Some(Value::Object(mut result)) = ticket.take() else {
        return Err("expected an MCP result object".to_owned());
    };
    let ttl = crate::freshness::listing_ttl_ms(&result);
    result.retain(|name, _| !ENVELOPE.contains(&name.as_str()));
    serde_json::from_value(Value::Object(result))
        .map(|page| (page, ttl))
        .map_err(|error| error.to_string())
}

/// What a page's request failed with, in Python's SDK's words for a
/// connection that closed: `Connection closed`.
fn failure_words(error: &ServiceError) -> String {
    if matches!(error, ServiceError::TransportClosed) {
        return "Connection closed".to_owned();
    }
    error.to_string()
}

/// Whether `tool`'s `x-mcp-header` annotations are valid, as MCP
/// 2026-07-28 requires of a tool a client keeps: one whose are not is left
/// out, with a warning.
fn well_headed(tool: &Tool, program: &str) -> bool {
    let schema = Value::Object(tool.input_schema.as_ref().clone());
    let Some(reason) = param_headers::invalid(&schema) else {
        return true;
    };
    tracing::warn!(
        target: "roomkit::mcp",
        server = program,
        tool = %bounded_message(tool.name.as_ref()),
        reason,
        "an MCP tool is left out: invalid x-mcp-header"
    );
    false
}

/// What each tool of a page whose call mirrors an argument into a header
/// mirrors, by tool, a later listing of a name over an earlier one, as
/// Python's SDK keeps the tools it is shown.
fn mirrored(tools: &[Tool]) -> Vec<(String, HeaderMap)> {
    tools
        .iter()
        .filter_map(|tool| {
            let schema = Value::Object(tool.input_schema.as_ref().clone());
            param_headers::headed(&schema)
                .then(|| (tool.name.to_string(), param_headers::header_map(&schema)))
        })
        .collect()
}

/// A catalogue read off the server: the tools a model may be offered, the
/// names of those an MCP App alone calls, the metadata of every tool kept,
/// the output schema of every tool listed with one; and what says when it
/// is stale (RFC §21.2), its pages' least `ttlMs` and the announcements the
/// server had made before it was asked for.
#[derive(Default)]
pub(crate) struct Listed {
    pub(crate) tools: Vec<AiTool>,
    pub(crate) app_only: HashSet<String>,
    pub(crate) metadata: BTreeMap<String, Metadata>,
    pub(crate) output_schemas: HashMap<String, Arc<OutputSchema>>,
    pub(crate) ttl_ms: u64,
    pub(crate) announcements: u64,
}

/// The tools kept so far: those a model may be offered and the names of
/// every tool kept; the names a definition listed gives an MCP App alone,
/// and the output schemas of the tools listed, kept or not.
struct Catalogue<'a> {
    program: &'a str,
    tools: Vec<AiTool>,
    names: HashSet<String>,
    metadata: BTreeMap<String, Metadata>,
    app_only: HashSet<String>,
    output_schemas: HashMap<String, Arc<OutputSchema>>,
}

impl<'a> Catalogue<'a> {
    fn new(program: &'a str) -> Self {
        Self {
            program,
            tools: Vec::new(),
            names: HashSet::new(),
            metadata: BTreeMap::new(),
            app_only: HashSet::new(),
            output_schemas: HashMap::new(),
        }
    }

    /// What the catalogue kept, as the connection holds it, a listing
    /// carrying `ttl_ms` asked for after `announcements`.
    fn listed(self, ttl_ms: u64, announcements: u64) -> Listed {
        Listed {
            tools: self.tools,
            app_only: self.app_only,
            metadata: self.metadata,
            output_schemas: self.output_schemas,
            ttl_ms,
            announcements,
        }
    }

    /// Notes whether the definition `tool` gives its name to an MCP App
    /// alone (MCP Apps' `ui.visibility`): no tool handler serves such a name
    /// unless the model is offered a definition of it, whatever the filter
    /// says. Python's `_apps_alone`.
    fn note(&mut self, tool: &Tool) {
        if !surfaced_to_model(tool.meta.as_ref().map(|meta| &meta.0)) {
            self.app_only.insert(tool.name.to_string());
        }
    }

    /// Keeps the output schema `tool` was listed with, if it was listed
    /// with one, whatever the filter, the bound or the model say: a host
    /// calls a tool no model is offered (an MCP App's own) and its results
    /// are checked all the same (RFC §21.2). A name listed twice keeps the
    /// first schema it was listed with. Python's `_keep_listing`.
    fn keep_output_schema(&mut self, tool: &Tool) {
        if let Some(schema) = &tool.output_schema {
            self.output_schemas
                .entry(tool.name.to_string())
                .or_insert_with(|| Arc::new(OutputSchema::new(Value::Object((**schema).clone()))));
        }
    }

    /// Keeps `tool` if it can be handed to a model and its name is not
    /// listed already (RFC §21.1 "One tool per name"), with its `_meta`;
    /// whether the catalogue takes more. A tool an MCP App alone calls is
    /// kept for its `_meta` and offered to no model: the host's to relay.
    fn take(&mut self, tool: &Tool) -> bool {
        if self.names.len() == TOOL_LIMIT {
            tracing::warn!(
                target: "roomkit::mcp",
                server = self.program,
                kept = TOOL_LIMIT,
                "an MCP server lists more tools than are kept"
            );
            return false;
        }
        let name = tool.name.as_ref();
        if self.names.contains(name) {
            self.left_out(name, "its name is listed already");
            return true;
        }
        let Some(definition) = self.definition(tool) else {
            return true;
        };
        let meta = tool.meta.as_ref().map(|meta| &meta.0);
        if surfaced_to_model(meta) {
            self.tools.push(definition);
        }
        if let Some(meta) = meta {
            self.metadata.insert(name.to_owned(), meta.clone());
        }
        self.names.insert(name.to_owned());
        true
    }

    /// Warns, naming the server, that the tool `name` is left out, and why.
    fn left_out(&self, name: &str, why: &str) {
        tracing::warn!(
            target: "roomkit::mcp",
            server = self.program,
            tool = %bounded_message(name),
            why,
            "an MCP tool is left out"
        );
    }

    /// `tool` as the model is handed it, or none, with a warning naming the
    /// server, for a tool no model can be handed: a name no vendor accepts
    /// (RFC §6.7: a loader of tools defined elsewhere skips it and keeps
    /// the others) or longer than [`NAME_LIMIT`], or a schema larger than
    /// [`SCHEMA_LIMIT`]. Its description is cut at [`DESCRIPTION_LIMIT`]
    /// characters.
    fn definition(&self, tool: &Tool) -> Option<AiTool> {
        let name = tool.name.as_ref();
        let skip = |why: &str| {
            self.left_out(name, why);
            None
        };
        if !is_tool_name(name) {
            return skip("no vendor accepts its name");
        }
        let parameters = Value::Object(tool.input_schema.as_ref().clone());
        if serde_json::to_string(&parameters).map_or(true, |schema| schema.len() > SCHEMA_LIMIT) {
            return skip("its parameters' schema is too large");
        }
        let description = tool.description.as_deref().unwrap_or_default();
        if description.chars().count() > DESCRIPTION_LIMIT {
            tracing::warn!(
                target: "roomkit::mcp",
                server = self.program,
                tool = name,
                kept = DESCRIPTION_LIMIT,
                "an MCP tool's description is cut"
            );
        }
        let tags = published_tags(tool);
        AiTool::new(name, bounded_text(description, DESCRIPTION_LIMIT))
            .ok()
            .map(|tool| AiTool {
                parameters,
                tags,
                ..tool
            })
    }
}

/// The tags a server published for `tool`, which `FastMCP` writes in its
/// `_meta.fastmcp.tags`: what lets `find_tools` meet a tool across languages
/// (RFC §6.4). Python's `_definition`.
fn published_tags(tool: &Tool) -> Vec<String> {
    tool.meta
        .as_ref()
        .and_then(|meta| meta.0.get("fastmcp"))
        .and_then(|fastmcp| fastmcp.get("tags"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// Whether a tool listed with `meta` may be offered to a model (MCP Apps):
/// not when its `ui.visibility` is a list naming no `"model"`, a tool its
/// app alone calls. A tool without one, or with one that is no list, has the
/// default, `["model", "app"]`. Python's `surfaced_to_model`.
fn surfaced_to_model(meta: Option<&Metadata>) -> bool {
    meta.and_then(|meta| meta.get("ui"))
        .and_then(|ui| ui.get("visibility"))
        .and_then(Value::as_array)
        .is_none_or(|visibility| visibility.iter().any(|surface| surface == "model"))
}

/// Whether some vendor accepts `name` for a tool (RFC §6.7): letters,
/// digits, `_`, `.`, `:` and `-`, and at most [`NAME_LIMIT`] of them.
fn is_tool_name(name: &str) -> bool {
    name.len() <= NAME_LIMIT && roomkit_ai::some_vendor_accepts_tool_name(name)
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    /// A tool as a server lists it, its `_meta` as written.
    fn tool(meta: &Value) -> Tool {
        serde_json::from_value(json!({
            "name": "search",
            "inputSchema": { "type": "object" },
            "_meta": meta,
        }))
        .unwrap()
    }

    // Python: tools/mcp.py's _definition(): FastMCP's _meta.fastmcp.tags
    #[test]
    fn a_tool_s_tags_are_what_fastmcp_published() {
        let tagged = tool(&json!({ "fastmcp": { "tags": ["send", "message"] } }));
        assert_eq!(published_tags(&tagged), ["send", "message"]);
        let other = tool(&json!({ "other": { "tags": ["send"] } }));
        assert_eq!(published_tags(&other), Vec::<String>::new());
    }

    // Python: tests/test_mcp_listing.py::test_a_tag_a_server_wrote_badly_costs_it_no_tool
    #[test]
    fn a_tag_a_server_wrote_badly_costs_it_no_tool() {
        for (meta, tags) in [
            (json!({ "fastmcp": { "tags": [1, "send"] } }), vec!["send"]),
            (json!({ "fastmcp": { "tags": "send" } }), Vec::new()),
            (json!({ "fastmcp": { "tags": null } }), Vec::new()),
            (json!({ "fastmcp": "send" }), Vec::new()),
            (json!({ "fastmcp": null }), Vec::new()),
        ] {
            assert_eq!(published_tags(&tool(&meta)), tags, "{meta}");
        }
    }

    // Python: tools/_mcp_wire.py's surfaced_to_model(): MCP Apps' visibility,
    // the default for one that is no list
    #[test]
    fn a_tool_for_its_app_alone_is_not_surfaced_to_the_model() {
        for (meta, surfaced) in [
            (json!({}), true),
            (
                json!({ "ui": { "resourceUri": "ui://board/view.html" } }),
                true,
            ),
            (json!({ "ui": { "visibility": ["model"] } }), true),
            (json!({ "ui": { "visibility": ["app", "model"] } }), true),
            (json!({ "ui": { "visibility": "app" } }), true),
            (json!({ "ui": { "visibility": null } }), true),
            (json!({ "ui": "app" }), true),
            (json!({ "ui": { "visibility": ["app"] } }), false),
            (json!({ "ui": { "visibility": [] } }), false),
            (json!({ "ui": { "visibility": ["Model", 1] } }), false),
        ] {
            assert_eq!(surfaced_to_model(meta.as_object()), surfaced, "{meta}");
        }
        assert!(surfaced_to_model(None));
    }

    // Python: tools/mcp.py's _catalogue() and _apps_alone(): a tool for its
    // app alone is checked as any other and counted under the bound, kept for
    // its _meta; a name any definition gives the app is noted, kept or not
    #[test]
    fn a_tool_for_its_app_alone_is_kept_apart_from_the_model_s() {
        let app_only = json!({ "ui": { "visibility": ["app"] } });
        let listed = |name: &str, meta: &Value| -> Tool {
            serde_json::from_value(json!({
                "name": name, "inputSchema": { "type": "object" }, "_meta": meta,
            }))
            .unwrap()
        };
        let mut catalogue = Catalogue::new("server");
        let mut offer = |tool: Tool| {
            catalogue.note(&tool);
            catalogue.take(&tool)
        };
        assert!(offer(listed("board", &json!({}))));
        // A name no vendor accepts is no tool's, the app's included.
        assert!(offer(listed("move card", &app_only)));
        assert!(offer(listed("app_1", &app_only)));
        // One tool per name, whoever may call it.
        assert!(offer(listed("app_1", &json!({}))));
        assert!(offer(listed("board", &app_only)));
        for index in 2..TOOL_LIMIT {
            assert!(offer(listed(&format!("app_{index}"), &app_only)));
        }
        assert!(!offer(listed("late", &json!({}))));
        catalogue.note(&listed("past_the_bound", &app_only));
        let kept = catalogue.listed(0, 0);
        let offered: Vec<&str> = kept.tools.iter().map(|tool| tool.name.as_str()).collect();
        assert_eq!(offered, ["board"]);
        assert_eq!(kept.metadata.len(), TOOL_LIMIT);
        assert_eq!(kept.metadata["app_1"], *app_only.as_object().unwrap());
        assert!(!kept.metadata.contains_key("move card"));
        let apps = ["move card", "app_1", "board", "app_511", "past_the_bound"];
        assert!(apps.iter().all(|name| kept.app_only.contains(*name)));
        assert!(!kept.app_only.contains("late"));
        assert_eq!(kept.app_only.len(), TOOL_LIMIT + 2);
    }

    // Python: tools/mcp.py's _definition(), which hands the tags to the AITool
    #[test]
    fn a_listed_tool_keeps_its_tags() {
        let catalogue = Catalogue::new("server");
        let tagged = tool(&json!({ "fastmcp": { "tags": ["send"] } }));
        let definition = catalogue.definition(&tagged).unwrap();
        assert_eq!(definition.tags, ["send"]);
    }
}
