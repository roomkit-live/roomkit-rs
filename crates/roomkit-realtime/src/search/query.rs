//! Discover the catalogue under the caller's effective tool policy.
use super::{Catalogue, definitions, name};
use roomkit::{ChannelError, model::Metadata};
use roomkit_ai::{ToolPolicy, discovery, texts};
use serde_json::{Value, json};
use std::collections::HashSet;

pub(crate) struct DiscoveryReply {
    pub(crate) text: String,
    pub(crate) matches: Vec<String>,
    pub(crate) skill: Option<Box<roomkit_ai::LoadedSkill>>,
    pub(crate) refused: bool,
}
impl Catalogue {
    pub(crate) fn unwrap(&self, requested: &mut String, args: &mut Metadata) -> Option<String> {
        if requested != "call_tool" || !self.serves(requested) {
            return None;
        }
        let schema = definitions::call_schema();
        if let Some(why) = roomkit_ai::tool_schema_mismatch(schema.get("parameters")?, args) {
            return Some(texts::error_envelope(&format!(
                "Invalid call_tool arguments: {why}"
            )));
        }
        let target = args.get("name")?.as_str()?.to_owned();
        let parsed = serde_json::from_str::<Value>(args.get("arguments_json")?.as_str()?);
        *requested = target;
        *args = match parsed {
            Ok(Value::Object(decoded)) => decoded,
            other => {
                args.clear();
                return Some(texts::error_envelope(if other.is_err() {
                    "Invalid arguments_json: expected a JSON object encoded as a string"
                } else {
                    "Invalid arguments_json: expected a JSON object"
                }));
            }
        };
        (self.serves(requested) || self.schema(requested).is_none())
            .then(|| texts::no_such_tool(requested))
    }

    pub(crate) fn query(
        &self,
        tool: &str,
        args: &Metadata,
        policy: Option<&ToolPolicy>,
    ) -> Result<DiscoveryReply, ChannelError> {
        let all = self.callable();
        let reachable: Vec<_> = all
            .iter()
            .filter(|t| name(t).is_some_and(|n| self.admitted(n, policy)))
            .collect();
        if self.fixed
            && tool == "list_tools"
            && let Some(target) = args.get("name").and_then(Value::as_str)
        {
            let text = reachable
                .iter()
                .find(|t| !self.serves(target) && name(t) == Some(target))
                .map_or_else(
                    || texts::no_such_tool(target),
                    |schema| {
                        json!({"tool":schema,"_note":"Execute this tool using call_tool."})
                            .to_string()
                    },
                );
            return Ok(DiscoveryReply {
                text,
                matches: Vec::new(),
                skill: None,
                refused: false,
            });
        }
        let entries = reachable
            .iter()
            .filter_map(|t| t.as_object())
            .cloned()
            .map(roomkit_ai::ToolEntry::Schema)
            .collect();
        let tools = roomkit_ai::extract_tools(entries)?.0;
        let mut excluded: HashSet<_> = definitions::definitions(self.fixed)
            .iter()
            .filter_map(name)
            .map(str::to_owned)
            .collect();
        let (text, matches) = if tool == "find_tools" {
            excluded.extend(self.pinned.iter().cloned());
            excluded.extend(
                all.iter()
                    .filter_map(name)
                    .filter(|name| self.skill_tool(name))
                    .map(str::to_owned),
            );
            discovery::find(
                &tools,
                args.get("query").and_then(Value::as_str).unwrap_or(""),
                args.get("max_results"),
                self.threshold,
                excluded,
                self.fixed,
            )
        } else {
            (
                discovery::list(
                    &tools,
                    args.get("category")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim(),
                    excluded,
                ),
                Vec::new(),
            )
        };
        Ok(DiscoveryReply {
            text,
            matches,
            skill: None,
            refused: false,
        })
    }
}
