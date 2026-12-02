//! Read a skill's files or invoke the host's script executor in the calling session.
use super::Session;
use crate::lifecycle::Entry;
use roomkit::model::Metadata;
use roomkit_ai::{
    RunSkillScriptTool, SkillError, Tool, ToolError, ToolResult, dumps, texts, voice_skills,
};
use serde_json::{Value, json};
use std::sync::Arc;

impl Session {
    pub(crate) async fn run_file_tool(
        &self,
        entry: &Entry,
        name: &str,
        args: &Metadata,
    ) -> Result<ToolResult, ToolError> {
        if name == "read_skill_reference" {
            return self.read_reference(entry, args).await;
        }
        let executor = self
            .support
            .executor
            .as_ref()
            .ok_or_else(|| ToolError::failed("Script execution is not available"))?;
        let tool =
            RunSkillScriptTool::new(Arc::clone(&self.support.registry), Arc::clone(executor));
        tool.handler(name.to_owned(), args.clone()).await
    }

    async fn read_reference(
        &self,
        entry: &Entry,
        args: &Metadata,
    ) -> Result<ToolResult, ToolError> {
        let registry = &self.support.registry;
        let key = voice_skills::registry_name(
            args.get("skill_name").and_then(Value::as_str).unwrap_or(""),
        );
        let file = args.get("filename").and_then(Value::as_str).unwrap_or("");
        let offered = registry
            .skill_names()
            .iter()
            .any(|name| name == key.as_ref());
        if offered && registry.is_served(&key) && !self.active.iter().any(|s| s.name() == key) {
            return Err(ToolError::refused(texts::error_envelope(&format!(
                "Skill '{key}' is not active: activate it before reading its files"
            ))));
        }
        let content = match registry.read_file(&key, file).await {
            Ok(content) => content,
            Err(SkillError::NotFound { .. }) => {
                return Err(ToolError::refused(texts::error_envelope(
                    &voice_skills::missing(registry, &key),
                )));
            }
            Err(err @ SkillError::Changed { .. }) => {
                entry.retire_skill(&key);
                return Ok(ToolResult::Text(texts::error_envelope(&err.to_string())));
            }
            Err(err @ (SkillError::File(_) | SkillError::Verification { .. })) => {
                return Ok(ToolResult::Text(texts::error_envelope(&err.to_string())));
            }
            Err(err) => return Err(ToolError::raised(&err)),
        };
        let mut data = serde_json::Map::from_iter([
            ("filename".to_owned(), json!(file)),
            ("content".to_owned(), json!(content)),
        ]);
        if let Some(origin) = registry.origin(&key) {
            data.insert("origin".into(), json!(origin.label));
        }
        Ok(ToolResult::Text(dumps(&Value::Object(data))))
    }
}
