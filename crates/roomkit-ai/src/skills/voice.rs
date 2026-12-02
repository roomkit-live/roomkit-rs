//! Shared skill vocabulary and verified MCP content for a realtime channel.
pub use super::tools::execution::ExecutionGate;
use super::{
    CopyOptions, LoadedSkill, SkillError, SkillRegistry, served::catalog::served_name_for, texts,
    tools::served,
};
use serde_json::{Map, Value, json};
use std::borrow::Cow;

/// Why inline sessions cannot load a remote skill.
pub const INLINE_UNAVAILABLE: &str = "its server's content is fetched only when the skill is activated, and this session loads every skill's instructions when it starts";

/// Resolve the registry name from a served skill URI or local name.
pub fn registry_name(name: &str) -> Cow<'_, str> {
    served_name_for(name)
}

/// The explanation shared by refused activations and reference reads.
pub fn missing(registry: &SkillRegistry, name: &str) -> String {
    registry.get_unavailable_reason(name).map_or_else(
        || format!("Skill {} not found", super::quoted_name(name)),
        |reason| super::tools::unavailable(name, &reason),
    )
}

/// Suggest reachable tools whose names match a missing skill. At most eight are named,
/// and every match remains available for native discovery.
pub fn tool_hint<'a>(
    name: &str,
    reachable: impl Iterator<Item = &'a str>,
    fixed: bool,
) -> Option<(String, Vec<String>)> {
    let wanted = name.to_lowercase();
    if wanted.is_empty() {
        return None;
    }
    let mut matching: Vec<_> = reachable
        .filter(|tool| tool.to_lowercase().contains(&wanted))
        .map(str::to_owned)
        .collect();
    if matching.is_empty() {
        return None;
    }
    matching.sort();
    matching.dedup();
    let named = matching
        .iter()
        .take(8)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    let name = super::quoted_name(name);
    let hint = if fixed {
        format!(
            "{name} is not a skill, but these TOOLS match — read one's complete schema with list_tools(name=...), then call it with call_tool: {named}."
        )
    } else {
        format!(
            "{name} is not a skill, but these TOOLS match and are now in your tool list — call one directly instead: {named}."
        )
    };
    Some((hint, matching))
}

/// The gate and an MCP alias both apply to the bare name.
pub fn matches_gate(pattern: &str, name: &str) -> bool {
    crate::tools::glob_matches(pattern, name)
        || crate::tools::glob_matches(pattern, crate::served_tool_name(name))
}

/// Copy the listed entries and marks for an inline session, excluding dynamic remote bodies.
///
/// # Errors
/// A registry copy or availability update exceeds the manifest limit.
pub fn inline_view(registry: &SkillRegistry) -> Result<SkillRegistry, SkillError> {
    let mut names = registry.skill_names();
    names.extend(registry.unavailable_skills().into_keys());
    let view = registry.copy(Some(&names), CopyOptions::default())?;
    for name in view.skill_names() {
        if view.is_served(&name) {
            view.mark_unavailable(&name, INLINE_UNAVAILABLE)?;
        }
    }
    Ok(view)
}

/// The skill list and any local instructions that should accompany the initial prompt.
///
/// # Errors
/// Reading a local skill for inline delivery failed.
pub fn manifest(
    registry: &SkillRegistry,
    view: &SkillRegistry,
    inline: bool,
    scripts_allowed: bool,
) -> Result<String, SkillError> {
    let mut prompt = if inline {
        INLINE_PREAMBLE
    } else {
        texts::PREAMBLE
    }
    .to_owned();
    if !scripts_allowed {
        prompt.push_str(texts::NO_SCRIPTS_NOTE);
    }
    if registry.has_served() {
        prompt.push_str(served::PREAMBLE);
    }
    if view.asks_unlisted() {
        prompt.push_str(served::BY_URI_NOTE);
    }
    prompt.push_str("\n\n");
    prompt.push_str(&view.to_prompt_xml());
    if inline {
        let mut bodies = Vec::new();
        for meta in view.all_metadata() {
            if let Some(LoadedSkill::Local(skill)) = view.get_skill(&meta.name)?
                && !skill.instructions.trim().is_empty()
            {
                bodies.push(format!(
                    "## Skill: {}\n{}",
                    skill.name(),
                    skill.instructions.trim()
                ));
            }
        }
        if !bodies.is_empty() {
            prompt.push_str("\n\n# Loaded skill instructions (binding rules)\n\n");
            prompt.push_str(&bodies.join("\n\n"));
        }
    }
    Ok(prompt)
}

/// Render instruction sections, preserving the trust boundary around server-provided content.
///
/// # Errors
/// A served skill does not hold its verified entry.
pub fn activated(skills: &[LoadedSkill]) -> Result<String, SkillError> {
    let mut local = Vec::new();
    let mut remote = Vec::new();
    for skill in skills {
        let body = skill.instructions().trim();
        if body.is_empty() {
            continue;
        }
        match skill {
            LoadedSkill::Local(s) => local.push(format!("## Active skill: {}\n{body}", s.name())),
            LoadedSkill::Served(s) => remote.push(served::section(s, body)?),
        }
    }
    let mut sections = local;
    if !remote.is_empty() {
        sections.push(served::block(&remote));
    }
    Ok(sections.join("\n\n"))
}

/// Build the acknowledgement or the complete skill body for a fixed provider.
///
/// # Errors
/// Reading the verified entry or its reference inventory failed.
pub fn activation(
    skill: &LoadedSkill,
    body: bool,
    inline: bool,
    active: bool,
) -> Result<Map<String, Value>, SkillError> {
    let mut out = Map::new();
    let remote = match skill {
        LoadedSkill::Served(s) => Some(s),
        LoadedSkill::Local(_) => None,
    };
    let note = if body {
        "Follow these complete skill instructions for this session. Use the required tool schemas below; tool names and actions are distinct."
    } else if remote.is_some() {
        "Loading the skill's content into your instructions, set apart as its server's, before continuing."
    } else if inline {
        "The skill instructions are already loaded in your system rules. Follow them."
    } else {
        "Loading the skill instructions into your system rules before continuing."
    };
    if !body {
        out.insert("ok".into(), json!(true));
    }
    out.insert("name".into(), json!(skill.name()));
    if body {
        let instructions = if remote.is_some() {
            roomkit_core::rules::transcript::fence("skill", skill.instructions())
        } else {
            skill.instructions().to_owned()
        };
        out.insert("description".into(), json!(skill.metadata().description));
        out.insert("instructions".into(), json!(instructions));
    } else {
        out.insert("_note".into(), json!(note));
    }
    if let Some(s) = remote {
        out.insert("origin".into(), json!(s.origin));
        out.insert("uri".into(), json!(s.held()?.uri()));
        out.insert("origin_note".into(), json!(served::NOTE));
    }
    if active && !body {
        out.insert("already_active".into(), json!(true));
    }
    let scripts = skill.list_scripts()?;
    let references = skill.list_references()?;
    for (key, names) in [("scripts", scripts), ("references", references)] {
        if !names.is_empty() {
            out.insert(
                key.into(),
                json!(
                    names
                        .iter()
                        .map(|n| n.to_string_lossy())
                        .collect::<Vec<_>>()
                ),
            );
        }
    }
    if body {
        out.insert("ok".into(), json!(true));
        out.insert("_note".into(), json!(note));
    }
    Ok(out)
}

const INLINE_PREAMBLE: &str = concat!(
    "You have access to Agent Skills — specialized knowledge packages whose full instructions ",
    "are already loaded below as binding rules. Each skill lists its tools and references. Call ",
    "activate_skill before using a skill so the system records the activation; you do not need ",
    "to read its body first because it is already in your context.",
);
