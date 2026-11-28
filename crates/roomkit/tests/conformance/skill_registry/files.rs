//! A registry session's own directory: a host's skills written as the
//! scenario gives them, links included (README, "Local skills in a
//! registry session").

use serde_json::Value;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Each text a file and each `{link: target}` a symbolic link, under a
/// directory removed once the session has run.
pub(super) struct SessionFiles {
    root: PathBuf,
}

impl SessionFiles {
    pub(super) fn new(files: &Value) -> Result<Self, String> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "roomkit-conformance-local-skills-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&root).map_err(|error| error.to_string())?;
        let session = Self { root };
        let files = files.as_object().into_iter().flatten();
        for (name, content) in files.clone() {
            session.write(name, content)?;
        }
        for (name, content) in files {
            if !content.is_string() && !session.leads_inside(name) {
                return Err(format!(
                    "files.{name}: the link leads to nothing files wrote"
                ));
            }
        }
        Ok(session)
    }

    fn write(&self, name: &str, content: &Value) -> Result<(), String> {
        let target = self.path(name)?;
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        content
            .as_str()
            .map_or_else(
                || link(content["link"].as_str().unwrap_or_default(), &target),
                |text| std::fs::write(&target, text),
            )
            .map_err(|error| format!("files.{name}: {error}"))
    }

    /// Whether the link `name`, followed through every link on its way,
    /// leads to something written inside the session's directory.
    fn leads_inside(&self, name: &str) -> bool {
        let (Ok(root), Ok(resolved)) = (
            self.root.canonicalize(),
            self.root.join(name).canonicalize(),
        ) else {
            return false;
        };
        resolved != root && resolved.starts_with(&root)
    }

    /// The path `name` of the session's directory, which may not exist.
    pub(super) fn path(&self, name: &str) -> Result<PathBuf, String> {
        path_problem(name).map_or_else(|| Ok(self.root.join(name)), Err)
    }
}

impl Drop for SessionFiles {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.root));
    }
}

#[cfg(unix)]
fn link(target: &str, at: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, at)
}

#[cfg(not(unix))]
fn link(_target: &str, _at: &Path) -> std::io::Result<()> {
    Err(std::io::Error::other(
        "the runner writes links on Unix only",
    ))
}

/// Why `value` names no path of the session's directory, or `None`.
pub(super) fn path_problem(value: &str) -> Option<String> {
    let bad = value.is_empty()
        || value.starts_with('/')
        || value.split('/').any(|part| matches!(part, "" | "." | ".."));
    bad.then(|| format!("{value:?}: expected a relative path without . or .. segments"))
}

/// Whether the link `name` to `target` leads out of the session's directory.
fn leaves(name: &str, target: &str) -> bool {
    if target.starts_with('/') {
        return true;
    }
    let mut depth = name.matches('/').count();
    for part in target.split('/') {
        match part {
            ".." if depth == 0 => return true,
            ".." => depth -= 1,
            "" | "." => {}
            _ => depth += 1,
        }
    }
    false
}

/// The directories `files` makes: each one that holds one of its paths.
pub(super) fn made(files: &Value) -> HashSet<String> {
    files
        .as_object()
        .into_iter()
        .flatten()
        .flat_map(|(name, _)| ancestors(name))
        .collect()
}

fn ancestors(name: &str) -> Vec<String> {
    let parts: Vec<&str> = name.split('/').collect();
    (1..parts.len()).map(|end| parts[..end].join("/")).collect()
}

/// A session's `files`: relative paths to a text or to `{link: target}`, a
/// target that never leaves the session's directory, and no path through
/// a link.
pub(super) fn validate(files: &Value, found: &mut Vec<String>) {
    let Some(files) = files.as_object() else {
        found.push("files: expected an object".to_owned());
        return;
    };
    let links: HashSet<&str> = files
        .iter()
        .filter(|(_, content)| content.is_object())
        .map(|(name, _)| name.as_str())
        .collect();
    for (name, content) in files {
        if let Some(problem) = path_problem(name) {
            found.push(format!("files: {problem}"));
            continue;
        }
        if ancestors(name)
            .iter()
            .any(|dir| links.contains(dir.as_str()))
        {
            found.push(format!("files.{name}: the path passes through a link"));
        }
        if content.is_string() {
            continue;
        }
        let target = content
            .as_object()
            .filter(|map| map.len() == 1)
            .and_then(|map| map.get("link"))
            .and_then(Value::as_str)
            .filter(|target| !target.is_empty());
        match target {
            None => found.push(format!("files.{name}: expected a text or {{link: target}}")),
            Some(target) if leaves(name, target) => {
                found.push(format!(
                    "files.{name}: the link leaves the session's directory"
                ));
            }
            Some(_) => {}
        }
    }
}
