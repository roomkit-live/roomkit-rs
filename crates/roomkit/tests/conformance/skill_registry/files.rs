//! A registry session's own directory: a host's skills written as the
//! scenario gives them, links included (README, "Local skills in a
//! registry session").

use serde_json::Value;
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
        std::fs::create_dir_all(&root).map_err(|error| error.to_string())?;
        let session = Self { root };
        for (name, content) in files.as_object().into_iter().flatten() {
            session.write(name, content)?;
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

/// A session's `files`: relative paths to a text or to `{link: target}`, a
/// target that never leaves the session's directory.
pub(super) fn validate(files: &Value, found: &mut Vec<String>) {
    let Some(files) = files.as_object() else {
        found.push("files: expected an object".to_owned());
        return;
    };
    for (name, content) in files {
        if let Some(problem) = path_problem(name) {
            found.push(format!("files: {problem}"));
            continue;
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
