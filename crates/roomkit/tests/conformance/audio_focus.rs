//! Drive the public audio focus over a scripted ducking provider through the
//! shared §12.13 scenarios (README, "Scripted audio focus").
use crate::{
    calls::{Called, Unreadable, field, optional},
    errors::named,
    run::{Run, lock},
};
use roomkit::{
    RoomKitError,
    voice::{AudioFocus, AudioFocusConfig, AudioFocusOptions, DuckingProvider, VoiceFuture},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::{Notify, oneshot};

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "focus.create" => &["focus_id", "level_db", "fade_ms", "fails", "holds"],
        "focus.request" | "focus.abandon" => &["focus_id", "holder"],
        "focus.until_called" => &["focus_id", "calls"],
        "focus.close" | "focus.release" | "focus.read" => &["focus_id"],
        _ => return None,
    })
}

/// The scenario's focuses, by id, each with its scripted provider.
#[derive(Default)]
pub(crate) struct Focuses {
    focuses: Mutex<HashMap<String, (AudioFocus, Arc<Scripted>)>>,
}

/// Records each call as it begins, fails the calls the scenario names and
/// holds those it names until `focus.release`.
#[derive(Default)]
struct Scripted {
    calls: Mutex<Vec<Value>>,
    counts: Mutex<HashMap<&'static str, u32>>,
    fails: HashMap<String, HashSet<u32>>,
    holds: HashMap<String, HashSet<u32>>,
    recorded: Notify,
    held: Mutex<Option<oneshot::Sender<()>>>,
}

impl Scripted {
    async fn call(
        &self,
        kind: &'static str,
        arguments: Value,
    ) -> Result<(), roomkit::ChannelError> {
        let number = {
            let mut counts = lock(&self.counts);
            let count = counts.entry(kind).or_default();
            *count += 1;
            *count
        };
        let mut record = json!({ "call": kind });
        if let (Some(record), Some(arguments)) = (record.as_object_mut(), arguments.as_object()) {
            record.extend(arguments.clone());
        }
        lock(&self.calls).push(record);
        self.recorded.notify_waiters();
        if self
            .holds
            .get(kind)
            .is_some_and(|held| held.contains(&number))
        {
            let (release, released) = oneshot::channel();
            *lock(&self.held) = Some(release);
            let _ = released.await;
        }
        if self
            .fails
            .get(kind)
            .is_some_and(|failed| failed.contains(&number))
        {
            return Err(format!("scripted {kind} {number} refused").into());
        }
        Ok(())
    }

    async fn until_called(&self, count: usize) {
        loop {
            let recorded = self.recorded.notified();
            tokio::pin!(recorded);
            recorded.as_mut().enable();
            if lock(&self.calls).len() >= count {
                return;
            }
            recorded.await;
        }
    }
}

impl DuckingProvider for Scripted {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn lower(&self, level_db: f64, fade_ms: u32) -> VoiceFuture<'_> {
        Box::pin(self.call("lower", json!({ "level_db": level_db, "fade_ms": fade_ms })))
    }
    fn restore(&self, fade_ms: u32) -> VoiceFuture<'_> {
        Box::pin(self.call("restore", json!({ "fade_ms": fade_ms })))
    }
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(self.call("close", json!({})))
    }
}

fn numbers(spec: &Value, key: &str) -> Result<HashMap<String, HashSet<u32>>, Unreadable> {
    Ok(optional::<HashMap<String, Vec<u32>>>(spec, key)?
        .unwrap_or_default()
        .into_iter()
        .map(|(kind, numbers)| (kind, numbers.into_iter().collect()))
        .collect())
}

pub(crate) async fn call(run: &Run, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: String = field(spec, "focus_id")?;
    if name == "focus.create" {
        let level = optional::<f64>(spec, "level_db")?;
        let fade = optional::<u32>(spec, "fade_ms")?;
        let defaults = AudioFocusConfig::default();
        // Neither named: the focus's own default configuration (RFC §12.13).
        let config = if level.is_none() && fade.is_none() {
            defaults
        } else {
            match AudioFocusConfig::new(
                level.unwrap_or(defaults.level_db()),
                fade.unwrap_or(defaults.fade_ms()),
            ) {
                Ok(config) => config,
                Err(RoomKitError::Value(_)) => return Ok(Err(named("invalid_argument"))),
                Err(other) => return Err(other.to_string()),
            }
        };
        let provider = Arc::new(Scripted {
            fails: numbers(spec, "fails")?,
            holds: numbers(spec, "holds")?,
            ..Scripted::default()
        });
        let focus = AudioFocus::new(
            Arc::<Scripted>::clone(&provider),
            AudioFocusOptions { config },
        );
        lock(&run.focus.focuses).insert(id, (focus, provider));
        return Ok(Ok(Value::Null));
    }
    let (focus, provider) = lock(&run.focus.focuses)
        .get(&id)
        .cloned()
        .ok_or_else(|| format!("{name}: no focus {id}"))?;
    Ok(Ok(match name {
        "focus.request" => {
            let holder: String = field(spec, "holder")?;
            json!({ "lowered": focus.request(&holder).await })
        }
        "focus.abandon" => {
            let holder: String = field(spec, "holder")?;
            focus.abandon(&holder).await;
            Value::Null
        }
        "focus.close" => {
            focus.close().await;
            Value::Null
        }
        "focus.until_called" => {
            provider.until_called(field(spec, "calls")?).await;
            Value::Null
        }
        "focus.release" => {
            let release = lock(&provider.held)
                .take()
                .ok_or_else(|| "focus.release: the provider holds no call".to_owned())?;
            let _ = release.send(());
            Value::Null
        }
        "focus.read" => json!({
            "holders": focus.holders(),
            "lowered": focus.lowered(),
            "error": focus.error(),
            "calls": *lock(&provider.calls),
        }),
        other => return Err(format!("unknown focus call {other}")),
    }))
}
