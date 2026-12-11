//! Scripted sources use the public attachment, health and delivery APIs.
use crate::calls::{Called, Unreadable, field, finish, inbound_result, optional};
use crate::run::{Run, Scope, lock};
use crate::scripted::{Reactions, perform};
use roomkit::model::{DeliveryError, InboundMessage};
use roomkit::sources::{
    AttachSourceOptions, EmitCallback, SourceDelivery, SourceFuture, SourceHealth, SourceProvider,
    SourceRouting,
};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Weak, atomic::Ordering};
use std::time::Duration;

struct Scripted {
    id: String,
    run: Weak<Run>,
    start: Reactions,
    stop: Reactions,
    health: Reactions,
    delivers: bool,
}

impl Scripted {
    fn record(&self, call: &str) {
        if let Some(run) = self.run.upgrade()
            && run.recording.load(Ordering::SeqCst)
        {
            lock(&run.observed)
                .sources
                .entry(self.id.clone())
                .or_default()
                .push(json!(call));
        }
    }
    async fn react(&self, reactions: &Reactions, defer_failure: bool) -> Result<Value, String> {
        let reaction = reactions.pick(&Value::Null).unwrap_or_default();
        let run = self.run.upgrade().ok_or("scenario finished")?;
        let mut actions = reaction.clone();
        if defer_failure && let Some(map) = actions.as_object_mut() {
            map.shift_remove("fail");
        }
        perform(&run, &actions, &Scope::default())
            .await
            .map_err(|e| e.0)?;
        Ok(reaction)
    }
}
struct Cut<'a>(Option<&'a Scripted>);
impl Drop for Cut<'_> {
    fn drop(&mut self) {
        if let Some(source) = self.0 {
            source.record("cut");
        }
    }
}

impl SourceProvider for Scripted {
    fn name(&self) -> &str {
        &self.id
    }
    fn tracks_status(&self) -> bool {
        true
    }
    fn start(&self, emit: EmitCallback) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if let Some(run) = self.run.upgrade() {
                lock(&run.source_callbacks).insert(self.id.clone(), emit.clone());
            }
            self.record("start");
            let mut cut = Cut(Some(self));
            let reaction = self.react(&self.start, true).await?;
            if reaction["connect"] == true {
                emit.set_status(roomkit::sources::SourceStatus::Connected, None);
            }
            if let Some(values) = reaction["emit"].as_array() {
                let messages = values
                    .iter()
                    .map(|v| serde_json::from_value(v.clone()))
                    .collect::<Result<Vec<InboundMessage>, _>>()
                    .map_err(|e| e.to_string())?;
                let run = self.run.upgrade().ok_or("scenario ended")?;
                let id = self.id.clone();
                let delivers = self.delivers;
                let observing = Arc::clone(&run);
                let (done, finished) = tokio::sync::oneshot::channel();
                run.track_source_emits(tokio::spawn(async move {
                    for message in messages {
                        match emit.emit(message).await {
                            Ok(answer) if delivers => lock(&observing.observed)
                                .source_emits
                                .entry(id.clone())
                                .or_default()
                                .push(inbound_result(&answer)),
                            Ok(_) => (),
                            Err(e) => {
                                observing.problem(format!("source {id}: {e}"));
                                break;
                            }
                        }
                    }
                    let _ = done.send(());
                }));
                let _ = finished.await;
            }
            if let Some(error) = reaction["fail"].as_str() {
                cut.0 = None;
                return Err(error.into());
            }
            if reaction["end"] != true {
                std::future::pending::<()>().await;
            }
            cut.0 = None;
            Ok(())
        })
    }
    fn stop(&self) -> SourceFuture<'_, Result<(), String>> {
        Box::pin(async {
            self.record("stop");
            self.react(&self.stop, false).await.map(drop)
        })
    }
    fn healthcheck(&self) -> SourceFuture<'_, Result<SourceHealth, String>> {
        Box::pin(async {
            self.record("healthcheck");
            self.react(&self.health, false).await?;
            Ok(SourceHealth::default())
        })
    }
}

fn route(run: &Run, value: &Value) -> Result<SourceDelivery<crate::Store>, Unreadable> {
    Ok(SourceDelivery {
        room_id: field(value, "room_id")?,
        channel_id: optional(value, "channel_id")?,
        addressed_to: optional(value, "addressed_to")?,
        session_id: optional(value, "session_id")?.map(|name| run.realtime_session_id(name)),
        silent: value["silent"] == true,
        strategy: crate::delivery_strategy::call_strategy(value)?,
    })
}

fn routing(
    run: &Arc<Run>,
    spec: &Value,
) -> Result<Option<SourceRouting<crate::Store>>, Unreadable> {
    if let Some(fixed) = spec.get("delivery") {
        return Ok(Some(SourceRouting::Fixed(route(run, fixed)?)));
    }
    let Some(items) = spec["decide"].as_array() else {
        return Ok(None);
    };
    let mut answers = VecDeque::new();
    for v in items {
        let decision = if let Some(error) = v["raises"].as_str() {
            Err(DeliveryError::new("ScriptedFailureError", error))
        } else if v.is_null() {
            Ok(None)
        } else {
            Ok(Some(route(run, v)?))
        };
        answers.push_back(decision);
    }
    let answers = Mutex::new(answers);
    Ok(Some(SourceRouting::Decide(Arc::new(move |_| {
        let decision = lock(&answers).pop_front().unwrap_or_else(|| {
            Err(DeliveryError::new(
                "ScriptedFailureError",
                "no scripted decision left",
            ))
        });
        Box::pin(std::future::ready(decision))
    }))))
}

pub(crate) async fn attach(run: &Arc<Run>, spec: &Value) -> Result<Called, Unreadable> {
    let channel = field(spec, "channel_id")?;
    let options = AttachSourceOptions {
        auto_restart: spec["auto_restart"] == true,
        max_restart_attempts: optional(spec, "max_restart_attempts")?,
        delivery: routing(run, spec)?,
        ..Default::default()
    };
    let options = AttachSourceOptions {
        restart_delay: spec["restart_delay_ms"]
            .as_u64()
            .map_or(options.restart_delay, Duration::from_millis),
        ..options
    };
    let source = Scripted {
        id: field(spec, "channel_id")?,
        run: Arc::downgrade(run),
        start: Reactions::new(spec.get("start")),
        stop: Reactions::new(spec.get("stop")),
        health: Reactions::new(spec.get("healthcheck")),
        delivers: options.delivery.is_some(),
    };
    Ok(finish(
        run,
        "attach_source",
        run.kit()
            .attach_source(channel, Arc::new(source), options)
            .await,
        |()| Value::Null,
    ))
}

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    match name {
        "attach_source" => Some(&["source"]),
        "source.emit" => Some(&["channel_id", "message"]),
        "detach_source" | "source_health" => Some(&["channel_id"]),
        _ => None,
    }
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    if name == "attach_source" {
        return attach(run, &spec["source"]).await;
    }
    if name == "source.emit" {
        let channel: String = field(spec, "channel_id")?;
        let emit = lock(&run.source_callbacks)
            .get(&channel)
            .cloned()
            .ok_or_else(|| format!("source {channel} has not started"))?;
        return Ok(finish(
            run,
            name,
            emit.emit(field(spec, "message")?).await,
            inbound_result,
        ));
    }
    let id = field(spec, "channel_id")?;
    let kit = run.kit_of(spec)?;
    Ok(if name == "source_health" {
        finish(run, name, kit.source_health(&id).await, |health| {
            crate::calls::dump(&health.as_ref().map(|h| h.status))
        })
    } else {
        finish(run, name, kit.detach_source(&id).await, |()| Value::Null)
    })
}
