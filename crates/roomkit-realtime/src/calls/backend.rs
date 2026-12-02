//! Route a delegation's tools through the session's normal execution and reporting.
use super::{Call, Entry, Execution, Inner, lock};
use crate::{RealtimeToolArguments, ToolCallResult};
use roomkit::{ChannelError, model::Metadata};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{oneshot, watch};

#[derive(Clone)]
pub(crate) struct BackendTools {
    channel: Weak<Inner>,
    entry: Weak<Entry>,
    delegation_id: String,
    open: watch::Sender<bool>,
    starts: Arc<roomkit::StartOrder>,
    executions: Arc<Mutex<Vec<Weak<Execution>>>>,
}

impl BackendTools {
    pub(crate) fn new(channel: &Arc<Inner>, entry: &Arc<Entry>, delegation_id: &str) -> Self {
        Self {
            channel: Arc::downgrade(channel),
            entry: Arc::downgrade(entry),
            delegation_id: delegation_id.into(),
            open: watch::Sender::new(true),
            executions: Arc::default(),
            starts: Arc::default(),
        }
    }

    pub(crate) fn same_delegation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.executions, &other.executions)
    }

    pub(crate) fn caused_end(&self) -> bool {
        lock(&self.executions)
            .iter()
            .filter_map(Weak::upgrade)
            .any(|call| call.spared())
    }

    pub(crate) fn close(&self) {
        let calls = lock(&self.executions);
        if !self.open.send_replace(false) {
            return;
        }
        for call in calls.iter().filter_map(Weak::upgrade) {
            if !call.spared() {
                call.cut("The delegation ended");
            }
        }
    }

    /// Let a call which caused its session to end deliver its own outcome first.
    pub(crate) async fn ending(&self, entry: &Entry) {
        let mut ending = entry.calls_cut.subscribe();
        drop(ending.wait_for(|end| *end).await);
        let calls: Vec<_> = lock(&self.executions)
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for call in calls {
            if call.spared() {
                call.wait().await;
                tokio::task::yield_now().await;
            }
        }
    }

    pub(crate) fn wire(&self, request: &mut crate::ReasoningRequest) {
        let access = self.clone();
        request.execute_tool = Some(Arc::new(move |name, arguments| {
            let access = access.clone();
            Box::pin(async move { Ok(access.call(&name, arguments).await?.text) })
        }));
        let access = self.clone();
        request.execute_tool_call = Some(Arc::new(move |name, arguments| {
            let access = access.clone();
            Box::pin(async move { access.call(&name, arguments).await })
        }));
        let access = self.clone();
        request.report_refusal = Some(Arc::new(move |name, arguments, body, options| {
            let access = access.clone();
            Box::pin(async move {
                access
                    .report(name, arguments, body, Report::Refusal(options))
                    .await
            })
        }));
        let access = self.clone();
        request.report_call = Some(Arc::new(move |name, arguments, body, options| {
            let access = access.clone();
            Box::pin(async move {
                access
                    .report(name, arguments, body, Report::Served(options))
                    .await
            })
        }));
    }
    async fn report(
        &self,
        name: String,
        arguments: Metadata,
        body: String,
        report: Report,
    ) -> Result<(), ChannelError> {
        let inner = self.channel.upgrade().ok_or("The delegation ended")?;
        let entry = self.entry.upgrade().ok_or("The delegation ended")?;
        if !*self.open.borrow() {
            return Err("The delegation ended".into());
        }
        let wiring = lock(&inner.wiring).clone();
        let Some(wiring) = wiring else {
            return Ok(());
        };
        let model = roomkit_ai::current_tool_call();
        let id = match &report {
            Report::Served(options) => options.tool_call_id.as_deref(),
            Report::Refusal(_) => model.as_ref().map(|call| call.tool_call_id.as_str()),
        };
        let mut event = roomkit::ToolCallEvent::new(
            inner.id.clone(),
            roomkit::model::ChannelType::REALTIME_VOICE,
            self.call_id(id),
            name,
            arguments,
        );
        event.room_id = Some(entry.session.room_id.clone());
        event.session = Some(Arc::clone(&entry.session));
        event.result = Some(body.into());
        let served = match report {
            Report::Refusal(options) => {
                event.is_error = true;
                event.cancelled = options.cancelled;
                event.refused = options.refused && !options.cancelled;
                event.error_detail = options.detail;
                false
            }
            Report::Served(options) => {
                event.is_error = options.is_error;
                event.error_detail = options.detail;
                true
            }
        };
        let task = entry
            .runtime
            .spawn(roomkit::turns::TurnWiring::within_voice_transcript(
                entry
                    .flows
                    .heard_depth
                    .load(std::sync::atomic::Ordering::Acquire)
                    .saturating_add(1),
                async move {
                    let tools = wiring.tools();
                    if served {
                        tools
                            .report_tool_call(&event, &event.channel_id, None)
                            .await
                    } else {
                        tools
                            .observe_failed_tool_call(&event, &event.channel_id, None)
                            .await
                    }
                },
            ));
        task.await??;
        Ok(())
    }

    fn call_id(&self, id: Option<&str>) -> String {
        let id = id
            .filter(|s| !s.is_empty())
            .map_or_else(|| uuid::Uuid::new_v4().simple().to_string(), str::to_owned);
        format!("{}:{id}", self.delegation_id)
    }

    async fn call(&self, name: &str, arguments: Metadata) -> Result<ToolCallResult, ChannelError> {
        let closed = "The delegation ended";
        let channel = self.channel.upgrade().ok_or(closed)?;
        let entry = self.entry.upgrade().ok_or(closed)?;
        let mut open = self.open.subscribe();
        if !entry.live() || !*open.borrow_and_update() {
            return Err(closed.into());
        }
        let mut call = Call::received(
            entry
                .flows
                .heard_depth
                .load(std::sync::atomic::Ordering::Acquire)
                .saturating_add(1),
            self.call_id(
                roomkit_ai::current_tool_call()
                    .as_ref()
                    .map(|c| c.tool_call_id.as_str()),
            ),
            name.into(),
            RealtimeToolArguments::Object(arguments),
        );
        let (sender, outcome) = oneshot::channel();
        call.destination = super::Destination::Backend(sender);
        let execution = {
            let mut calls = lock(&self.executions);
            if !*open.borrow() || !entry.live() {
                return Err(closed.into());
            }
            let execution = channel.spawn_call(&entry, call, Some(&self.starts));
            calls.retain(|call| call.strong_count() != 0);
            calls.push(Arc::downgrade(&execution));
            execution
        };
        // Dropping a stream also drops the tool future it was polling. Its
        // detached executor still owns the single cancellation report.
        let guard = CancelOnDrop(execution);
        let result = tokio::select! {
            biased;
            result = outcome => result.map_err(|_| ChannelError::from(closed)),
            _ = open.changed() => Err(closed.into()),
        };
        drop(guard);
        result
    }
}

struct CancelOnDrop(Arc<Execution>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.0.spared() {
            self.0.cut("The delegation ended");
        }
    }
}

enum Report {
    Refusal(crate::ReportRefusalOptions),
    Served(crate::ReportCallOptions),
}
