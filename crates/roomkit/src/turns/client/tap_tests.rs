//! A tap on a standalone owner's turns (RFC §1.4, §10.6.3): the request is
//! told as its backend is handed it, the channel's rows it read included.

use std::sync::{Arc, Mutex};

use roomkit_core::model::{
    ChannelId, ChannelType, EventSource, Metadata, RoomEvent, RoomId, TextContent,
};
use serde_json::Value;

use super::{OwnerHost, TurnClient, TurnClientOptions, TurnRunOptions};
use crate::testing::{EchoAgent, EchoAgentOptions};
use crate::turns::observe::Carried;
use crate::turns::{InMemoryTurnBackend, TurnBackend, TurnBackendHandle, TurnFuture, TurnRequest};
use crate::{ChannelError, TurnExecutor, TurnExecutorOptions};

/// A host whose store holds one row of the turn's channel.
struct OneRow(RoomEvent);

impl OwnerHost for OneRow {
    fn call<'a>(
        &'a self,
        _request: &'a TurnRequest,
        _verb: &'a str,
        _arguments: Metadata,
    ) -> TurnFuture<'a, Result<Value, ChannelError>> {
        Box::pin(async { Ok(Value::Null) })
    }

    fn channel_rows<'a>(
        &'a self,
        _room_id: &'a RoomId,
        _channel_id: &'a ChannelId,
        _first: Option<u64>,
    ) -> TurnFuture<'a, Result<Vec<RoomEvent>, ChannelError>> {
        let row = self.0.clone();
        Box::pin(async move { Ok(vec![row]) })
    }
}

/// RK-1.4-005: the request a tap sees is the whole request, the rows the
/// owner read for an executor elsewhere included.
#[tokio::test]
async fn a_tap_sees_the_rows_a_client_read_for_its_turn() {
    let line = include_str!("../../../tests/fixtures/turns/python-case1.jsonl")
        .lines()
        .next()
        .unwrap();
    let request: TurnRequest =
        serde_json::from_value(serde_json::from_str::<Value>(line).unwrap()["message"].clone())
            .unwrap();
    let row = RoomEvent::new(
        request.room_id.clone(),
        EventSource::new(request.channel_id.clone(), ChannelType::AI),
        TextContent::new("an earlier private row"),
    );
    let backend = Arc::new(InMemoryTurnBackend::new());
    let worker = Arc::new(
        TurnExecutor::new(
            |id| {
                std::future::ready(Ok(Some(EchoAgent::new(
                    id,
                    "answer",
                    EchoAgentOptions::default(),
                ))))
            },
            TurnExecutorOptions {
                hosts: Some([request.channel_id.to_string()].into()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    backend
        .serve(Arc::<TurnExecutor>::clone(&worker))
        .await
        .unwrap();
    let client = TurnClient::new(
        TurnBackendHandle::new(Arc::<InMemoryTurnBackend>::clone(&backend)),
        TurnClientOptions {
            host: Some(Arc::new(OneRow(row.clone()))),
            ..Default::default()
        },
    );
    let told = Arc::new(Mutex::new(Vec::new()));
    client.state.turns.set_tap(Arc::new({
        let told = Arc::clone(&told);
        move |carried, raw: &str| {
            if matches!(carried, Carried::Request) {
                told.lock().unwrap().push(raw.to_owned());
            }
        }
    }));
    client
        .run(
            request.event,
            &request.binding,
            request.context,
            TurnRunOptions::default(),
        )
        .await
        .unwrap();
    let told = told.lock().unwrap().clone();
    let rows: Vec<Option<Vec<RoomEvent>>> = told
        .iter()
        .map(|raw| {
            let request: Value = serde_json::from_str(raw).unwrap();
            serde_json::from_value(request.get("channel_rows")?.clone()).ok()
        })
        .collect();
    assert_eq!(rows, [Some(vec![row])]);
    client.close().await.unwrap();
    worker.close().await;
}
