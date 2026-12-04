//! A tap on a standalone owner's turns (RFC §1.4, §10.6.3): the request is
//! told as its backend is handed it, the channel's rows it read included.

use std::sync::{Arc, Mutex, OnceLock};

use roomkit_core::model::{
    ChannelId, ChannelType, EventSource, Metadata, RoomEvent, RoomId, TextContent,
};
use serde_json::Value;

use super::{OwnerHost, TurnClient, TurnClientOptions, TurnRunOptions};
use crate::testing::{EchoAgent, EchoAgentOptions};
use crate::turns::observe::Carried;
use crate::turns::{
    InMemoryTurnBackend, TurnBackend, TurnBackendHandle, TurnFuture, TurnRequest, Turns,
};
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

/// A host that cuts every turn of its client as it reads the channel's
/// rows: the rows then come at once when `rows`, never otherwise.
struct CutOnRead {
    turns: OnceLock<Arc<Turns>>,
    rows: bool,
}

impl OwnerHost for CutOnRead {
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
        if let Some(turns) = self.turns.get() {
            turns.cut_all();
        }
        let rows = self.rows;
        Box::pin(async move {
            if !rows {
                std::future::pending::<()>().await;
            }
            Ok(Vec::new())
        })
    }
}

/// The probe's request, as the Python implementation carries it.
fn python_request() -> TurnRequest {
    let line = include_str!("../../../tests/fixtures/turns/python-case1.jsonl")
        .lines()
        .next()
        .unwrap();
    serde_json::from_value(serde_json::from_str::<Value>(line).unwrap()["message"].clone()).unwrap()
}

/// The requests a tap records for the probe's turn, a client on `host`'s
/// store running it on an executor elsewhere, and whether the turn ran.
/// `ready` is handed the client before the turn starts.
async fn tapped_turn(
    host: Arc<dyn OwnerHost>,
    ready: impl FnOnce(&TurnClient),
) -> (bool, Vec<String>) {
    let request = python_request();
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
            host: Some(host),
            ..Default::default()
        },
    );
    ready(&client);
    let told = Arc::new(Mutex::new(Vec::new()));
    client.state.turns.set_tap(Arc::new({
        let told = Arc::clone(&told);
        move |carried, raw: &str| {
            if matches!(carried, Carried::Request) {
                told.lock().unwrap().push(raw.to_owned());
            }
        }
    }));
    let ran = client
        .run(
            request.event,
            &request.binding,
            request.context,
            TurnRunOptions::default(),
        )
        .await
        .is_ok();
    client.close().await.unwrap();
    worker.close().await;
    let told = told.lock().unwrap().clone();
    (ran, told)
}

/// RK-1.4-005: the request a tap sees is the whole request, the rows the
/// owner read for an executor elsewhere included.
#[tokio::test]
async fn a_tap_sees_the_rows_a_client_read_for_its_turn() {
    let request = python_request();
    let row = RoomEvent::new(
        request.room_id.clone(),
        EventSource::new(request.channel_id.clone(), ChannelType::AI),
        TextContent::new("an earlier private row"),
    );
    let (ran, told) = tapped_turn(Arc::new(OneRow(row.clone())), |_| {}).await;
    let rows: Vec<Option<Vec<RoomEvent>>> = told
        .iter()
        .map(|raw| {
            let request: Value = serde_json::from_str(raw).unwrap();
            serde_json::from_value(request.get("channel_rows")?.clone()).ok()
        })
        .collect();
    assert_eq!((ran, rows), (true, vec![Some(vec![row])]));
}

/// A tap records a request as its backend is handed it: a turn cut while
/// its rows are read, or once they are read and before its submit, is
/// never submitted, and the tap records nothing of it.
#[tokio::test]
async fn a_turn_cut_before_its_submit_is_not_tapped() {
    for rows in [false, true] {
        let host = Arc::new(CutOnRead {
            turns: OnceLock::new(),
            rows,
        });
        let (ran, told) = tapped_turn(Arc::<CutOnRead>::clone(&host), |client| {
            host.turns.set(Arc::clone(&client.state.turns)).unwrap();
        })
        .await;
        assert_eq!((ran, told.len()), (false, 0), "the rows read: {rows}");
    }
}
