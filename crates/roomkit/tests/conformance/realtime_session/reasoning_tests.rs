//! Python `tests/test_realtime_delegation_handover.py`: handover order, role and undelivered words.
use serde_json::{Value, json};

async fn run(steps: Vec<Value>, config: Value) {
    let scenario = json!({
        "setup":{"kit":{"store_faults":true},"channels":[
            {"id":"rt","type":"realtime_voice","realtime":config},{"id":"src","type":"websocket"}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"src"},{"channel_id":"rt"}]}]},
        "steps": steps,
    });
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        crate::harness::run(&scenario),
    )
    .await
    .unwrap();
    assert!(report.is_empty(), "{report:?}");
}

fn start() -> Value {
    json!({"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"})
}
fn words(text: &str) -> Value {
    json!({"call":"realtime.transcribe","channel_id":"rt","role":"user","text":text,"is_final":false})
}
fn delegate(id: &str) -> Value {
    json!({"call":"realtime.delegate","channel_id":"rt","target":"integrator","delegation_id":id})
}
fn read(want: &Value) -> Value {
    json!({"call":"realtime.read","channel_id":"rt","expect":{"result":want}})
}

#[tokio::test]
async fn a_failed_handover_retains_the_request_for_the_next_delegation() {
    run(vec![start(),
        json!({"store_fault":"get_participant","room_id":"r","fail":"store offline"}),
        words("Find my flight."),delegate("failed"),json!({"idle":true}),
        delegate("retry"),json!({"idle":true}),
        read(&json!({"backend_requests":[{"delegation_id":"retry","first":true,
            "transcript":[{"role":"user","text":"Find my flight."}]}],
            "delegation_outputs":[{"delegation_id":"failed","spoken":true},{"delegation_id":"retry","text":"Found it."}]})),
    ],json!({"reasoning":{"runs":[[{"say":"Found it."}]]}})).await;
}

#[tokio::test]
async fn a_stalled_role_read_preserves_the_order_and_boundaries_of_two_requests() {
    run(vec![start(),json!({"store_fault":"get_participant","room_id":"r","gate":"reading","in_place":true}),
        words("First request."),delegate("first"),json!({"wait_for":"reading"}),
        words("Second request."),delegate("second"),json!({"open":"reading"}),json!({"idle":true}),
        read(&json!({"backend_requests":[
            {"delegation_id":"first","first":true,"transcript":[{"role":"user","text":"First request."}]},
            {"delegation_id":"second","first":false,"transcript":[{"role":"user","text":"Second request."}]}]})),
    ],json!({"reasoning":{"runs":[[{"say":"OK"}]]}})).await;
}

#[tokio::test]
async fn a_backend_call_uses_the_new_role_after_the_request_was_delivered() {
    run(vec![start(),json!({"call":"add_member","room_id":"r","channel_id":"src","participant_id":"p","role":"member"}),
        words("Check my balance."),delegate("d"),json!({"wait_for":"backend"}),
        json!({"call":"store.update_participant","participant":{"id":"p","room_id":"r","channel_id":"src","role":"observer"}}),
        json!({"open":"backend"}),json!({"idle":true}),
        read(&json!({"backend_requests":[{"participant_role":"member","tools":{"lookup":0}}],
            "backend_calls":[{"name":"lookup","is_error":true,"refused":true}],"handlers":[],"results":[]})),
    ],json!({"tools":{"lookup":{"result":"found"}},"tool_policy":{"deny":["lookup"],"role_overrides":{"member":{"mode":"replace"}}},
            "reasoning":{"runs":[[{"gate":"backend"},{"call":"lookup"}]]}})).await;
}
