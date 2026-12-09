//! A transport write can be consumed before the resampler has a whole output sample.
use serde_json::json;

#[tokio::test]
async fn feed_drains_capture_even_when_a_chunk_produces_no_pipeline_frame() {
    let scenario = json!({
        "setup": {"rooms": [{"id": "r1"}]},
        "steps": [
            {"call":"voice.open", "channel_id":"phone", "room_id":"r1", "participants":["alice"],
             "session_ids":{"alice":"alice"}, "vad":[null], "contract":{"transport_inbound_format":{"sample_rate":32000}}},
            {"call":"voice.feed", "channel_id":"phone", "participant_id":"alice",
             "sample_rate":32000, "frames":["AQI="]},
            {"call":"voice.read", "channel_id":"phone", "stages":["vad"], "calls":["process"],
             "expect":{"result":{"stages":[]}}},
            {"call":"voice.feed", "channel_id":"phone", "participant_id":"alice",
             "sample_rate":32000, "frames":["AwQ="]},
            {"call":"voice.read", "channel_id":"phone", "stages":["vad"], "calls":["process"],
             "expect":{"result":{"stages":[{"stream":"alice","frame":{"sample_rate":16000}}]}}}
        ]
    });
    let problems = crate::harness::run(&scenario).await;
    assert!(problems.is_empty(), "{problems:?}");
}

#[tokio::test]
async fn feed_surfaces_the_error_that_stopped_capture() {
    let scenario = json!({
        "setup": {"rooms": [{"id": "r1"}]},
        "steps": [
            {"call":"voice.open", "channel_id":"phone", "room_id":"r1", "participants":["alice"],
             "vad":[null]},
            {"call":"voice.feed", "channel_id":"phone", "participant_id":"alice",
             "sample_rate":16000, "frames":["AQI="]},
            {"call":"voice.feed", "channel_id":"phone", "participant_id":"alice",
             "sample_rate":8000, "frames":["AwQ="]}
        ]
    });
    let errors = crate::harness::run(&scenario).await;
    assert!(
        errors
            .iter()
            .any(|error| error.contains("stable input format")),
        "capture error missing: {errors:?}"
    );
}
