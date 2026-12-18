//! Vision scripts count actual requests, even when a response is rejected.
use roomkit::{
    ChannelError,
    model::Metadata,
    video::{VideoFrame, VideoFrameOptions, VisionProvider},
};
use roomkit_ai::vision::{MockVisionProvider, MockVisionProviderOptions};
use serde_json::json;

fn frame() -> Result<VideoFrame, ChannelError> {
    Ok(VideoFrame::new(
        vec![1].into(),
        VideoFrameOptions::default(),
    )?)
}

// Python: tests/test_video.py::TestMockVisionProvider::test_default_descriptions
// Python: tests/test_video.py::TestMockVisionProvider::test_tracks_calls
// Python: tests/test_video.py::TestMockVisionProvider::test_round_robin
#[tokio::test]
async fn descriptions_and_labels_cycle_independently() -> Result<(), ChannelError> {
    let mock = MockVisionProvider::default();
    let frame = frame()?;
    let first = mock.analyze_frame(&frame, None, None).await?;
    let calls = mock.calls();
    assert_eq!(first.description, "A video frame");
    assert_eq!(first.labels, ["person"]);
    let second = mock.analyze_frame(&frame, None, None).await?;
    assert_eq!(second.description, "A person in a room");
    assert_eq!(second.labels, ["room"]);
    assert_eq!(calls.len(), 1);
    assert_eq!(mock.calls().len(), 2);

    let mock = MockVisionProvider::new(MockVisionProviderOptions {
        descriptions: Some(vec!["one".into(), "two".into()]),
        labels: Some(vec![vec!["same".into()]]),
        ..Default::default()
    });
    for expected in ["one", "two", "one", "two"] {
        let answer = mock.analyze_frame(&frame, None, None).await?;
        assert_eq!(answer.description, expected);
        assert_eq!(answer.labels, ["same"]);
    }
    Ok(())
}

// Python: tests/test_screen_input.py::test_the_mock_spends_a_description_that_fails_the_check
#[tokio::test]
async fn check_the_request_before_spending_a_description() -> Result<(), ChannelError> {
    let frame = frame()?;
    let schema: Metadata = serde_json::from_value(json!({
        "type":"object", "properties":{"cx":{"type":"integer"}},
        "required":["cx"], "additionalProperties":false
    }))?;
    let plain = MockVisionProvider::default();
    assert!(
        plain
            .analyze_frame(&frame, None, Some(&schema))
            .await
            .is_err()
    );
    assert_eq!(plain.calls().len(), 0);
    let mock = MockVisionProvider::new(MockVisionProviderOptions {
        descriptions: Some(vec!["invalid".into(), r#"{"cx":10}"#.into()]),
        response_schema: true,
        ..Default::default()
    });
    assert!(mock.supports_response_schema());
    assert!(
        mock.analyze_frame(&frame, None, Some(&schema))
            .await
            .is_err()
    );
    let result = mock.analyze_frame(&frame, None, Some(&schema)).await?;
    assert_eq!(result.description, r#"{"cx":10}"#);
    assert_eq!(mock.calls().len(), 2);
    Ok(())
}
