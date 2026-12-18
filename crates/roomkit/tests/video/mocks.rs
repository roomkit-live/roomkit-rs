use roomkit::{
    ChannelError,
    model::{ChannelId, ParticipantId, RoomId},
    video::*,
};
use std::sync::Arc;

fn frame() -> Result<VideoFrame, ChannelError> {
    Ok(VideoFrame::new(
        b"image".as_slice().into(),
        VideoFrameOptions::default(),
    )?)
}

// Python: tests/test_video.py::TestMockVideoBackend::test_connect_creates_session
// Python: tests/test_video.py::TestMockVideoBackend::test_send_video_stream
#[tokio::test]
async fn simulated_camera_preserves_identity_streams_and_session_state() -> Result<(), ChannelError>
{
    let backend = Arc::new(MockVideoBackend::default());
    let (tx, mut received) = tokio::sync::mpsc::unbounded_channel();
    backend.on_session_ready(Arc::new(move |s| {
        drop(tx.send(s));
    }));
    let room = RoomId::new("one")?;
    let session = backend
        .connect(
            &room,
            &ParticipantId::new("alice")?,
            &ChannelId::new("video")?,
            None,
        )
        .await?;
    assert!(Arc::ptr_eq(&session, &received.try_recv()?));
    assert_eq!(backend.list_sessions(&room).len(), 1);
    let chunks = [b"a", b"b"].map(|data| {
        VideoChunk::new(data.as_slice().into(), VideoChunkOptions::default()).map_err(Into::into)
    });
    backend
        .send_video(
            &session,
            VideoOutput::Stream(Box::pin(futures_util::stream::iter(chunks))),
        )
        .await?;
    let snapshot = backend.sent_video();
    Arc::clone(&backend).send_video_sync(Arc::clone(&session), frame()?);
    assert_eq!(
        snapshot,
        vec![(session.id.clone(), bytes::Bytes::from_static(b"ab"))]
    );
    assert_eq!(backend.sent_video().len(), 2);
    backend.disconnect(&session).await?;
    assert_eq!(*session.state.borrow(), VideoSessionState::Ended);
    backend.close().await?;
    assert!(backend.get_session(&session.id).is_none());
    assert_eq!(backend.calls().first().ok_or("no calls")?.method, "close");
    Ok(())
}

// Python: tests/test_video_pipeline.py::TestMockVideoDecoder::test_reset_clears
#[test]
fn pipeline_mocks_expose_snapshots_and_preserve_pixels() -> Result<(), ChannelError> {
    let f = frame()?;
    let decoder = MockVideoDecoderProvider::default();
    let resizer = MockVideoResizerProvider::default();
    let transform = MockVideoTransformProvider::default();
    let filter = MockVideoFilterProvider::default();
    let mut context = FilterContext {
        session_id: "alice".into(),
        ..Default::default()
    };
    assert_eq!(decoder.decode(&f)?, Some(f.clone()));
    assert_eq!(resizer.resize(&f)?, f);
    assert_eq!(transform.transform(&f)?, f);
    assert_eq!(filter.filter(&f, &mut context)?, f);
    context.session_id.clear();
    assert_eq!(
        filter
            .last_context()
            .ok_or("missing filter input")?
            .session_id,
        "alice"
    );
    assert_eq!(transform.last_frame(), Some(f));
    decoder.reset();
    resizer.reset();
    transform.reset();
    assert_eq!(
        (
            decoder.call_count(),
            resizer.call_count(),
            transform.call_count()
        ),
        (0, 0, 0)
    );
    let renderer = MockOverlayRenderer::default();
    let layer = Overlay::new("caption".into(), OverlayContent::Text("hello".into()));
    let mut pixels = [42u8; 3];
    renderer.render(&mut pixels, &layer, 1, 1)?;
    assert_eq!(pixels, [42; 3]);
    assert_eq!(renderer.render_count(), 1);
    renderer.invalidate_cache("caption");
    assert_eq!(renderer.invalidated(), ["caption"]);
    renderer.clear_cache();
    assert_eq!(renderer.invalidated(), Vec::<String>::new());
    Ok(())
}

// Python: tests/test_video.py::TestMockVisionProvider::test_analyze_stream
// Python: tests/test_video.py::TestMockVisionProvider::test_analyze_stream_without_timestamps
#[tokio::test]
async fn scripted_vision_samples_both_timed_and_untimed_frames() -> Result<(), ChannelError> {
    use futures_util::{StreamExt, TryStreamExt, stream};
    use roomkit_ai::vision::MockVisionProvider;
    let mock = MockVisionProvider::default();
    let mut timed = vec![frame()?; 5];
    for (index, item) in (0_u32..).zip(&mut timed) {
        item.timestamp_ms = Some(f64::from(index) * 1000.);
    }
    let observed: Vec<_> = mock
        .analyze_stream(
            stream::iter(timed).boxed(),
            VisionAnalyzeStreamOptions::default(),
        )
        .try_collect()
        .await?;
    assert_eq!(observed.len(), 3);
    let observed: Vec<_> = mock
        .analyze_stream(
            stream::iter(vec![frame()?; 100]).boxed(),
            VisionAnalyzeStreamOptions {
                interval_ms: 1000,
                ..Default::default()
            },
        )
        .try_collect()
        .await?;
    assert!((3..=4).contains(&observed.len()));
    assert_eq!(mock.calls().len(), 3 + observed.len());
    Ok(())
}
