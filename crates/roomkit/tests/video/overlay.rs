use super::{Arc, ChannelError, VideoFrame, VideoFrameOptions};
use roomkit::video::{
    FilterContext, Overlay, OverlayFilter, OverlayRenderer, OverlayUpdate, VideoFilterProvider,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
struct Counter(AtomicUsize);
impl OverlayRenderer for Counter {
    fn overlay_type(&self) -> &'static str {
        "text"
    }
    fn render(
        &self,
        canvas: &mut [u8],
        _: &Overlay,
        _width: u32,
        _height: u32,
    ) -> Result<(), ChannelError> {
        canvas.fill(255);
        Ok(())
    }
    fn invalidate_cache(&self, _id: &str) {
        self.0.fetch_add(1, Relaxed);
    }
}

#[test]
fn a_replacement_refreshes_pixels_and_keeps_its_place() -> Result<(), ChannelError> {
    let renderer = Arc::new(Counter::default());
    let filter = OverlayFilter::new(vec![Arc::<Counter>::clone(&renderer)]);
    for id in ["a", "b", "a"] {
        filter.add_overlay(Overlay {
            id: id.into(),
            content: "old".into(),
            ..Default::default()
        });
    }
    assert_eq!(renderer.0.load(Relaxed), 1);
    let mut context = FilterContext::default();
    let frame = VideoFrame::new(
        vec![1, 2, 3].into(),
        VideoFrameOptions {
            width: 1,
            height: 1,
            codec: "raw_rgb24".into(),
            sequence: 7,
            ..Default::default()
        },
    )?;
    let output = filter.filter(&frame, &mut context)?;
    assert_eq!(output.sequence, 7);
    assert_eq!(output.data.as_ref(), [255; 3]);
    assert_eq!(frame.data.as_ref(), [1, 2, 3]);
    assert_eq!(
        context.metadata.get("overlay_ids"),
        Some(&json!(["a", "b"]))
    );
    let before = filter.get_overlay("a").ok_or("missing layer")?;
    filter.update_overlay(
        "a",
        OverlayUpdate {
            content: Some("new".into()),
            z_order: Some(1),
            ..Default::default()
        },
    );
    let updated = filter.get_overlay("a").ok_or("missing layer")?;
    assert_eq!(before.content, "old".into());
    assert_eq!(updated.content, "new".into());
    assert_eq!(updated.version, 1);
    filter.filter(&frame, &mut context)?;
    assert_eq!(
        context.metadata.get("overlay_ids"),
        Some(&json!(["b", "a"]))
    );
    filter.remove_overlay("a");
    assert_eq!(renderer.0.load(Relaxed), 3);
    assert!(filter.get_overlay("a").is_none());
    filter.reset();
    assert_eq!(filter.filter(&frame, &mut context)?, frame);
    Ok(())
}
