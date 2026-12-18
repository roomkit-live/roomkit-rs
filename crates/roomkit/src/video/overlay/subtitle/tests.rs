use super::*;
use crate::{
    ChannelError, RoomKitOptions,
    model::Room,
    video::{OverlayContent, VideoFilterProvider},
};

#[tokio::test]
async fn translated_lines_restart_after_reset() -> Result<(), ChannelError> {
    let kit = RoomKit::new(RoomKitOptions::default());
    let filter = Arc::new(OverlayFilter::default());
    let stage = Arc::clone(&filter);
    let manager = SubtitleManager::new(
        &kit,
        Arc::clone(&filter),
        SubtitleManagerOptions {
            position: OverlayPosition::TopLeft,
            translate_fn: Some(Arc::new(move |words| {
                let stage = Arc::clone(&stage);
                Box::pin(async move {
                    if words == "late" {
                        stage.reset();
                    }
                    words.to_uppercase()
                })
            })),
            ..Default::default()
        },
    )?;
    let ctx = RoomContext::new(Room::new(RoomId::new("test")?));
    let current = || filter.get_overlay(SUBTITLE_OVERLAY_ID).map(|o| o.content);
    for word in ["one", "two", "three"] {
        manager.0.receive(ctx.clone(), word.into()).await;
    }
    assert_eq!(current(), Some(OverlayContent::from("TWO\nTHREE")));
    manager.0.receive(ctx.clone(), "late".into()).await;
    assert_eq!(current(), None);
    manager.0.receive(ctx.clone(), "next".into()).await;
    assert_eq!(current(), Some("NEXT".into()));
    assert_eq!(
        filter.get_overlay(SUBTITLE_OVERLAY_ID).map(|o| o.position),
        Some(OverlayPosition::TopLeft)
    );
    manager.clear();
    assert_eq!(current(), Some("".into()));
    filter.reset();
    manager.set_text("manual".into());
    assert_eq!(current(), Some("manual".into()));
    filter.close()?;
    manager.0.receive(ctx, "ignored".into()).await;
    assert_eq!(current(), None);
    kit.close().await?;
    Ok(())
}
