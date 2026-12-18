use super::{Arc, ChannelError, Run, Value, field, lock, optional};
use roomkit::video::{
    Overlay, OverlayContent, OverlayFilter, OverlayRenderer, SubtitleManager,
    SubtitleManagerOptions, VideoPipelineConfig,
};
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Pixel(pub(super) Mutex<Vec<String>>);
impl OverlayRenderer for Pixel {
    fn overlay_type(&self) -> &'static str {
        "text"
    }
    fn render(
        &self,
        canvas: &mut [u8],
        overlay: &Overlay,
        _width: u32,
        _height: u32,
    ) -> Result<(), ChannelError> {
        let OverlayContent::Text(text) = &overlay.content else {
            return Err("expected text".into());
        };
        lock(&self.0).push(text.clone());
        if let Some(red) = text.bytes().next() {
            *canvas.first_mut().ok_or("missing RGB pixel")? = red;
        }
        Ok(())
    }
}

pub(super) fn install(
    run: &Run,
    spec: &Value,
    config: &mut VideoPipelineConfig,
) -> Result<Arc<Pixel>, String> {
    let pixel = Arc::new(Pixel::default());
    let subtitles = optional::<bool>(spec, "subtitles")?.unwrap_or(false);
    if spec.get("overlays").is_some() || subtitles {
        let filter = Arc::new(OverlayFilter::new(vec![Arc::<Pixel>::clone(&pixel)]));
        for entry in optional::<Vec<Value>>(spec, "overlays")?.unwrap_or_default() {
            filter.add_overlay(Overlay {
                id: field(&entry, "id")?,
                content: field::<String>(&entry, "content")?.into(),
                z_order: field(&entry, "z_order")?,
                ..Default::default()
            });
        }
        if subtitles {
            SubtitleManager::new(
                run.kit(),
                Arc::clone(&filter),
                SubtitleManagerOptions {
                    room_id: Some(field(spec, "room_id")?),
                    ..Default::default()
                },
            )
            .map_err(|e| e.to_string())?;
        }
        config.filters.insert(0, filter);
    }
    Ok(pixel)
}
