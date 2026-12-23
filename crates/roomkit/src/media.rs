//! The application's readers of an author's media (RFC §6.4): Python's
//! `MediaResolver` and `AttachedMedia`, handed to the kit
//! (`RoomKitOptions::media_resolver`, `RoomKitOptions::attached_media`),
//! which serve every AI channel registered on it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use roomkit_core::model::{
    CompositeContent, EventContent, EventType, MediaContent, RoomEvent, RoomId, TextContent,
};
use roomkit_core::rules::edits::is_deleted;
use roomkit_core::rules::transcript::{
    DEFAULT_MAX_AUTHOR_IMAGES, IMAGE_UNAVAILABLE, Image, image_mention, is_reference,
    vision_image_type,
};

use crate::ChannelError;

/// What an [`AttachedMedia`] reader calls: the media an event names.
type Reading = dyn Fn(&RoomEvent) -> Result<Vec<MediaContent>, ChannelError> + Send + Sync;

/// What a [`MediaResolver`]'s call is: a future of the bytes, or of none.
type Resolving = Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, ChannelError>> + Send>>;

/// An application's resolver (RFC §6.4), Python's `MediaResolver`:
/// `(media, room_id)` to the bytes of the media a reference names, or
/// `None` when it has none to give. Handed to the kit
/// ([`RoomKitOptions::media_resolver`](crate::RoomKitOptions::media_resolver)),
/// it serves every AI channel registered on it, asked afresh as each turn
/// is built: the store and every broadcast carry the reference alone. Any
/// participant can write a reference: answer only for a media the room
/// `room_id` may show, `None` for any other. A resolver that fails, Python's
/// that raises, gives none: the channel logs it and reads an image
/// unavailable, never a failed turn.
///
/// ```
/// use roomkit::MediaResolver;
///
/// let resolver = MediaResolver::new(|media, _room_id| async move {
///     Ok((media.url == "app-media://photo-1").then(|| vec![1, 2, 3, 4]))
/// });
/// # let _ = resolver;
/// ```
#[derive(Clone)]
pub struct MediaResolver(Arc<dyn Fn(MediaContent, RoomId) -> Resolving + Send + Sync>);

impl MediaResolver {
    /// The resolver calling `resolve` with each media and its room.
    pub fn new<F, Fut>(resolve: F) -> Self
    where
        F: Fn(MediaContent, RoomId) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<Vec<u8>>, ChannelError>> + Send + 'static,
    {
        Self(Arc::new(move |media, room_id| {
            Box::pin(resolve(media, room_id))
        }))
    }

    /// The bytes of `media` for the room `room_id`: Python's
    /// `await resolver(media, room_id)`.
    pub fn call(
        &self,
        media: MediaContent,
        room_id: RoomId,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, ChannelError>> + Send + 'static {
        (self.0)(media, room_id)
    }
}

impl std::fmt::Debug for MediaResolver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MediaResolver")
    }
}

/// An application's reader of the media an event carries outside its
/// content (RFC §6.4), Python's `AttachedMedia`: `event` to the media it
/// names, the same ones in the same order every time it is asked, since an
/// image is known by its event and its place. Handed to the kit
/// ([`RoomKitOptions::attached_media`](crate::RoomKitOptions::attached_media)),
/// it serves every AI channel registered on it: each reads the events of a
/// turn with the media named after their own content, the store and the
/// broadcasts keeping the events as stored. A reader that fails, Python's
/// that raises, names none for that event: the channel logs it and reads
/// the event as it is, never a failed turn.
///
/// ```
/// use roomkit::AttachedMedia;
/// use roomkit::model::MediaContent;
///
/// let reader = AttachedMedia::new(|event| {
///     let Some(url) = event.metadata.get("photo").and_then(|url| url.as_str()) else {
///         return Ok(Vec::new());
///     };
///     Ok(vec![MediaContent::new(url, "image/png")?])
/// });
/// # let _ = reader;
/// ```
#[derive(Clone)]
pub struct AttachedMedia(Arc<Reading>);

impl AttachedMedia {
    /// The reader calling `read` with each event.
    pub fn new<F>(read: F) -> Self
    where
        F: Fn(&RoomEvent) -> Result<Vec<MediaContent>, ChannelError> + Send + Sync + 'static,
    {
        Self(Arc::new(read))
    }

    /// The media `event` carries outside its content: Python's
    /// `reader(event)`.
    ///
    /// # Errors
    ///
    /// The reader's own failure, which the channel logs, naming none.
    pub fn call(&self, event: &RoomEvent) -> Result<Vec<MediaContent>, ChannelError> {
        (self.0)(event)
    }
}

impl std::fmt::Debug for AttachedMedia {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AttachedMedia")
    }
}

/// The kit's readers of an author's media, which its AI channels' turns
/// read (RFC §6.4).
#[derive(Clone, Debug, Default)]
pub(crate) struct KitMedia {
    pub(crate) media_resolver: Option<MediaResolver>,
    pub(crate) attached_media: Option<AttachedMedia>,
}

/// `event` as an AI channel reads it (RFC §6.4): its content, then the
/// media the application's `reader` names for it, as the parts of one
/// composite. The event itself when the reader names none, an
/// instruction, the application's own direction, as it is, and a deleted
/// event with its content withheld, its media with it (§10.3). Python's
/// `with_attached_media`.
pub fn with_attached_media(event: &RoomEvent, reader: Option<&AttachedMedia>) -> RoomEvent {
    let Some(reader) = reader else {
        return event.clone();
    };
    if event.r#type == EventType::Instruction || is_deleted(event) {
        return event.clone();
    }
    let attached = match reader.call(event) {
        Ok(attached) if !attached.is_empty() => attached,
        Ok(_) => return event.clone(),
        Err(error) => {
            tracing::warn!(target: "roomkit::ai", event_id = %event.id, %error, "the attached-media reader failed");
            return event.clone();
        }
    };
    // A media the content model refuses fails the reader, as building it
    // fails Python's reader.
    let Some(attached) = checked(attached) else {
        tracing::warn!(target: "roomkit::ai", event_id = %event.id, "the attached-media reader named a media URL the content model refuses");
        return event.clone();
    };
    match followed_by(&event.content, attached) {
        Some(content) => RoomEvent {
            content,
            ..event.clone()
        },
        None => event.clone(),
    }
}

/// `attached` as the content model writes it (RFC §6.4): a link's scheme in
/// lower case; `None` when it refuses one, which a struct literal skips.
fn checked(attached: Vec<MediaContent>) -> Option<Vec<MediaContent>> {
    attached
        .into_iter()
        .map(|media| {
            let url = MediaContent::new(media.url.clone(), media.mime_type.clone())
                .ok()?
                .url;
            Some(MediaContent { url, ..media })
        })
        .collect()
}

/// `content`'s parts then `attached`; a text without words gives them its
/// place. `None` when the parts make no composite. Python's
/// `_followed_by`.
fn followed_by(content: &EventContent, attached: Vec<MediaContent>) -> Option<EventContent> {
    let mut parts: Vec<EventContent> = if let EventContent::Composite(composite) = content {
        composite.parts().to_vec()
    } else if matches!(content, EventContent::Text(text) if text.body.trim().is_empty()) {
        Vec::new()
    } else {
        vec![content.clone()]
    };
    parts.extend(attached.into_iter().map(EventContent::Media));
    if parts.len() == 1 {
        return parts.pop();
    }
    CompositeContent::new(parts)
        .ok()
        .map(EventContent::Composite)
}

/// The image `media`, a reference, names, as the application's `resolver`
/// gives it for `room`; `None` when it gives none to send: Python's
/// `_resolved`, whose mention its caller writes.
pub async fn resolved_image(
    media: &MediaContent,
    room: &RoomId,
    resolver: &MediaResolver,
) -> Option<Image> {
    match resolver.call(media.clone(), room.clone()).await {
        Ok(data) => data.and_then(|data| Image::from_bytes(&data, &vision_image_type(media))),
        Err(error) => {
            tracing::warn!(target: "roomkit::ai", room_id = %room, %error, "the media resolver failed on an image");
            None
        }
    }
}

/// The newest of `images` a delegation hands its worker (RFC §23.3 step 4),
/// each reference resolved for `parent`, the room whose media it is: the
/// worker's own room holds none. One that does not resolve reads as an
/// image unavailable. Python's `delegated_images`.
pub(crate) async fn delegated_images(
    images: &[MediaContent],
    parent: &RoomId,
    resolver: Option<&MediaResolver>,
) -> Vec<EventContent> {
    let newest = images.len().saturating_sub(DEFAULT_MAX_AUTHOR_IMAGES);
    let prepared = images.iter().skip(newest).map(|media| async move {
        if !is_reference(&media.url) {
            return EventContent::Media(media.clone());
        }
        let image = match resolver {
            Some(resolver) => resolved_image(media, parent, resolver).await,
            None => None,
        };
        match image {
            Some(image) => EventContent::Media(MediaContent {
                url: image.url().to_owned(),
                ..media.clone()
            }),
            None => TextContent::new(image_mention(IMAGE_UNAVAILABLE, media)).into(),
        }
    });
    futures_util::future::join_all(prepared).await
}
