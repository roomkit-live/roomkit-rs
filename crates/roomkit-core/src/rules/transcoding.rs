//! What a channel receives when it cannot carry an event's content
//! (RFC §6.6).

use crate::model::{
    ChannelCapabilities, ChannelMediaType, CompositeContent, EditContent, EventContent,
    LocationContent, MediaContent, RichContent, SystemContent, TextContent,
};

/// The content a channel with `capabilities` receives for `content`
/// (RFC §6.6).
///
/// - A content the channel carries is delivered unchanged; one it does not
///   is replaced by its text form ([`text_of`]), the fallback every channel
///   takes. A file is carried only when the channel takes it
///   ([`takes_file`], RFC §5.8).
/// - An edit or a delete is delivered unchanged to a channel that supports
///   the operation natively, as its text form otherwise; a native edit whose
///   new content holds a file the channel does not take is delivered with
///   that new content transcoded (RFC §5.8).
/// - A composite is transcoded part by part; when every part ends up as
///   text, it becomes one text, its text form: the parts joined by a
///   newline, an empty one skipped (gaps G-007, G-072).
/// - System and tool-call contents are delivered unchanged.
/// - These texts are then cut to the channel's `max_length`, counted in
///   Unicode code points; a cut text ends with `...` within the limit,
///   unless the limit is below 4 code points (gap G-008): a text's and a
///   system notice's body (its code and data kept), a rich text's body,
///   with no regard for its markup, and its plain text (its format,
///   buttons, cards and quick replies kept), a native edit's new content
///   by the same rules, and each such part of a composite. A media's
///   caption is cut alike to the smaller of `caption_max_length` and
///   `max_length`, for a platform that takes less of a caption than of a
///   text. A template is never cut, alone, in a composite or in an edit:
///   it is checked against the model approved for it, which a cut would
///   break. Nothing else is cut.
pub(crate) fn transcode(
    content: &EventContent,
    capabilities: &ChannelCapabilities,
) -> EventContent {
    let transcoded = transcode_content(content, capabilities);
    let limits = Limits {
        text: capabilities.max_length,
        caption: [capabilities.caption_max_length, capabilities.max_length]
            .into_iter()
            .flatten()
            .min(),
    };
    truncate(transcoded, limits)
}

/// What the author wrote in `content` (RFC §6.6): its text, a media's caption,
/// a voice message's transcript, never a file name or a type, since a name read
/// in `nova.png` would address an agent; `None` for content of another kind.
/// Python's `content_words`.
#[must_use]
pub fn content_words(content: &EventContent) -> Option<String> {
    match content {
        EventContent::Text(text) => Some(text.body.clone()),
        EventContent::Rich(rich) => {
            Some(rich.plain_text.clone().unwrap_or_else(|| rich.body.clone()))
        }
        EventContent::Media(media) => Some(media.caption.clone().unwrap_or_default()),
        EventContent::Audio(audio) => Some(audio.transcript.clone().unwrap_or_default()),
        EventContent::Video(_) => Some(String::new()),
        EventContent::Composite(composite) => {
            let parts: Vec<String> = composite
                .parts()
                .iter()
                .filter_map(content_words)
                .filter(|part| !part.is_empty())
                .collect();
            Some(parts.join("\n"))
        }
        EventContent::Location(_)
        | EventContent::System(_)
        | EventContent::Template(_)
        | EventContent::Edit(_)
        | EventContent::Delete(_)
        | EventContent::ToolCall(_) => None,
    }
}

/// The text a reader takes from a content (RFC §6.6): its text, each media
/// as its label, a location's coordinates in decimal with a point
/// (`45.0`), a system notice as its body, a tool call as
/// `[Tool call: <name>]`, a composite's parts in order, one per line, an
/// empty one skipped (gap G-072). An instruction's fingerprint is of it.
///
/// A media's label names its URL only when the URL is an `http` or `https`
/// link, its MIME type otherwise: never a `data:` URI or an application
/// reference.
pub fn text_of(content: &EventContent) -> String {
    match content {
        EventContent::Text(text) => text.body.clone(),
        EventContent::Rich(rich) => rich.plain_text.clone().unwrap_or_else(|| rich.body.clone()),
        EventContent::Media(media) => {
            let label = media
                .caption
                .as_deref()
                .or(media.filename.as_deref())
                .unwrap_or_else(|| link_or_type(&media.url, &media.mime_type));
            format!("[Media: {label}]")
        }
        EventContent::Audio(audio) => audio.transcript.clone().unwrap_or_else(|| {
            format!(
                "[Voice message: {}]",
                link_or_type(&audio.url, &audio.mime_type)
            )
        }),
        EventContent::Video(video) => {
            format!("[Video: {}]", link_or_type(&video.url, &video.mime_type))
        }
        EventContent::Location(location) => location_text(location),
        EventContent::Composite(composite) => lines(composite.parts()),
        EventContent::System(system) => system.body.clone(),
        EventContent::Template(template) => template
            .body
            .clone()
            .unwrap_or_else(|| format!("[Template: {}]", template.template_id)),
        EventContent::Edit(edit) => format!("Correction: {}", text_of(&edit.new_content)),
        EventContent::Delete(_) => "[Message deleted]".to_owned(),
        EventContent::ToolCall(tool_call) => format!("[Tool call: {}]", tool_call.tool_name),
    }
}

/// The texts of `parts`, one per line, an empty one taking none (gap
/// G-072).
fn lines(parts: &[EventContent]) -> String {
    parts
        .iter()
        .map(text_of)
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn transcode_content(content: &EventContent, capabilities: &ChannelCapabilities) -> EventContent {
    match content {
        EventContent::Text(_) | EventContent::System(_) | EventContent::ToolCall(_) => {
            content.clone()
        }
        EventContent::Rich(_) => carried_or_text(content, ChannelMediaType::Rich, capabilities),
        EventContent::Media(media) => native_or_text(
            content,
            capabilities.carries(ChannelMediaType::Media) && takes_file(capabilities, media),
        ),
        EventContent::Location(_) => {
            carried_or_text(content, ChannelMediaType::Location, capabilities)
        }
        EventContent::Audio(_) => carried_or_text(content, ChannelMediaType::Audio, capabilities),
        EventContent::Video(_) => carried_or_text(content, ChannelMediaType::Video, capabilities),
        EventContent::Template(_) => {
            carried_or_text(content, ChannelMediaType::Template, capabilities)
        }
        EventContent::Edit(edit) => transcode_edit(content, edit, capabilities),
        EventContent::Delete(_) => native_or_text(content, capabilities.supports_delete),
        EventContent::Composite(composite) => transcode_composite(composite, capabilities),
    }
}

fn carried_or_text(
    content: &EventContent,
    media_type: ChannelMediaType,
    capabilities: &ChannelCapabilities,
) -> EventContent {
    native_or_text(content, capabilities.carries(media_type))
}

/// Whether a channel of `capabilities` takes the file `media` (RFC §5.8):
/// its type is listed by a non-empty `supported_media_types`, compared
/// without parameters and whatever the case, and its known size is within
/// `max_media_size_bytes`. An empty list takes every type; no limit, or a
/// file of unknown size, any size. Python's `takes_file`.
fn takes_file(capabilities: &ChannelCapabilities, media: &MediaContent) -> bool {
    if !capabilities.supported_media_types.is_empty() {
        let wanted = bare_type(&media.mime_type);
        if !capabilities
            .supported_media_types
            .iter()
            .any(|listed| bare_type(listed) == wanted)
        {
            return false;
        }
    }
    match (capabilities.max_media_size_bytes, media.size_bytes) {
        (Some(limit), Some(size)) => size <= limit,
        _ => true,
    }
}

/// Whether a channel of `capabilities` takes every file `content` holds
/// (RFC §5.8): a file itself, a composite's parts, an edit's new content.
/// Python's `takes_files_of`.
fn takes_files_of(capabilities: &ChannelCapabilities, content: &EventContent) -> bool {
    match content {
        EventContent::Media(media) => takes_file(capabilities, media),
        EventContent::Composite(composite) => composite
            .parts()
            .iter()
            .all(|part| takes_files_of(capabilities, part)),
        EventContent::Edit(edit) => takes_files_of(capabilities, &edit.new_content),
        EventContent::Text(_)
        | EventContent::Rich(_)
        | EventContent::Location(_)
        | EventContent::Audio(_)
        | EventContent::Video(_)
        | EventContent::System(_)
        | EventContent::Template(_)
        | EventContent::Delete(_)
        | EventContent::ToolCall(_) => true,
    }
}

/// `mime_type` without its parameters, lower-case (`image/jpeg`).
fn bare_type(mime_type: &str) -> String {
    mime_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_lowercase()
}

/// An edit for a channel of `capabilities`: its text form where the channel
/// does not edit natively; unchanged where it does and takes every file of
/// its new content; delivered natively all the same otherwise, its new
/// content transcoded, so that a file the channel does not take is never
/// sent for the provider to refuse (RFC §5.8, §6.6).
fn transcode_edit(
    content: &EventContent,
    edit: &EditContent,
    capabilities: &ChannelCapabilities,
) -> EventContent {
    if !capabilities.supports_edit || takes_files_of(capabilities, &edit.new_content) {
        return native_or_text(content, capabilities.supports_edit);
    }
    EventContent::Edit(EditContent {
        new_content: Box::new(transcode_content(&edit.new_content, capabilities)),
        ..edit.clone()
    })
}

fn native_or_text(content: &EventContent, native: bool) -> EventContent {
    if native {
        content.clone()
    } else {
        TextContent::new(text_of(content)).into()
    }
}

fn transcode_composite(
    composite: &CompositeContent,
    capabilities: &ChannelCapabilities,
) -> EventContent {
    let parts: Vec<EventContent> = composite
        .parts()
        .iter()
        .map(|part| transcode_content(part, capabilities))
        .collect();
    if parts
        .iter()
        .all(|part| matches!(part, EventContent::Text(_)))
    {
        return TextContent::new(lines(&parts)).into();
    }
    // Each part is replaced by its own transcoding, which never nests deeper.
    EventContent::Composite(CompositeContent::from_derived_parts(parts))
}

/// The limits a channel cuts a content's texts to, `None` for none (RFC
/// §6.6).
#[derive(Clone, Copy)]
struct Limits {
    /// A text's, a system notice's and a rich text's: `max_length`.
    text: Option<u64>,
    /// A media's caption: the smaller of `caption_max_length` and
    /// `max_length`.
    caption: Option<u64>,
}

fn truncate(content: EventContent, limits: Limits) -> EventContent {
    match content {
        EventContent::Text(text) => EventContent::Text(TextContent {
            body: truncate_body(text.body, limits.text),
            ..text
        }),
        EventContent::System(system) => EventContent::System(SystemContent {
            body: truncate_body(system.body, limits.text),
            ..system
        }),
        EventContent::Rich(rich) => EventContent::Rich(RichContent {
            body: truncate_body(rich.body, limits.text),
            plain_text: rich
                .plain_text
                .map(|plain| truncate_body(plain, limits.text)),
            ..rich
        }),
        EventContent::Media(media) => EventContent::Media(MediaContent {
            caption: media
                .caption
                .map(|caption| truncate_body(caption, limits.caption)),
            ..media
        }),
        EventContent::Edit(edit) => EventContent::Edit(EditContent {
            new_content: Box::new(truncate(*edit.new_content, limits)),
            ..edit
        }),
        EventContent::Composite(composite) => {
            let parts = composite
                .into_parts()
                .into_iter()
                .map(|part| truncate(part, limits))
                .collect();
            // Truncation changes no part's kind.
            EventContent::Composite(CompositeContent::from_derived_parts(parts))
        }
        EventContent::Location(_)
        | EventContent::Audio(_)
        | EventContent::Video(_)
        | EventContent::Template(_)
        | EventContent::Delete(_)
        | EventContent::ToolCall(_) => content,
    }
}

/// What ends a cut text: three ASCII dots, since U+2026 would turn an SMS
/// into UCS-2 and shrink its segments (gap G-008).
const CUT_MARKER: &str = "...";

/// `body` cut to `max_length` code points; the same string when it fits
/// or when there is no limit.
fn truncate_body(body: String, max_length: Option<u64>) -> String {
    let Some(max_length) = max_length else {
        return body;
    };
    let max_length = usize::try_from(max_length).unwrap_or(usize::MAX);
    if body.chars().count() <= max_length {
        return body;
    }
    let marker_length = CUT_MARKER.chars().count();
    if max_length > marker_length {
        let kept: String = body.chars().take(max_length - marker_length).collect();
        kept + CUT_MARKER
    } else {
        body.chars().take(max_length).collect()
    }
}

fn link_or_type<'content>(url: &'content str, mime_type: &'content str) -> &'content str {
    if is_link(url) { url } else { mime_type }
}

fn is_link(url: &str) -> bool {
    url.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    })
}

fn location_text(location: &LocationContent) -> String {
    let coordinates = format!(
        "({}, {})",
        coordinate_text(location.latitude.degrees()),
        coordinate_text(location.longitude.degrees())
    );
    match location.label.as_deref().or(location.address.as_deref()) {
        Some(name) => format!("[Location: {name} {coordinates}]"),
        None => format!("[Location: {coordinates}]"),
    }
}

/// A coordinate as a text form writes it (RFC §6.6, gap G-072): the
/// shortest decimal that reads back as the same binary64, which `f64`'s
/// `Display` writes with no exponent, and a digit after the point at least,
/// so that `45` reads `45.0` as every implementation writes it.
fn coordinate_text(degrees: f64) -> String {
    let text = degrees.to_string();
    if text.contains('.') {
        text
    } else {
        text + ".0"
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use pretty_assertions::assert_eq;
    use serde_json::Value;

    use super::*;
    use crate::model::{
        AudioContent, DeleteContent, DeleteType, EditContent, EventId, Latitude, Longitude,
        MediaContent, Metadata, RichContent, RichFormat, SystemContent, TemplateContent,
        ToolCallContent, ToolCallStatus, VideoContent,
    };

    fn text_only() -> ChannelCapabilities {
        ChannelCapabilities::default()
    }

    fn carrying(media_types: &[ChannelMediaType]) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: media_types.iter().copied().collect::<BTreeSet<_>>(),
            ..ChannelCapabilities::default()
        }
    }

    fn body_of(content: &EventContent) -> &str {
        let EventContent::Text(text) = content else {
            panic!("expected text content, got {content:?}");
        };
        &text.body
    }

    fn rich(body: &str, plain_text: Option<&str>) -> EventContent {
        EventContent::Rich(RichContent {
            body: body.to_owned(),
            format: RichFormat::Markdown,
            plain_text: plain_text.map(str::to_owned),
            buttons: Vec::new(),
            cards: Vec::new(),
            quick_replies: Vec::new(),
        })
    }

    fn media(url: &str, caption: Option<&str>, filename: Option<&str>) -> EventContent {
        EventContent::Media(MediaContent {
            url: url.to_owned(),
            mime_type: "image/jpeg".to_owned(),
            filename: filename.map(str::to_owned),
            caption: caption.map(str::to_owned),
            size_bytes: None,
        })
    }

    fn audio(url: &str, transcript: Option<&str>) -> EventContent {
        EventContent::Audio(AudioContent {
            url: url.to_owned(),
            duration_seconds: None,
            mime_type: "audio/ogg".to_owned(),
            transcript: transcript.map(str::to_owned),
        })
    }

    fn location(label: Option<&str>, address: Option<&str>) -> EventContent {
        EventContent::Location(LocationContent {
            latitude: Latitude::new(45.5).unwrap(),
            longitude: Longitude::new(-73.6).unwrap(),
            label: label.map(str::to_owned),
            address: address.map(str::to_owned),
        })
    }

    fn template(body: Option<&str>) -> EventContent {
        EventContent::Template(TemplateContent {
            template_id: "welcome".to_owned(),
            language: "en".to_owned(),
            parameters: BTreeMap::new(),
            body: body.map(str::to_owned),
        })
    }

    fn edit(new_body: &str) -> EventContent {
        EventContent::Edit(EditContent {
            target_event_id: EventId::new("evt_1").unwrap(),
            new_content: Box::new(TextContent::new(new_body).into()),
            edit_source: None,
            target_provider_message_ids: None,
        })
    }

    fn delete() -> EventContent {
        EventContent::Delete(DeleteContent {
            target_event_id: EventId::new("evt_1").unwrap(),
            delete_type: DeleteType::Sender,
            reason: None,
            target_provider_message_ids: None,
        })
    }

    fn composite(parts: Vec<EventContent>) -> EventContent {
        EventContent::Composite(CompositeContent::new(parts).unwrap())
    }

    fn transcoded_text(content: &EventContent) -> String {
        body_of(&transcode(content, &text_only())).to_owned()
    }

    #[test]
    fn a_carried_content_is_delivered_unchanged() {
        let content = rich("**hi**", None);
        assert_eq!(
            transcode(&content, &carrying(&[ChannelMediaType::Rich])),
            content
        );
    }

    #[test]
    fn rich_content_falls_back_to_its_plain_text() {
        assert_eq!(transcoded_text(&rich("**hi**", Some("hi"))), "hi");
    }

    #[test]
    fn rich_content_without_plain_text_falls_back_to_its_body_unchanged() {
        assert_eq!(transcoded_text(&rich("**hi**", None)), "**hi**");
    }

    #[test]
    fn media_falls_back_to_its_caption() {
        let content = media(
            "https://example.com/a.jpg",
            Some("The receipt"),
            Some("a.jpg"),
        );
        assert_eq!(transcoded_text(&content), "[Media: The receipt]");
    }

    #[test]
    fn media_without_caption_falls_back_to_its_filename() {
        let content = media("https://example.com/a.jpg", None, Some("a.jpg"));
        assert_eq!(transcoded_text(&content), "[Media: a.jpg]");
    }

    #[test]
    fn media_with_only_a_link_falls_back_to_the_link() {
        let content = media("https://example.com/a.jpg", None, None);
        assert_eq!(
            transcoded_text(&content),
            "[Media: https://example.com/a.jpg]"
        );
    }

    #[test]
    fn media_behind_a_data_uri_falls_back_to_its_type() {
        let content = media("data:image/jpeg;base64,AAAA", None, None);
        assert_eq!(transcoded_text(&content), "[Media: image/jpeg]");
    }

    #[test]
    fn audio_falls_back_to_its_transcript() {
        let content = audio("https://example.com/a.ogg", Some("call me back"));
        assert_eq!(transcoded_text(&content), "call me back");
    }

    #[test]
    fn audio_without_transcript_falls_back_to_a_voice_message_label() {
        let content = audio("https://example.com/a.ogg", None);
        assert_eq!(
            transcoded_text(&content),
            "[Voice message: https://example.com/a.ogg]"
        );
    }

    #[test]
    fn audio_behind_a_reference_never_shows_the_reference() {
        let content = audio("store://recordings/42", None);
        assert_eq!(transcoded_text(&content), "[Voice message: audio/ogg]");
    }

    #[test]
    fn video_falls_back_to_a_video_label() {
        let content = EventContent::Video(VideoContent {
            url: "https://example.com/a.mp4".to_owned(),
            duration_seconds: None,
            mime_type: "video/mp4".to_owned(),
            thumbnail_url: None,
        });
        assert_eq!(
            transcoded_text(&content),
            "[Video: https://example.com/a.mp4]"
        );
    }

    #[test]
    fn location_falls_back_to_its_label_and_coordinates() {
        let content = location(Some("Head office"), Some("1 Main St"));
        assert_eq!(
            transcoded_text(&content),
            "[Location: Head office (45.5, -73.6)]"
        );
    }

    #[test]
    fn location_without_label_falls_back_to_its_address() {
        let content = location(None, Some("1 Main St"));
        assert_eq!(
            transcoded_text(&content),
            "[Location: 1 Main St (45.5, -73.6)]"
        );
    }

    #[test]
    fn location_without_name_falls_back_to_its_coordinates() {
        assert_eq!(
            transcoded_text(&location(None, None)),
            "[Location: (45.5, -73.6)]"
        );
    }

    /// RFC §6.6, gap G-072: a coordinate reads as the shortest decimal that
    /// reads back as the same binary64, with a digit after the point at
    /// least and never an exponent, the cases the Python implementation
    /// tests too.
    #[test]
    fn a_location_s_coordinates_read_in_decimal_with_a_point() {
        let read: Vec<String> = [(45.0, -73.0), (5e-05, -1.5e-07), (45.5, -73.6)]
            .into_iter()
            .map(|(latitude, longitude)| {
                text_of(&EventContent::Location(LocationContent {
                    latitude: Latitude::new(latitude).unwrap(),
                    longitude: Longitude::new(longitude).unwrap(),
                    label: None,
                    address: None,
                }))
            })
            .collect();
        assert_eq!(
            read,
            [
                "[Location: (45.0, -73.0)]",
                "[Location: (0.00005, -0.00000015)]",
                "[Location: (45.5, -73.6)]",
            ]
        );
    }

    #[test]
    fn template_falls_back_to_its_body() {
        assert_eq!(transcoded_text(&template(Some("Welcome!"))), "Welcome!");
    }

    #[test]
    fn template_without_body_falls_back_to_its_id() {
        assert_eq!(transcoded_text(&template(None)), "[Template: welcome]");
    }

    #[test]
    fn an_edit_falls_back_to_a_correction() {
        assert_eq!(transcoded_text(&edit("meet at 3")), "Correction: meet at 3");
    }

    /// RFC §6.6: a channel that does not edit natively receives one text,
    /// `Correction: ` and the text form of the new content, even when that
    /// content is a composite holding a part the channel carries (gap
    /// G-072).
    #[test]
    fn an_edit_of_a_composite_falls_back_to_one_correction() {
        let new_content = composite(vec![
            TextContent::new("Here is the receipt").into(),
            media("https://example.com/a.jpg", None, Some("a.jpg")),
        ]);
        let edit = EventContent::Edit(EditContent {
            target_event_id: EventId::new("evt_1").unwrap(),
            new_content: Box::new(new_content),
            edit_source: None,
            target_provider_message_ids: None,
        });
        let capabilities = carrying(&[ChannelMediaType::Text, ChannelMediaType::Media]);
        assert_eq!(
            transcode(&edit, &capabilities),
            TextContent::new("Correction: Here is the receipt\n[Media: a.jpg]").into()
        );
    }

    #[test]
    fn an_edit_reaches_a_channel_that_edits_natively_unchanged() {
        let capabilities = ChannelCapabilities {
            supports_edit: true,
            ..text_only()
        };
        assert_eq!(
            transcode(&edit("meet at 3"), &capabilities),
            edit("meet at 3")
        );
    }

    #[test]
    fn a_delete_falls_back_to_a_deleted_notice() {
        assert_eq!(transcoded_text(&delete()), "[Message deleted]");
    }

    #[test]
    fn a_delete_reaches_a_channel_that_deletes_natively_unchanged() {
        let capabilities = ChannelCapabilities {
            supports_delete: true,
            ..text_only()
        };
        assert_eq!(transcode(&delete(), &capabilities), delete());
    }

    /// An empty part takes no line of its own (gap G-072).
    #[test]
    fn a_composite_of_text_fallbacks_becomes_one_text() {
        let content = composite(vec![
            TextContent::new("Here is the receipt").into(),
            TextContent::new("").into(),
            media("https://example.com/a.jpg", None, Some("a.jpg")),
        ]);
        assert_eq!(
            transcoded_text(&content),
            "Here is the receipt\n[Media: a.jpg]"
        );
    }

    #[test]
    fn a_composite_keeps_the_parts_the_channel_carries() {
        let photo = media("https://example.com/a.jpg", None, Some("a.jpg"));
        let content = composite(vec![TextContent::new("Receipt").into(), photo.clone()]);
        let capabilities = carrying(&[ChannelMediaType::Text, ChannelMediaType::Media]);
        assert_eq!(transcode(&content, &capabilities), content);
    }

    #[test]
    fn a_system_content_is_delivered_unchanged() {
        let content = EventContent::System(SystemContent::new("room created"));
        assert_eq!(transcode(&content, &text_only()), content);
    }

    #[test]
    fn a_tool_call_content_is_delivered_unchanged() {
        let content = EventContent::ToolCall(ToolCallContent {
            tool_name: "lookup".to_owned(),
            tool_id: "call_1".to_owned(),
            arguments: Metadata::new(),
            result: Value::Null,
            status: ToolCallStatus::Pending,
            duration_ms: None,
            error: None,
            structured_content: None,
            outcome: None,
            refused_but_ran: false,
            intent: None,
            references: Vec::new(),
        });
        assert_eq!(transcode(&content, &text_only()), content);
    }

    /// A system notice with a code and data, as the cut must keep them.
    fn notice(body: &str) -> SystemContent {
        let mut data = Metadata::new();
        data.insert("at".to_owned(), Value::from("12:00"));
        SystemContent {
            body: body.to_owned(),
            code: Some("maintenance".to_owned()),
            data,
        }
    }

    /// `body` cut to `max_length` as a text, checking that a system
    /// notice's body is cut the same way, its code and data kept.
    fn cut_to(max_length: u64, body: &str) -> String {
        let capabilities = ChannelCapabilities {
            max_length: Some(max_length),
            ..text_only()
        };
        let cut = body_of(&transcode(&TextContent::new(body).into(), &capabilities)).to_owned();
        assert_eq!(
            transcode(&notice(body).into(), &capabilities),
            EventContent::System(notice(&cut))
        );
        cut
    }

    #[test]
    fn a_cut_text_or_notice_ends_with_the_marker_within_the_limit() {
        assert_eq!(cut_to(6, "élèves présents"), "élè...");
    }

    #[test]
    fn a_cut_of_a_text_or_notice_counts_code_points() {
        assert_eq!(cut_to(4, "élève!").chars().count(), 4);
    }

    #[test]
    fn a_limit_below_four_cuts_a_text_or_notice_without_the_marker() {
        assert_eq!(cut_to(3, "élève!"), "élè");
    }

    #[test]
    fn text_within_the_max_length_is_unchanged() {
        let capabilities = ChannelCapabilities {
            max_length: Some(10),
            ..text_only()
        };
        let content = EventContent::from(TextContent::new("short"));
        assert_eq!(transcode(&content, &capabilities), content);
    }

    #[test]
    fn a_fallback_text_is_cut_to_the_max_length() {
        let capabilities = ChannelCapabilities {
            max_length: Some(7),
            ..text_only()
        };
        assert_eq!(body_of(&transcode(&delete(), &capabilities)), "[Mes...");
    }

    #[test]
    fn the_text_and_system_parts_of_a_kept_composite_are_cut_to_the_max_length() {
        let photo = media("https://example.com/a.jpg", None, None);
        let content = composite(vec![
            TextContent::new("Receipt attached").into(),
            notice("Maintenance at noon").into(),
            photo.clone(),
        ]);
        let capabilities = ChannelCapabilities {
            max_length: Some(7),
            ..carrying(&[ChannelMediaType::Text, ChannelMediaType::Media])
        };
        assert_eq!(
            transcode(&content, &capabilities),
            composite(vec![
                TextContent::new("Rece...").into(),
                notice("Main...").into(),
                photo
            ])
        );
    }

    fn limited(max_length: u64, media_types: &[ChannelMediaType]) -> ChannelCapabilities {
        ChannelCapabilities {
            max_length: Some(max_length),
            supports_edit: true,
            ..carrying(media_types)
        }
    }

    fn paying_rich(body: &str, format: RichFormat, plain_text: Option<&str>) -> RichContent {
        let mut pay = Metadata::new();
        pay.insert("text".to_owned(), Value::from("Pay"));
        pay.insert("callback_data".to_owned(), Value::from("pay"));
        RichContent {
            body: body.to_owned(),
            format,
            plain_text: plain_text.map(str::to_owned),
            buttons: vec![pay],
            cards: Vec::new(),
            quick_replies: vec!["Later".to_owned()],
        }
    }

    #[test]
    fn a_rich_text_s_body_and_plain_text_are_cut_with_no_regard_for_its_markup() {
        let capabilities = limited(8, &[ChannelMediaType::Text, ChannelMediaType::Rich]);
        let markdown = paying_rich(
            "**Thank you** for calling",
            RichFormat::Markdown,
            Some("Thank you for calling"),
        );
        assert_eq!(
            transcode(&markdown.clone().into(), &capabilities),
            EventContent::Rich(RichContent {
                body: "**Tha...".to_owned(),
                plain_text: Some("Thank...".to_owned()),
                ..markdown
            })
        );
        let html = paying_rich(
            "<a href=\"https://example.com\">pricing</a>",
            RichFormat::Html,
            None,
        );
        assert_eq!(
            transcode(&html.clone().into(), &capabilities),
            EventContent::Rich(RichContent {
                body: "<a hr...".to_owned(),
                ..html
            })
        );
    }

    #[test]
    fn a_media_s_caption_is_cut_to_the_max_length() {
        let capabilities = limited(8, &[ChannelMediaType::Text, ChannelMediaType::Media]);
        let photo =
            |caption: &str| media("https://example.com/a.jpg", Some(caption), Some("a.jpg"));
        assert_eq!(
            transcode(&photo("Thank you for calling"), &capabilities),
            photo("Thank...")
        );
        let tiny = limited(3, &[ChannelMediaType::Text, ChannelMediaType::Media]);
        assert_eq!(
            transcode(&photo("Thank you for calling"), &tiny),
            photo("Tha")
        );
    }

    #[test]
    fn a_native_edit_s_new_content_is_cut_part_by_part() {
        let capabilities = limited(8, &[ChannelMediaType::Text, ChannelMediaType::Media]);
        let edit_to = |new_content: EventContent| {
            EventContent::Edit(EditContent::new(
                EventId::new("evt_1").unwrap(),
                new_content,
            ))
        };
        let photo = |caption: &str| media("https://example.com/a.jpg", Some(caption), None);
        assert_eq!(
            transcode(
                &edit_to(TextContent::new("Thank you for holding").into()),
                &capabilities
            ),
            edit_to(TextContent::new("Thank...").into())
        );
        assert_eq!(
            transcode(
                &edit_to(composite(vec![
                    TextContent::new("Thank you for holding").into(),
                    photo("A new drawing of the hall"),
                ])),
                &capabilities
            ),
            edit_to(composite(vec![
                TextContent::new("Thank...").into(),
                photo("A new..."),
            ]))
        );
    }

    /// A channel taking rich texts, files and native edits, its texts
    /// limited to `max_length` and its captions to `caption_max_length`.
    fn captioned(max_length: Option<u64>, caption_max_length: u64) -> ChannelCapabilities {
        let media_types = [
            ChannelMediaType::Text,
            ChannelMediaType::Rich,
            ChannelMediaType::Media,
        ];
        ChannelCapabilities {
            max_length,
            caption_max_length: Some(caption_max_length),
            supports_edit: true,
            ..carrying(&media_types)
        }
    }

    /// `content` alone, as the part of a composite a file keeps whole, and
    /// as a native edit's new content.
    fn held(content: EventContent) -> [EventContent; 3] {
        let uncaptioned = media("https://example.com/b.jpg", None, None);
        [
            content.clone(),
            composite(vec![content.clone(), uncaptioned]),
            EventContent::Edit(EditContent::new(EventId::new("evt_1").unwrap(), content)),
        ]
    }

    #[test]
    fn a_caption_is_cut_to_the_smaller_of_its_limit_and_max_length() {
        let photo = |caption: &str| media("https://example.com/a.jpg", Some(caption), None);
        let cases = [
            (Some(8), 6, "Tha..."),
            (Some(8), 20, "Thank..."),
            (None, 6, "Tha..."),
            (None, 3, "Tha"),
        ];
        for (max_length, caption_max_length, caption) in cases {
            let capabilities = captioned(max_length, caption_max_length);
            let cut: Vec<EventContent> = held(photo("Thank you for calling"))
                .iter()
                .map(|content| transcode(content, &capabilities))
                .collect();
            assert_eq!(
                cut,
                held(photo(caption)),
                "max_length {max_length:?}, caption_max_length {caption_max_length}"
            );
        }
    }

    #[test]
    fn a_caption_limit_leaves_every_other_text_to_max_length() {
        let capabilities = captioned(None, 3);
        let calling = "Thank you for calling";
        let texts = [
            TextContent::new(calling).into(),
            notice(calling).into(),
            paying_rich(calling, RichFormat::Markdown, Some(calling)).into(),
        ];
        for text in texts {
            for content in held(text) {
                assert_eq!(transcode(&content, &capabilities), content);
            }
        }
    }

    #[test]
    fn a_template_is_never_cut_alone_in_a_composite_or_in_an_edit() {
        let capabilities = limited(8, &[ChannelMediaType::Text, ChannelMediaType::Template]);
        let order = template(Some("Your order is ready for pickup"));
        assert_eq!(transcode(&order, &capabilities), order);
        assert_eq!(
            transcode(
                &composite(vec![order.clone(), TextContent::new("Thank you").into()]),
                &capabilities
            ),
            composite(vec![order.clone(), TextContent::new("Thank...").into()])
        );
        let edit_to = EventContent::Edit(EditContent::new(EventId::new("evt_1").unwrap(), order));
        assert_eq!(transcode(&edit_to, &capabilities), edit_to);
    }

    fn file(mime_type: &str, size_bytes: Option<u64>) -> EventContent {
        EventContent::Media(MediaContent {
            url: "https://example.com/f".to_owned(),
            mime_type: mime_type.to_owned(),
            filename: None,
            caption: Some("A file".to_owned()),
            size_bytes,
        })
    }

    fn taking_jpeg_up_to(limit: u64) -> ChannelCapabilities {
        ChannelCapabilities {
            supported_media_types: vec!["image/jpeg".to_owned()],
            max_media_size_bytes: Some(limit),
            supports_edit: true,
            ..carrying(&[ChannelMediaType::Text, ChannelMediaType::Media])
        }
    }

    #[test]
    fn a_file_the_channel_does_not_take_reaches_it_as_its_text() {
        let capabilities = taking_jpeg_up_to(1000);
        for refused in [file("image/png", Some(10)), file("image/jpeg", Some(1001))] {
            assert_eq!(
                transcoded_text_for(&refused, &capabilities),
                "[Media: A file]"
            );
        }
        for taken in [
            file("image/jpeg", Some(1000)),
            file("Image/JPEG; quality=high", Some(10)),
            file("image/jpeg", None),
        ] {
            assert_eq!(transcode(&taken, &capabilities), taken);
        }
    }

    #[test]
    fn a_channel_with_no_type_list_and_no_limit_takes_every_file() {
        let capabilities = carrying(&[ChannelMediaType::Text, ChannelMediaType::Media]);
        let content = file("application/pdf", Some(u64::MAX));
        assert_eq!(transcode(&content, &capabilities), content);
    }

    #[test]
    fn a_native_edit_s_file_the_channel_does_not_take_reaches_it_as_its_text() {
        let capabilities = taking_jpeg_up_to(1000);
        let edit_to = |new_content: EventContent| {
            EventContent::Edit(EditContent::new(
                EventId::new("evt_1").unwrap(),
                new_content,
            ))
        };
        assert_eq!(
            transcode(&edit_to(file("image/png", Some(10))), &capabilities),
            edit_to(TextContent::new("[Media: A file]").into())
        );
        let taken = edit_to(file("image/jpeg", Some(10)));
        assert_eq!(transcode(&taken, &capabilities), taken);
    }

    fn transcoded_text_for(content: &EventContent, capabilities: &ChannelCapabilities) -> String {
        body_of(&transcode(content, capabilities)).to_owned()
    }
}
