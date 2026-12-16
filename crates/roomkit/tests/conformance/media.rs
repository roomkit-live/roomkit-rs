//! The kit's readers of an author's media (roomkit-specs
//! `conformance/README.md`, "Setup"): `setup.kit.media_resolver` answers
//! each reference it names with its bytes, written in base64, recording
//! each call under `media_resolver`, and `setup.kit.attached_media` names
//! as an event's media the media contents its metadata lists under `key`,
//! and fails for an event whose metadata holds its `fails_on` (RFC §6.4).

use std::collections::HashMap;
use std::sync::atomic::Ordering;

use roomkit::model::EventContent;
use roomkit::{AttachedMedia, MediaResolver, RoomKitOptions};
use serde_json::{Value, json};

use crate::identity::RunSlot;
use crate::run::lock;

/// The kit's media readers a scenario's `setup.kit` names, over `options`:
/// the resolver records its calls into the run `slot` holds.
pub(crate) fn kit_options<S>(
    mut options: RoomKitOptions<S>,
    kit: &Value,
    slot: &RunSlot,
) -> RoomKitOptions<S> {
    options.media_resolver = resolver(&kit["media_resolver"], slot);
    options.attached_media = reader(&kit["attached_media"]);
    options
}

pub(crate) fn resolver(spec: &Value, slot: &RunSlot) -> Option<MediaResolver> {
    let media = spec["media"].as_object()?;
    let held: HashMap<String, Vec<u8>> = media
        .iter()
        .filter_map(|(url, data)| Some((url.clone(), decoded(data.as_str()?)?)))
        .collect();
    let slot = slot.clone();
    Some(MediaResolver::new(move |media, room_id| {
        if let Some(run) = slot
            .run()
            .filter(|run| run.recording.load(Ordering::SeqCst))
        {
            let call = json!({ "url": media.url, "room_id": room_id });
            lock(&run.observed).media_resolver.push(call);
        }
        let bytes = held.get(&media.url).cloned();
        async move { Ok(bytes) }
    }))
}

pub(crate) fn reader(spec: &Value) -> Option<AttachedMedia> {
    let key = spec["key"].as_str()?.to_owned();
    let fails_on = spec["fails_on"].as_str().map(str::to_owned);
    Some(AttachedMedia::new(move |event| {
        if let Some(fails_on) = &fails_on
            && event.metadata.contains_key(fails_on)
        {
            return Err(format!("cannot read the media of {}", event.id).into());
        }
        let records = event.metadata.get(&key).and_then(Value::as_array);
        Ok(records
            .into_iter()
            .flatten()
            .filter_map(|record| match serde_json::from_value(record.clone()) {
                Ok(EventContent::Media(media)) => Some(media),
                _ => None,
            })
            .collect())
    }))
}

/// The bytes `text` writes in standard base64, padded; `None` for a text
/// that is no such base64.
fn decoded(text: &str) -> Option<Vec<u8>> {
    let value = |byte: u8| match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    let data = text.trim_end_matches('=').as_bytes();
    let mut bytes = Vec::with_capacity(data.len() * 3 / 4);
    let (mut word, mut bits) = (0u32, 0u32);
    for &byte in data {
        word = (word << 6) | u32::from(value(byte)?);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push(u8::try_from((word >> bits) & 0xff).ok()?);
        }
    }
    Some(bytes)
}

pub(crate) fn voice_session(
    spec: &Value,
) -> Result<std::sync::Arc<roomkit::voice::VoiceSession>, String> {
    use crate::calls::{field, optional};
    use roomkit::voice::{VoiceSession, VoiceSessionOptions};
    Ok(std::sync::Arc::new(VoiceSession::new(
        field(spec, "id")?,
        field(spec, "room_id")?,
        field(spec, "participant_id")?,
        field(spec, "channel_id")?,
        VoiceSessionOptions {
            metadata: optional(spec, "metadata")?.unwrap_or_default(),
            ..Default::default()
        },
    )))
}

pub(crate) fn snapshot(session: &roomkit::model::InboundSession) -> Result<Value, String> {
    let s = session
        .downcast::<roomkit::voice::VoiceSession>()
        .ok_or("expected the original voice session")?;
    Ok(
        json!({"id":s.id,"room_id":s.room_id,"participant_id":s.participant_id,"channel_id":s.channel_id,"metadata":*lock(&s.metadata)}),
    )
}

pub(crate) fn parse_session(spec: &Value) -> Result<Value, String> {
    use crate::calls::{field, optional};
    use roomkit::voice::{ParseVoiceSessionOptions, parse_voice_session};
    let message = parse_voice_session(
        voice_session(&spec["session"])?,
        field(spec, "channel_id")?,
        ParseVoiceSessionOptions {
            metadata: optional(spec, "metadata")?,
        },
    );
    let mut result = crate::calls::dump(&message);
    result["session"] = snapshot(message.session.as_ref().ok_or("voice session missing")?)?;
    Ok(result)
}
