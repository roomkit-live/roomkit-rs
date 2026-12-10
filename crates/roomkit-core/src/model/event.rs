//! Events: everything that happens in a room (RFC §4.3, §5.2, §8.5).

use serde::de::{self, DeserializeOwned};
use serde::ser::{self, SerializeMap};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{
    ChannelId, ChannelType, EventContent, EventId, Metadata, ModelError, ParticipantId, RoomId,
    Timestamp, VerificationStatus, Visibility,
};

/// What kind of event it is (RFC §5.2).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventType {
    /// A text, media or rich message.
    #[default]
    Message,
    /// A framework-generated notification.
    System,
    /// The application directs an agent; delivered to it, never stored.
    Instruction,
    /// An event the application reports: what happened outside the
    /// conversation, stored and shown, for the agents to judge (RFC
    /// §10.1.2).
    Report,
    /// A user is typing.
    Typing,
    /// A user has read up to an index.
    ReadReceipt,
    /// A provider confirms delivery.
    DeliveryReceipt,
    /// A user is online, offline or away.
    Presence,
    /// An emoji reaction to another event.
    Reaction,
    /// An edit of a previous message.
    Edit,
    /// A deletion of a previous message.
    Delete,
    /// A participant entered the room.
    ParticipantJoined,
    /// A participant left the room.
    ParticipantLeft,
    /// A pending participant was identified.
    ParticipantIdentified,
    /// A participant's presentation changed.
    ParticipantUpdated,
    /// A channel was attached to the room.
    ChannelAttached,
    /// A channel was detached from the room.
    ChannelDetached,
    /// A channel was muted.
    ChannelMuted,
    /// A channel was unmuted.
    ChannelUnmuted,
    /// A channel binding was modified.
    ChannelUpdated,
    /// A DTMF tone was detected.
    Dtmf,
    /// An audio recording started.
    RecordingStarted,
    /// An audio recording stopped.
    RecordingStopped,
    /// A task was created.
    TaskCreated,
    /// A task was delegated to a child room; never stored.
    TaskDelegated,
    /// A delegated task ended; never stored.
    TaskCompleted,
    /// An observation was recorded.
    Observation,
    /// A tool call started.
    ToolCallStart,
    /// A tool call ended.
    ToolCallEnd,
    /// The application's instruction an agent's turn read, kept by that
    /// agent alone, which its later turns replay at its place (RFC §10.1.1).
    InstructionRead,
}

/// What became of an event (RFC §5.2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventStatus {
    /// Created, not yet processed.
    #[default]
    Pending,
    /// Stored and broadcast; an allowed instruction, never stored, reads
    /// so too (RFC §10.1.1).
    Delivered,
    /// Never set by the framework: a read moves the reading channel's
    /// marker, and a read receipt travels as an ephemeral event (RFC §5.2,
    /// §14.1, §8.4).
    Read,
    /// Delivery failed after every retry.
    Failed,
    /// Refused: by a SYNC hook, by a source that cannot write, by the
    /// chain-depth limit or by the reentry budget (RFC §8.3).
    Blocked,
}

/// The direction an event travelled (RFC §5.2): one way, never both.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EventDirection {
    /// From outside into the room, the default.
    #[default]
    Inbound,
    /// From the room towards outside.
    Outbound,
}

/// Provider-specific channel data, typed per channel (RFC §5.4): Python's
/// `roomkit.models.ChannelData`. Its four members are always written, one
/// not set as `null`, and read with their defaults when absent; the keys a
/// channel writes beside them (an SMS's `segments`, an email's `subject`)
/// are kept at the top level, in [`extra_data`](Self::extra_data), as
/// Python keeps its model's extra fields. A key read twice keeps its last
/// value, as Python reads it.
///
/// ```
/// use roomkit_core::model::ChannelData;
///
/// let data: ChannelData = serde_json::from_str(r#"{"thread_id":"1189","segments":2}"#)?;
/// assert_eq!(data.thread_id.as_deref(), Some("1189"));
/// assert_eq!(
///     serde_json::to_string(&data)?,
///     r#"{"provider":null,"external_id":null,"thread_id":"1189","extra":{},"segments":2}"#
/// );
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChannelData {
    /// The provider that carried the message.
    pub provider: Option<String>,
    /// The provider's reference for the message.
    pub external_id: Option<String>,
    /// The provider's own thread reference, distinct from the event's
    /// [`parent_event_id`](RoomEvent::parent_event_id).
    pub thread_id: Option<String>,
    /// Data written under `extra`.
    pub extra: Metadata,
    /// The other keys, Python's extra fields (`**extra_data`), written
    /// after the members above, in their order. A key put here under a
    /// member's name is that member's, as Python's `ChannelData(**data)`
    /// takes it: written in the member's place, over the field's value,
    /// never twice. Set the members through their fields; a value its member
    /// does not take (a text or `null`, an object for `extra`) fails the
    /// write as JSON, and every store refuses the event that holds it
    /// ([`ModelError::InvalidChannelDataMember`]), as Python's model refuses
    /// it when built.
    pub extra_data: Metadata,
}

impl ChannelData {
    /// Refuses a channel data whose [`extra_data`](Self::extra_data) holds,
    /// under a member's name, a value that member does not take: what its
    /// write as JSON would refuse, and Python's model refuses when built.
    /// Outside the public API.
    ///
    /// # Errors
    ///
    /// Returns [`ModelError::InvalidChannelDataMember`] for the first such
    /// member, in the order the members are written.
    #[doc(hidden)]
    pub fn check(&self) -> Result<(), ModelError> {
        for name in CHANNEL_DATA_MEMBERS {
            let value = self.extra_data.get(name);
            if let Some(refused) = value.and_then(|value| refused_member(name, value)) {
                return Err(refused);
            }
        }
        Ok(())
    }
}

/// The refusal of `value` under the channel data's member `name`, where
/// that member does not take it: a text or `null` for `provider`,
/// `external_id` and `thread_id`, an object for `extra`.
fn refused_member(name: &'static str, value: &serde_json::Value) -> Option<ModelError> {
    let (fits, takes) = if name == "extra" {
        (value.is_object(), "an object")
    } else {
        (value.is_null() || value.is_string(), "a text or null")
    };
    (!fits).then(|| ModelError::InvalidChannelDataMember {
        name,
        takes,
        got: json_type(value),
    })
}

/// The JSON type of `value`, as an error names what it got: never the
/// value itself, which may be a provider's payload or a secret.
fn json_type(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "a boolean",
        serde_json::Value::Number(_) => "a number",
        serde_json::Value::String(_) => "a text",
        serde_json::Value::Array(_) => "an array",
        serde_json::Value::Object(_) => "an object",
    }
}

/// The members of [`ChannelData`], in the order they are written.
const CHANNEL_DATA_MEMBERS: [&str; 4] = ["provider", "external_id", "thread_id", "extra"];

impl Serialize for ChannelData {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.check().map_err(ser::Error::custom)?;
        let others = || {
            self.extra_data
                .iter()
                .filter(|(key, _)| !CHANNEL_DATA_MEMBERS.contains(&key.as_str()))
        };
        let mut map =
            serializer.serialize_map(Some(CHANNEL_DATA_MEMBERS.len() + others().count()))?;
        let texts = [
            ("provider", &self.provider),
            ("external_id", &self.external_id),
            ("thread_id", &self.thread_id),
        ];
        // `check` has refused a key its member does not take.
        for (name, own) in texts {
            match self.extra_data.get(name) {
                None => map.serialize_entry(name, own)?,
                Some(key) => map.serialize_entry(name, key)?,
            }
        }
        match self.extra_data.get("extra") {
            None => map.serialize_entry("extra", &self.extra)?,
            Some(key) => map.serialize_entry("extra", key)?,
        }
        for (key, value) in others() {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for ChannelData {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Read as a map first: a key given twice keeps its first place and
        // its last value, as Python's reader hands its model the keys.
        let mut extra_data = Metadata::deserialize(deserializer)?;
        Ok(Self {
            provider: member(&mut extra_data, "provider")?,
            external_id: member(&mut extra_data, "external_id")?,
            thread_id: member(&mut extra_data, "thread_id")?,
            extra: member(&mut extra_data, "extra")?,
            extra_data,
        })
    }
}

/// The member `name` taken out of `data`, its default when absent. A value
/// the member does not take is refused naming the member, as Python's
/// model names it (`channel_data.thread_id`), and the value's JSON type,
/// never the value ([`ModelError::InvalidChannelDataMember`]).
fn member<T: DeserializeOwned + Default, E: de::Error>(
    data: &mut Metadata,
    name: &'static str,
) -> Result<T, E> {
    let Some(value) = data.shift_remove(name) else {
        return Ok(T::default());
    };
    if let Some(refused) = refused_member(name, &value) {
        return Err(E::custom(refused));
    }
    serde_json::from_value(value).map_err(E::custom)
}

/// Where an event came from (RFC §5.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSource {
    /// The channel that produced the event.
    pub channel_id: ChannelId,
    /// That channel's type.
    pub channel_type: ChannelType,
    /// The direction the event travelled, `inbound` by default.
    #[serde(default)]
    pub direction: EventDirection,
    /// The human behind the event, when there is one.
    #[serde(default)]
    pub participant_id: Option<ParticipantId>,
    /// The sender's verification when the event was received (RFC §11.7).
    #[serde(default)]
    pub verification: Option<VerificationStatus>,
    /// An external system's reference.
    #[serde(default)]
    pub external_id: Option<String>,
    /// The provider or backend that carried the event.
    #[serde(default)]
    pub provider: Option<String>,
    /// The provider's original payload, preserved unmodified.
    #[serde(default)]
    pub raw_payload: Metadata,
    /// The provider's message id.
    #[serde(default)]
    pub provider_message_id: Option<String>,
}

impl EventSource {
    /// An inbound source with no participant, provider data or
    /// verification; an outbound one is written by struct update,
    /// `EventSource { direction: EventDirection::Outbound, ..EventSource::new(…) }`.
    pub fn new(channel_id: ChannelId, channel_type: ChannelType) -> Self {
        Self {
            channel_id,
            channel_type,
            direction: EventDirection::Inbound,
            participant_id: None,
            verification: None,
            external_id: None,
            provider: None,
            raw_payload: Metadata::new(),
            provider_message_id: None,
        }
    }
}

/// A record of something that happened in a room (RFC §5.2).
///
/// Once committed, an event keeps its index and its status (RFC §4.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RoomEvent {
    /// The event's id.
    pub id: EventId,
    /// The room it belongs to.
    pub room_id: RoomId,
    /// What kind of event it is, `message` by default: Python's `type`, a
    /// raw identifier in Rust.
    #[serde(rename = "type", default)]
    pub r#type: EventType,
    /// Where it came from.
    pub source: EventSource,
    /// What it says.
    pub content: EventContent,
    /// What became of it.
    #[serde(default)]
    pub status: EventStatus,
    /// What refused it, when it is blocked.
    #[serde(default)]
    pub blocked_by: Option<String>,
    /// Who may see it; an empty value read from a store or the wire reads
    /// `none` (RFC §7.3).
    #[serde(default, deserialize_with = "super::visibility::on_event")]
    pub visibility: Visibility,
    /// The intelligence channels asked to act; `None` leaves it to the room
    /// (RFC §19.3).
    #[serde(default)]
    pub addressed_to: Option<Vec<ChannelId>>,
    /// Where the answers to it may go, at any depth of its cascade (RFC
    /// §5.2, §5.12, §8.5); `None` restricts nothing. A response carries the
    /// scope it was answered within, intersected with any its channel gave
    /// it, and a hook's modify may narrow it, never widen or clear it (RFC
    /// §9.4, gap G-073). An empty value read from a store or the wire reads
    /// `none` (RFC §7.3).
    #[serde(default, deserialize_with = "super::visibility::scope_on_event")]
    pub response_visibility: Option<Visibility>,
    /// Its position in the room's timeline, assigned at commit; an
    /// instruction's is provisional, the index the room's next event takes
    /// (RFC §10.1.1 rule 5).
    #[serde(default)]
    pub index: u64,
    /// How many response hops separate it from the external event that
    /// started its chain (RFC §8.3).
    #[serde(default)]
    pub chain_depth: u32,
    /// The root of its in-app thread, as RFC §10.1 step 8 stores it.
    #[serde(default)]
    pub parent_event_id: Option<EventId>,
    /// The event this response answers (RFC §8.5).
    #[serde(default)]
    pub responds_to: Option<EventId>,
    /// The integrator's external reference.
    #[serde(default)]
    pub correlation_id: Option<String>,
    /// The key that prevents a duplicate (RFC §13.4).
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// When it was created.
    pub created_at: Timestamp,
    /// Integrator-defined data.
    #[serde(default)]
    pub metadata: Metadata,
    /// Provider-specific structured data, its keys no member names kept
    /// as they came (RFC §5.4).
    #[serde(default)]
    pub channel_data: ChannelData,
    /// Per-channel delivery outcomes.
    #[serde(default)]
    pub delivery_results: Metadata,
}

impl RoomEvent {
    /// A pending `message` event with the RFC defaults, a fresh id and the
    /// current instant, as the Python implementation's model defaults fill
    /// them: visible to all, unaddressed, chain depth 0, index 0 until it is
    /// committed. A caller sets the other fields by struct update.
    #[cfg(feature = "system-environment")]
    pub fn new(room_id: RoomId, source: EventSource, content: impl Into<EventContent>) -> Self {
        use crate::ops::{Environment, SystemEnvironment};
        let environment = SystemEnvironment;
        Self::at(
            environment.new_event_id(),
            room_id,
            EventType::Message,
            source,
            content,
            environment.now(),
        )
    }

    /// Refuses an event whose content its constructor would have refused,
    /// or whose channel data holds a member's key its member does not take
    /// ([`ChannelData::check`]), and writes the content it keeps as its
    /// constructor writes it ([`EventContent::check`]). Outside the public
    /// API.
    ///
    /// # Errors
    ///
    /// Returns what the content's constructor would have returned, or
    /// [`ModelError::InvalidChannelDataMember`].
    #[doc(hidden)]
    pub fn check(&mut self) -> Result<(), ModelError> {
        self.content.check()?;
        self.channel_data.check()
    }

    /// [`RoomEvent::new`] with its id, type and instant given: what the
    /// core's operations build from their environment. Outside the public
    /// API.
    #[doc(hidden)]
    pub fn at(
        id: EventId,
        room_id: RoomId,
        r#type: EventType,
        source: EventSource,
        content: impl Into<EventContent>,
        created_at: Timestamp,
    ) -> Self {
        Self {
            id,
            room_id,
            r#type,
            source,
            content: content.into(),
            status: EventStatus::Pending,
            blocked_by: None,
            visibility: Visibility::All,
            addressed_to: None,
            response_visibility: None,
            index: 0,
            chain_depth: 0,
            parent_event_id: None,
            responds_to: None,
            correlation_id: None,
            idempotency_key: None,
            created_at,
            metadata: Metadata::new(),
            channel_data: ChannelData::default(),
            delivery_results: Metadata::new(),
        }
    }
}

/// A thread's summary, keyed by its root event (RFC §14.1): how many
/// replies the root received and the instant of the last, what a "N
/// replies · last reply at" affordance shows without reading the replies.
/// A store's `get_thread_summaries` returns it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSummary {
    /// The thread's root.
    pub root_event_id: EventId,
    /// How many replies the root received.
    #[serde(default)]
    pub reply_count: u64,
    /// When the last of them was created.
    #[serde(default)]
    pub last_reply_at: Option<Timestamp>,
}

impl ThreadSummary {
    /// The summary of a root with no reply yet. A caller sets the other
    /// fields by struct update.
    pub fn new(root_event_id: EventId) -> Self {
        Self {
            root_event_id,
            reply_count: 0,
            last_reply_at: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::model::TextContent;

    fn event() -> RoomEvent {
        RoomEvent::at(
            EventId::new("evt_1").unwrap(),
            RoomId::new("room_1").unwrap(),
            EventType::Message,
            EventSource::new(ChannelId::new("sms").unwrap(), ChannelType::SMS),
            TextContent::new("Bonjour"),
            Timestamp::UNIX_EPOCH,
        )
    }

    #[test]
    fn an_event_serializes_its_type_under_the_rfc_field_name() {
        let json = serde_json::to_value(event()).unwrap();
        assert_eq!(json["type"], json!("message"));
    }

    #[test]
    fn a_minimal_event_deserializes_with_the_rfc_defaults() {
        let parsed: RoomEvent = serde_json::from_value(json!({
            "id": "evt_1",
            "room_id": "room_1",
            "type": "message",
            "source": { "channel_id": "sms", "channel_type": "sms", "direction": "inbound" },
            "content": { "type": "text", "body": "Bonjour" },
            "created_at": "1970-01-01T00:00:00Z",
        }))
        .unwrap();
        assert_eq!(parsed, event());
    }

    /// Python's model defaults: an event without `type` is a message, a
    /// source without `direction` inbound.
    #[test]
    fn an_event_without_type_and_direction_reads_message_and_inbound() {
        let parsed: RoomEvent = serde_json::from_value(json!({
            "id": "evt_1",
            "room_id": "room_1",
            "source": { "channel_id": "sms", "channel_type": "sms" },
            "content": { "type": "text", "body": "Bonjour" },
            "created_at": "1970-01-01T00:00:00Z",
        }))
        .unwrap();
        assert_eq!(parsed, event());
    }

    #[test]
    fn a_bidirectional_source_direction_is_refused() {
        let parsed = serde_json::from_value::<EventSource>(json!({
            "channel_id": "sms",
            "channel_type": "sms",
            "direction": "bidirectional",
        }));
        assert!(parsed.is_err());
    }

    #[test]
    fn event_types_serialize_in_snake_case() {
        assert_eq!(
            serde_json::to_value(EventType::ToolCallEnd).unwrap(),
            json!("tool_call_end")
        );
        assert_eq!(
            serde_json::to_value(EventType::InstructionRead).unwrap(),
            json!("instruction_read")
        );
    }
}
