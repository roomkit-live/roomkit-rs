//! Typed WebSocket stream callbacks (Appendix A.8).
use crate::model::{EventSource, RoomEvent, RoomId};
use serde::{Deserialize, Serialize};

/// Python's `StreamStart`, `StreamChunk`, `StreamEnd` and `StreamError`, selected by
/// their wire `type`. A chunk is provisional until the corresponding row is stored.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamMessage {
    /// Begins one response.
    StreamStart {
        /// Destination room.
        room_id: RoomId,
        /// Unique within the connection.
        stream_id: String,
        /// Author of the response.
        source: EventSource,
    },
    /// Incremental text and the prefix including that text.
    StreamChunk {
        /// Destination room.
        room_id: RoomId,
        /// Stream that received the delta.
        stream_id: String,
        /// Text since the preceding chunk.
        delta: String,
        /// All provisional text so far.
        text: String,
    },
    /// Ends one response with its persisted cut row or an empty marker.
    StreamEnd {
        /// Destination room.
        room_id: RoomId,
        /// Stream being ended.
        stream_id: String,
        /// Final row or empty marker.
        event: Box<RoomEvent>,
    },
    /// Reports a failure instead of an end.
    StreamError {
        /// Destination room.
        room_id: RoomId,
        /// Stream whose generation failed.
        stream_id: String,
        /// Error reported by the response.
        error: String,
    },
}
