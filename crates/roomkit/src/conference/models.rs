//! Conference control-plane data (RFC §12.10.2).
use crate::model::{Metadata, ParticipantId, RoomId, Timestamp};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Optional backend features. Combine them using the bitwise OR operator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConferenceCapability(u8);

impl ConferenceCapability {
    /// No optional capabilities.
    pub const NONE: Self = Self(0);
    /// A separately published screen share.
    pub const SCREEN_SHARE: Self = Self(1);
    /// A dial-in gateway.
    pub const SIP_GATEWAY: Self = Self(2);
    /// Changes of dominant speaker.
    pub const ACTIVE_SPEAKER: Self = Self(4);
    /// Per-participant connectivity reports.
    pub const CONNECTION_QUALITY: Self = Self(8);
    /// The bot may publish video.
    pub const VIDEO_PUBLISH: Self = Self(16);
    /// A moderator may unmute a remote track.
    pub const REMOTE_UNMUTE: Self = Self(32);
    /// A session's grants may change without reconnecting.
    pub const BOT_GRANT_UPDATE: Self = Self(64);
    /// End-to-end encryption between clients.
    pub const E2EE: Self = Self(128);
}

impl std::ops::BitOr for ConferenceCapability {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl std::ops::BitAnd for ConferenceCapability {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

/// The media carried by a published track.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrackKind {
    /// A microphone or screen-share audio.
    Audio,
    /// A camera.
    Video,
    /// Shared screen video.
    ScreenShare,
}

/// A track reported by the conference backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConferenceTrack {
    /// Track identifier assigned by the backend.
    pub id: String,
    /// Room in which this track is published.
    pub room_id: RoomId,
    /// Identity of the publisher.
    pub participant_id: ParticipantId,
    /// Kind of media.
    pub kind: TrackKind,
    /// Whether the publisher muted this track.
    pub muted: bool,
    /// Backend-specific information.
    pub metadata: Metadata,
}

impl ConferenceTrack {
    /// Describe a new, unmuted track.
    pub fn new(
        id: String,
        room_id: RoomId,
        participant_id: ParticipantId,
        kind: TrackKind,
    ) -> Self {
        Self {
            id,
            room_id,
            participant_id,
            kind,
            muted: false,
            metadata: Metadata::new(),
        }
    }
}

/// An arrival or departure reported by the backend, separate from room membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConferenceParticipant {
    /// Identity shared with the room roster.
    pub participant_id: ParticipantId,
    /// Name to use when the room has none.
    pub display_name: Option<String>,
    /// Connection time reported by the backend.
    pub connected_at: Timestamp,
    /// Tracks already published by the participant.
    pub tracks: Vec<ConferenceTrack>,
    /// Attributes including any supplied by the client.
    pub metadata: Metadata,
    /// Only the attributes verified by the backend. None means it cannot distinguish them.
    pub asserted_metadata: Option<Metadata>,
}

impl ConferenceParticipant {
    /// A participant arriving now with no reported attributes.
    pub fn new(participant_id: ParticipantId) -> Self {
        Self {
            participant_id,
            display_name: None,
            connected_at: SystemEnvironment.now(),
            tracks: Vec::new(),
            metadata: Metadata::new(),
            asserted_metadata: None,
        }
    }
}

/// Rights requested from the conference backend for one identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "RFC §12.10 grants are independent permissions"
)]
pub struct ConferenceGrants {
    /// Publish a microphone.
    pub publish_audio: bool,
    /// Publish camera video.
    pub publish_video: bool,
    /// Publish a screen.
    pub publish_screen_share: bool,
    /// Receive media.
    pub subscribe: bool,
    /// Moderate other users.
    pub moderate: bool,
    /// Hide the participant from other clients.
    pub hidden: bool,
    /// Share system audio in addition to the screen.
    pub publish_screen_share_audio: bool,
}

impl Default for ConferenceGrants {
    fn default() -> Self {
        Self {
            publish_audio: true,
            publish_video: true,
            publish_screen_share: true,
            subscribe: true,
            moderate: false,
            hidden: false,
            publish_screen_share_audio: false,
        }
    }
}

/// The capabilities a bot needs for this meeting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForBotOptions {
    /// Publish audio when the bot speaks.
    pub speaks: bool,
    /// Subscribe to the human participants.
    pub listens: bool,
}

impl Default for ForBotOptions {
    fn default() -> Self {
        Self {
            speaks: false,
            listens: true,
        }
    }
}

impl ConferenceGrants {
    /// A visible bot, limited to the audio directions it needs.
    pub fn for_bot(options: ForBotOptions) -> Self {
        Self {
            publish_audio: options.speaks,
            publish_video: false,
            publish_screen_share: false,
            subscribe: options.listens,
            ..Self::default()
        }
    }
    /// A hidden listener.
    pub fn observer() -> Self {
        Self {
            hidden: true,
            ..Self::for_bot(ForBotOptions::default())
        }
    }
}

/// A credential the application returns to the admitted client.
#[derive(Clone, PartialEq, Eq)]
pub struct ConferenceAccess {
    /// Conference endpoint.
    pub url: String,
    /// Secret to present to the backend.
    pub token: String,
    /// Expiration reported by the backend.
    pub expires_at: Option<Timestamp>,
    /// Additional connection details for this client.
    pub provider_data: Metadata,
}

impl ConferenceAccess {
    /// Credentials without a declared expiration or additional data.
    pub fn new(url: String, token: String) -> Self {
        Self {
            url,
            token,
            expires_at: None,
            provider_data: Metadata::new(),
        }
    }
}

impl fmt::Debug for ConferenceAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConferenceAccess")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// The bot's connection reported by a conference backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BotSession {
    /// Backend session ID.
    pub id: String,
    /// Room the bot joined.
    pub room_id: RoomId,
    /// Identity used on the connection.
    pub identity: String,
    /// Start of the session.
    pub joined_at: Timestamp,
    /// Provider's session data.
    pub metadata: Metadata,
}

impl BotSession {
    /// A newly established session.
    pub fn new(id: String, room_id: RoomId, identity: String) -> Self {
        Self {
            id,
            room_id,
            identity,
            joined_at: SystemEnvironment.now(),
            metadata: Metadata::new(),
        }
    }
}
