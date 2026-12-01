//! Voice catalog entries and transport feature flags (RFC §12.2).
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::{BitAnd, BitOr};

/// Features advertised by a voice backend. Flags can be combined with `|`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VoiceCapability(u8);

impl VoiceCapability {
    /// No optional capability.
    pub const NONE: Self = Self(0);
    /// Cancel playback.
    pub const INTERRUPTION: Self = Self(1);
    /// Detect a participant interrupting playback.
    pub const BARGE_IN: Self = Self(2);
    /// Acoustic echo cancellation.
    pub const NATIVE_AEC: Self = Self(4);
    /// Automatic gain control.
    pub const NATIVE_AGC: Self = Self(8);
    /// Detect DTMF tones in audio.
    pub const DTMF_INBAND: Self = Self(16);
    /// Receive DTMF through signaling.
    pub const DTMF_SIGNALING: Self = Self(32);
    /// Bridge at the transport level.
    pub const NATIVE_BRIDGE: Self = Self(64);
}
impl BitOr for VoiceCapability {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}
impl BitAnd for VoiceCapability {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

/// A voice advertised by a provider (RFC §12.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoiceInfo {
    /// Exact upstream voice identifier.
    pub id: String,
    /// The provider's name, when reported.
    pub name: Option<String>,
    /// The provider's language, when reported.
    pub language: Option<String>,
    /// The provider's gender, when reported.
    pub gender: Option<String>,
    /// The provider's accent, when reported.
    pub accent: Option<String>,
    /// The provider's description, when reported.
    pub description: Option<String>,
    /// Whether the provider has deprecated this voice.
    #[serde(default)]
    pub deprecated: bool,
    /// Vendor-specific attributes.
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
}
impl VoiceInfo {
    /// A voice for which the provider reports only an identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: None,
            language: None,
            gender: None,
            accent: None,
            description: None,
            deprecated: false,
            attributes: BTreeMap::new(),
        }
    }
}
