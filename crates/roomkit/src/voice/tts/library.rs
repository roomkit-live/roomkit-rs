//! Custom voices belong to the vendor's store, independently of synthesis (RFC §12.2.4).
use super::{VoiceFuture, VoiceInfo, refusal};
use crate::model::{AudioContent, Timestamp};
use serde::{Deserialize, Serialize};
use std::{fmt, path::Path};

/// A recording borrowed for a single replication call (RFC §17.6).
#[derive(Clone, Copy)]
pub enum VoiceLibraryAudio<'a> {
    /// A recording in a data URI.
    Content(&'a AudioContent),
    /// The contents of a WAV file.
    Bytes(&'a [u8]),
    /// Local path to a WAV file.
    Path(&'a Path),
}

impl fmt::Debug for VoiceLibraryAudio<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VoiceLibraryAudio(..)")
    }
}

/// A vendor refused the recorded consent. Ask for fresh consent before retrying.
#[derive(Debug, thiserror::Error)]
#[error("The voice provider rejected the consent recording")]
pub struct VoiceConsentError;

/// The result of designing or replicating a voice (RFC §12.2.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CustomVoice {
    /// Pass its ID to the vendor's TTS provider.
    pub voice: VoiceInfo,
    /// Whether the vendor keeps a record for the caller's account.
    pub stored: bool,
    /// When the voice ID expires, if known.
    pub expires_at: Option<Timestamp>,
    /// A preview supplied by the vendor.
    pub sample: Option<AudioContent>,
}

impl CustomVoice {
    /// A voice without an announced expiry or preview.
    pub fn new(voice: VoiceInfo, stored: bool) -> Self {
        Self {
            voice,
            stored,
            expires_at: None,
            sample: None,
        }
    }
}

/// Storage preferences for voice creation (RFC §12.2.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DesignVoiceOptions {
    /// Request a stored voice by default. With false, only the returned ID can be used.
    pub store: bool,
    /// Optional display name in the vendor's catalog.
    pub name: Option<String>,
}

impl Default for DesignVoiceOptions {
    fn default() -> Self {
        Self {
            store: true,
            name: None,
        }
    }
}

#[doc(inline)]
pub use DesignVoiceOptions as ReplicateVoiceOptions;

/// A vendor's custom voice store (RFC §12.2.4).
///
/// Call this interface directly. The kit never receives the caller's recordings.
/// Reject unsupported creation or storage modes instead of silently changing them.
pub trait VoiceLibrary: Send + Sync {
    /// Library name, defaulting to the implementing type.
    fn name(&self) -> &str {
        super::provider_name::<Self>()
    }

    /// Whether the library can create a voice from a description.
    fn supports_design(&self) -> bool {
        false
    }

    /// Whether the library can replicate a voice with recorded consent.
    fn supports_replication(&self) -> bool {
        false
    }

    /// Create a voice from a description. The default refuses voice design.
    fn design_voice<'a>(
        &'a self,
        _description: &'a str,
        _options: DesignVoiceOptions,
    ) -> VoiceFuture<'a, CustomVoice> {
        Box::pin(async move {
            Err(refusal(
                "NotImplementedError",
                format!("{} does not design voices", self.name()),
            ))
        })
    }

    /// Replicate a voice using the same person's sample and recorded consent (RFC §17.6).
    ///
    /// Forward consent to a vendor that verifies it. Return [`VoiceConsentError`] on
    /// refusal. Without vendor verification, require explicit confirmation of
    /// external consent before the call. Never retain or log either recording.
    fn replicate_voice<'a>(
        &'a self,
        _sample: VoiceLibraryAudio<'a>,
        _consent: VoiceLibraryAudio<'a>,
        _options: ReplicateVoiceOptions,
    ) -> VoiceFuture<'a, CustomVoice> {
        Box::pin(async move {
            Err(refusal(
                "NotImplementedError",
                format!("{} does not replicate voices", self.name()),
            ))
        })
    }

    /// Look up a stored voice. Unknown and unstored IDs return None.
    fn get_voice<'a>(&'a self, voice_id: &'a str) -> VoiceFuture<'a, Option<CustomVoice>>;

    /// Delete a stored voice. Deleting an unknown ID succeeds.
    fn delete_voice<'a>(&'a self, voice_id: &'a str) -> VoiceFuture<'a>;

    /// Release library resources.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}
