//! Read attachments in the serving executor's environment (§6.4).

use super::TurnHost;
use crate::{AttachedMedia, MediaResolver};

impl TurnHost {
    /// The serving executor's media resolver
    /// ([`RoomKitOptions::media_resolver`](crate::RoomKitOptions::media_resolver)),
    /// which an AI channel's turn asks for a reference's bytes. Not a
    /// public verb.
    #[doc(hidden)]
    pub fn media_resolver(&self) -> Option<MediaResolver> {
        self.shared.kit.wiring()?.env.media_resolver()
    }

    /// The serving executor's attached-media reader
    /// ([`RoomKitOptions::attached_media`](crate::RoomKitOptions::attached_media)),
    /// with which an AI channel's turn reads its events. Not a public verb.
    #[doc(hidden)]
    pub fn attached_media(&self) -> Option<AttachedMedia> {
        self.shared.kit.wiring()?.env.attached_media()
    }
}
