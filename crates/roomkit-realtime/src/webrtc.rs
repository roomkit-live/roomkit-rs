//! Signaling for a caller-owned peer (RFC §12.4.3). SDP stays out of debug logs.
use roomkit::ChannelError;
use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Media {
    Audio,
    Video,
    Data,
}

/// Server permission for a direct offer (RFC §12.4.3).
#[derive(Clone, Copy, Debug, Default)]
pub struct WebRtcOfferOptions {
    /// Require a single send-only track. The default refuses caller video.
    pub video: bool,
}

/// A direct offer authorized by the host. It does not join a room.
pub struct WebRtcOffer {
    sdp: String,
    order: Vec<Media>,
}

/// Only these two fields are returned to the peer.
pub struct WebRtcAnswer {
    /// Identifier assigned by the provider.
    pub session_id: String,
    /// Unmodified remote description.
    pub sdp: String,
}

impl fmt::Debug for WebRtcOffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebRtcOffer")
            .field("video", &self.video())
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for WebRtcAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebRtcAnswer").finish_non_exhaustive()
    }
}

impl WebRtcOffer {
    /// Check the caller's offer before contacting the service (RFC §12.4.3).
    ///
    /// # Errors
    /// Refuses extra, missing, disabled or wrongly directed media.
    pub fn new(sdp: impl Into<String>, options: WebRtcOfferOptions) -> Result<Self, ChannelError> {
        let sdp = sdp.into();
        let order = media(&sdp, options.video, false)?;
        Ok(Self { sdp, order })
    }

    /// The caller's original description.
    #[must_use]
    pub fn sdp(&self) -> &str {
        &self.sdp
    }

    /// Whether the caller offered a video sender with the host's permission.
    #[must_use]
    pub fn video(&self) -> bool {
        self.order.contains(&Media::Video)
    }

    /// Check the provider's answer against this exact offer.
    ///
    /// # Errors
    /// Rejects missing identifiers, rejected media and changes of direction or order.
    pub fn accept(
        &self,
        session_id: impl Into<String>,
        sdp: impl Into<String>,
    ) -> Result<WebRtcAnswer, ChannelError> {
        let session_id = session_id.into();
        let sdp = sdp.into();
        if session_id.trim().is_empty() {
            return Err("missing WebRTC session ID".into());
        }
        if media(&sdp, self.video(), true)? != self.order {
            return Err("WebRTC media order differs from the offer".into());
        }
        Ok(WebRtcAnswer { session_id, sdp })
    }
}

// Check the media contract, leaving ICE, DTLS and SDP syntax to the peers.
fn media(sdp: &str, video: bool, answer: bool) -> Result<Vec<Media>, ChannelError> {
    let mut lines = sdp.lines();
    if sdp.len() > 65536 || sdp.contains('\0') || lines.next() != Some("v=0") {
        return Err("invalid WebRTC description".into());
    }
    let mut order = Vec::new();
    let mut default = None;
    let mut directions = Vec::new();
    for line in lines {
        if line.contains('\r') || line.trim_start() != line {
            return Err("invalid WebRTC description".into());
        }
        if let Some(body) = line.strip_prefix("m=") {
            let kind = section(body, video)?;
            if order.contains(&kind) {
                return Err("duplicate WebRTC media section".into());
            }
            order.push(kind);
            directions.push(None);
        } else if matches!(
            line,
            "a=sendrecv" | "a=recvonly" | "a=sendonly" | "a=inactive"
        ) && directions
            .last_mut()
            .unwrap_or(&mut default)
            .replace(line)
            .is_some()
        {
            return Err("conflicting WebRTC directions".into());
        }
    }
    if order.len() != 2 + usize::from(video) {
        return Err("missing WebRTC media section".into());
    }
    for (kind, direction) in order.iter().zip(directions) {
        let expected = match kind {
            Media::Video if answer => "a=recvonly",
            Media::Video => "a=sendonly",
            Media::Audio | Media::Data => "a=sendrecv",
        };
        if direction.or(default).unwrap_or("a=sendrecv") != expected {
            return Err("wrong WebRTC media direction".into());
        }
    }
    Ok(order)
}

fn section(body: &str, video: bool) -> Result<Media, ChannelError> {
    let mut parts = body.split_whitespace();
    let (Some(kind), Some(port), Some(protocol)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err("incomplete WebRTC media section".into());
    };
    if !port.bytes().all(|c| c.is_ascii_digit()) || port.parse::<u16>().unwrap_or(0) == 0 {
        return Err("disabled WebRTC media section".into());
    }
    match kind {
        "audio" if parts.next().is_some() => Ok(Media::Audio),
        "video" if video && parts.next().is_some() => Ok(Media::Video),
        "application"
            if protocol.split('/').any(|s| s == "SCTP")
                && parts.any(|s| s == "webrtc-datachannel") =>
        {
            Ok(Media::Data)
        }
        _ => Err("unexpected WebRTC media section".into()),
    }
}
