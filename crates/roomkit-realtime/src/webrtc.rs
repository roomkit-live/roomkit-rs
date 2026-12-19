//! Direct signaling for a caller-owned peer (RFC §12.4.3). The service
//! and peer negotiate ICE, DTLS and codecs. RoomKit checks media permission
//! and direction without rewriting either description.
use std::fmt;

use roomkit::ChannelError;

/// Trusted application permissions for a direct WebRTC offer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WebRtcOfferOptions {
    /// Permit and require one caller-to-service video track.
    pub video: bool,
}

/// A checked offer. The application must choose video permission before
/// forwarding the description to a service.
#[derive(Clone, PartialEq, Eq)]
pub struct WebRtcOffer {
    sdp: String,
    video: bool,
    order: Vec<Media>,
}

impl WebRtcOffer {
    /// Check the media sections of an offer against the caller's permissions.
    ///
    /// # Errors
    /// Returns [`ChannelError`] for invalid descriptions, missing
    /// audio or data, or video that differs from the permission.
    pub fn new(sdp: impl Into<String>, options: WebRtcOfferOptions) -> Result<Self, ChannelError> {
        let sdp = sdp.into();
        let video = options.video;
        let order = media(&sdp, video, false)?;
        Ok(Self { sdp, video, order })
    }

    /// The original description to send to the service.
    #[must_use]
    pub fn sdp(&self) -> &str {
        &self.sdp
    }

    /// Whether the caller was authorized to share a video track.
    #[must_use]
    pub fn video(&self) -> bool {
        self.video
    }

    /// Check the service's answer and return only what the peer needs.
    ///
    /// # Errors
    /// Returns [`ChannelError`] for a blank identifier, invalid
    /// description, or media that does not answer the offer in order.
    pub fn accept(
        &self,
        session_id: impl Into<String>,
        sdp: impl Into<String>,
    ) -> Result<WebRtcAnswer, ChannelError> {
        let session_id = session_id.into();
        let sdp = sdp.into();
        if session_id.trim_matches(space).is_empty() {
            return Err(invalid("Missing WebRTC session ID"));
        }
        if media(&sdp, self.video, true)? != self.order {
            return Err(invalid("WebRTC media order differs from the offer"));
        }
        Ok(WebRtcAnswer::new(session_id, sdp))
    }
}

/// The session identifier and remote description returned to the caller.
#[derive(Clone, PartialEq, Eq)]
pub struct WebRtcAnswer {
    session_id: String,
    sdp: String,
}

impl WebRtcAnswer {
    /// Build a record from known values. Use [`WebRtcOffer::accept`] to
    /// validate a service response against the original offer.
    #[must_use]
    pub fn new(session_id: String, sdp: String) -> Self {
        Self { session_id, sdp }
    }

    /// The service's session identifier.
    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// The original remote description.
    #[must_use]
    pub fn sdp(&self) -> &str {
        &self.sdp
    }
}

// SDP can contain credentials and addresses.
impl fmt::Debug for WebRtcOffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebRtcOffer")
            .field("video", &self.video)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for WebRtcAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebRtcAnswer").finish_non_exhaustive()
    }
}

// Python's str.split and str.strip also count the four information
// separators as whitespace.
fn space(c: char) -> bool {
    c.is_whitespace() || matches!(c, '\u{1c}'..='\u{1f}')
}

fn invalid(message: &'static str) -> ChannelError {
    message.into()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Media {
    Audio,
    Data,
    Video,
}

impl Media {
    fn parse(
        line: &str,
        video: bool,
        sections: &[(Media, Option<&str>)],
    ) -> Result<Self, ChannelError> {
        let mut parts = line.split(space).filter(|word| !word.is_empty());
        let kind = match parts.next() {
            Some("audio") => Self::Audio,
            Some("application") => Self::Data,
            Some("video") if video => Self::Video,
            _ => return Err(invalid("Unexpected WebRTC media section")),
        };
        if sections.iter().any(|(seen, _)| *seen == kind) {
            return Err(invalid("Unexpected WebRTC media section"));
        }
        let (Some(port), Some(protocol)) = (parts.next(), parts.next()) else {
            return Err(invalid("Unexpected WebRTC media section"));
        };
        let mut formats = parts.peekable();
        if formats.peek().is_none() {
            return Err(invalid("Unexpected WebRTC media section"));
        }
        // Match Python's default integer conversion limit even when a
        // peer pads a small port number with leading zeroes.
        if port.len() > 4_300
            || !port.bytes().all(|byte| byte.is_ascii_digit())
            || port.parse::<u16>().unwrap_or(0) == 0
        {
            return Err(invalid("Disabled WebRTC media section"));
        }
        if kind == Self::Data
            && (!protocol.split('/').any(|p| p == "SCTP")
                || !formats.any(|format| format == "webrtc-datachannel"))
        {
            return Err(invalid("Expected a WebRTC data channel"));
        }
        Ok(kind)
    }

    fn direction(self, answer: bool) -> &'static str {
        match self {
            Self::Video if answer => "recvonly",
            Self::Video => "sendonly",
            Self::Audio | Self::Data => "sendrecv",
        }
    }
}

fn media(sdp: &str, video: bool, answer: bool) -> Result<Vec<Media>, ChannelError> {
    if sdp.len() > 65_536 || sdp.contains('\0') {
        return Err(invalid("Invalid WebRTC description"));
    }
    let normalized = sdp.replace("\r\n", "\n");
    let mut lines = normalized.split('\n');
    if lines.next() != Some("v=0")
        || lines
            .clone()
            .any(|line| line.contains('\r') || line.starts_with(space))
    {
        return Err(invalid("Invalid WebRTC description"));
    }
    let mut default = None;
    let mut sections: Vec<(Media, Option<&str>)> = Vec::new();
    for line in lines {
        if let Some(line) = line.strip_prefix("m=") {
            let kind = Media::parse(line, video, &sections)?;
            sections.push((kind, None));
        } else if let Some(direction @ ("sendonly" | "recvonly" | "sendrecv" | "inactive")) =
            line.strip_prefix("a=")
        {
            let slot = sections.last_mut().map_or(&mut default, |(_, value)| value);
            if slot.replace(direction).is_some() {
                return Err(invalid("Conflicting WebRTC directions"));
            }
        }
    }
    if sections.len() != 2 + usize::from(video) {
        return Err(invalid("Missing WebRTC media section"));
    }
    let default = default.unwrap_or("sendrecv");
    if sections
        .iter()
        .any(|(kind, dir)| dir.unwrap_or(default) != kind.direction(answer))
    {
        return Err(invalid("Wrong WebRTC media direction"));
    }
    Ok(sections.into_iter().map(|(kind, _)| kind).collect())
}
