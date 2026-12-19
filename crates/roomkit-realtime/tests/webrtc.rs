//! RFC §12.4.3. The shared scenarios also exercise both media modes and
//! the offer and answer rejection paths through the public API.
use roomkit_realtime::{WebRtcOffer, WebRtcOfferOptions};

const AUDIO_DATA: &str = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n";

#[test]
fn direct_descriptions_keep_their_wire_bytes_out_of_debug_output()
-> Result<(), roomkit::ChannelError> {
    let sdp = format!("{AUDIO_DATA}a=ice-pwd:example-password\r\n");
    let reply = sdp.replace("\r\n", "\n");
    let offer = WebRtcOffer::new(sdp.clone(), WebRtcOfferOptions::default())?;
    let answer = offer.accept("call-1", reply.clone())?;
    assert_eq!(offer.sdp(), sdp);
    assert_eq!(answer.sdp(), reply);
    assert_eq!(answer.session_id(), "call-1");
    assert!(!format!("{offer:?} {answer:?}").contains("example-password"));
    assert!(!format!("{answer:?}").contains("call-1"));
    assert!(offer.accept(" \t", reply).is_err());
    Ok(())
}

#[test]
fn description_size_is_in_bytes_and_applies_in_both_directions() -> Result<(), roomkit::ChannelError>
{
    let mut sdp = format!("{AUDIO_DATA}a=note:é");
    sdp.push_str(&"x".repeat(65_536 - sdp.len()));
    let offer = WebRtcOffer::new(sdp.clone(), WebRtcOfferOptions::default())?;
    assert!(offer.accept("id", sdp.clone()).is_ok());
    sdp.push('x');
    assert!(offer.accept("id", sdp.clone()).is_err());
    assert!(WebRtcOffer::new(sdp, WebRtcOfferOptions::default()).is_err());
    Ok(())
}

#[test]
fn media_direction_overrides_the_session_default() -> Result<(), roomkit::ChannelError> {
    let video = "m=video 65535 UDP/TLS/RTP/SAVPF 98\r\n";
    let session = AUDIO_DATA.replace("v=0\r\n", "v=0\r\na=sendrecv\r\n");
    let sdp = format!("{session}{video}a=sendonly\r\n");
    let offer = WebRtcOffer::new(sdp, WebRtcOfferOptions { video: true })?;
    assert!(offer.video());
    let reply = format!("{session}{video}a=recvonly\r\n");
    assert!(offer.accept("id", reply.clone()).is_ok());
    assert!(offer.accept("id", reply + "a=recvonly\r\n").is_err());
    Ok(())
}

#[test]
fn malformed_media_cannot_be_hidden_by_whitespace_or_port_syntax() {
    for invalid in [
        AUDIO_DATA.replace("9 UDP", "+9 UDP"),
        AUDIO_DATA.replace("9 UDP", "65536 UDP"),
        AUDIO_DATA.replace("m=audio", " m=audio"),
        format!("{AUDIO_DATA}a=x\rm=video 9 RTP 98"),
        format!("{AUDIO_DATA}a=x\0"),
    ] {
        assert!(WebRtcOffer::new(invalid, WebRtcOfferOptions::default()).is_err());
    }
}

#[test]
fn python_whitespace_and_decimal_limits_apply_to_signaling() -> Result<(), roomkit::ChannelError> {
    let sdp = AUDIO_DATA.replace("audio 9", "audio\u{1d}9");
    let offer = WebRtcOffer::new(sdp, WebRtcOfferOptions::default())?;
    assert!(offer.accept("\u{1f}", AUDIO_DATA).is_err());
    let hidden = format!("{AUDIO_DATA}\u{1c}m=video 9 RTP 98");
    assert!(WebRtcOffer::new(hidden, WebRtcOfferOptions::default()).is_err());
    let padded = AUDIO_DATA.replace("9 UDP", &format!("{}9 UDP", "0".repeat(4_300)));
    assert!(WebRtcOffer::new(padded, WebRtcOfferOptions::default()).is_err());
    Ok(())
}

#[test]
fn a_duplicate_section_is_rejected_before_its_port_is_checked() {
    let sdp = format!("{AUDIO_DATA}m=audio 0 UDP/TLS/RTP/SAVPF 111");
    assert!(matches!(
        WebRtcOffer::new(sdp, WebRtcOfferOptions::default()),
        Err(error) if error.to_string() == "Unexpected WebRTC media section"
    ));
}
