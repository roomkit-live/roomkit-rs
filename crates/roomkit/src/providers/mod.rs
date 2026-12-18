//! The providers' side of the channels, as far as the kit reads it: Python's
//! `roomkit.providers`.

pub mod buzz;
pub mod discord;
pub mod email;
pub mod http;
pub mod imessage;
pub mod messenger;
pub mod rcs;
pub mod sms;
pub mod teams;
pub mod telegram;
pub mod whatsapp;

use crate::channel::ChannelError;

/// Python's `NotImplementedError(said)`, as a provider's error: what a
/// provider's base class refuses by default.
fn not_implemented(said: String) -> ChannelError {
    Box::new(crate::ClassedError::new(
        "NotImplementedError",
        Unsupported(said),
    ))
}

/// What a provider does not do, in its words.
#[derive(Debug)]
struct Unsupported(String);

impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unsupported {}
