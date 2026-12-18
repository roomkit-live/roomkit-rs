//! In-memory video stages and transports for applications and tests.
mod backend;
mod stages;
pub use backend::*;
pub use stages::*;
mod recording;
pub use recording::*;
