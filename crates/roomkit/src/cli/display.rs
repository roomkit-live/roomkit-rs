//! Presentation boundary for terminal applications (RFC Appendix A.14).

use std::io;

/// A terminal display shared by the registered channel and its input loop.
/// The channel resolves speaker labels and removes terminal controls from
/// incoming messages. Renderers should escape any markup their terminal
/// library treats as instructions. Calls can come from concurrent deliveries.
pub trait CliRenderer: Send + Sync {
    /// Write a local prompt, welcome or diagnostic from the line reader.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn write(&self, text: &str) -> io::Result<()>;

    /// Display one complete, non-streaming message.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn message(&self, label: &str, text: &str) -> io::Result<()>;

    /// Allocate a separate display for this delivery. Do not hold a terminal
    /// lock while waiting for the next fragment.
    ///
    /// # Errors
    /// Return an error if the stream cannot be displayed.
    fn stream(&self, label: &str) -> io::Result<Box<dyn CliStreamRenderer + '_>>;
}

/// One streamed answer. On cancellation or failure the channel drops the
/// display without calling [`finish`](Self::finish). Release resources on drop.
pub trait CliStreamRenderer: Send {
    /// Append a piece of the answer, including any leading whitespace.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn text(&mut self, delta: &str) -> io::Result<()>;

    /// Display a transient fragment when the channel enabled this output.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn thinking(&mut self, delta: &str) -> io::Result<()>;

    /// Display one tool activity line, separate from the answer.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn activity(&mut self, line: &str) -> io::Result<()>;

    /// Complete a successful delivery without repeating its contents.
    ///
    /// # Errors
    /// Return the terminal write error.
    fn finish(self: Box<Self>) -> io::Result<()>;
}
