//! Transform the spoken copy of a reply before synthesis (RFC §12.2).
use std::borrow::Cow;

mod cloning {
    use super::TtsStreamFilter;

    pub trait CloneFilter {
        fn clone_filter(&self) -> Box<dyn TtsStreamFilter>;
    }
    impl<T: TtsStreamFilter + Clone + 'static> CloneFilter for T {
        fn clone_filter(&self) -> Box<dyn TtsStreamFilter> {
            Box::new(self.clone())
        }
    }
}

/// Python's `TTSStreamFilter`. Implement this on a cloneable filter. A voice
/// channel clones and resets its prototype for each reply, so interrupted or
/// concurrent streams do not share a pending token. A stateless callable can
/// be used directly; it receives each delta or the complete utterance (RFC §12.2).
pub trait TtsStreamFilter: Send + Sync + cloning::CloneFilter {
    /// Forget the state of an earlier utterance.
    fn reset(&mut self);
    /// Consume a text delta and return whatever is ready to speak.
    fn feed(&mut self, chunk: &str) -> String;
    /// Release the final speakable text when generation finishes or fails.
    fn flush(&mut self) -> String;
    /// Release decided text at a response segment boundary, keeping any open span.
    fn end_segment(&mut self) -> String {
        String::new()
    }
    /// Filter a complete utterance, the equivalent of calling a Python filter.
    fn apply(&self, text: &str) -> String {
        let mut filter = self.clone_filter();
        filter.reset();
        let mut output = filter.feed(text);
        output.push_str(&filter.flush());
        output
    }
}

impl<F> TtsStreamFilter for F
where
    F: Fn(&str) -> String + Clone + Send + Sync + 'static,
{
    fn reset(&mut self) {}
    fn feed(&mut self, chunk: &str) -> String {
        self(chunk)
    }
    fn flush(&mut self) -> String {
        String::new()
    }
    fn apply(&self, text: &str) -> String {
        self(text)
    }
}

pub(crate) fn spoken<'a>(filter: Option<&dyn TtsStreamFilter>, text: &'a str) -> Cow<'a, str> {
    filter.map_or(Cow::Borrowed(text), |filter| Cow::Owned(filter.apply(text)))
}
