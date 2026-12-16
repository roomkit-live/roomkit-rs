//! An error a channel raises under its Python class's name (RFC §23.3 step
//! 6): the kit reads a boxed error of a type it does not know as a
//! `ChannelError`, and a crate built on it, roomkit-ai's provider errors
//! among them, names its class with this so that a task, a turn's record
//! and `wait_task` keep it as Python's do (RMK-1208).

use std::error::Error;
use std::fmt;

use roomkit_core::model::Metadata;

/// `error`, raised as an instance of `class`, its Python class, which the
/// kit records by its last name as Python's `error_type_name` reports an
/// error: a task's exception, ON_ERROR's `error_type`, a failed delivery's
/// code. Shown as `error` is, its causes `error`'s.
#[doc(hidden)]
#[derive(Debug)]
pub struct ClassedError {
    class: String,
    error: Box<dyn Error + Send + Sync>,
    attributes: Metadata,
}

impl ClassedError {
    /// `error`, raised as an instance of `class`, with no attributes.
    pub fn new(class: impl Into<String>, error: impl Error + Send + Sync + 'static) -> Self {
        Self {
            class: class.into(),
            error: Box::new(error),
            attributes: Metadata::new(),
        }
    }

    /// The same error, carrying `attributes`, those of its Python class's
    /// instance JSON carries (a provider error's `retryable`, `provider`,
    /// `status_code`, `context_overflow`): its record keeps them, as
    /// Python's `error_record` does (RFC §10.6.8).
    #[must_use]
    pub fn with_attributes(mut self, attributes: Metadata) -> Self {
        self.attributes = attributes;
        self
    }

    /// The attributes the error carries.
    pub fn attributes(&self) -> &Metadata {
        &self.attributes
    }

    /// The name the error is reported under, as Python's `error_type_name`
    /// reads its class: the last name of a qualified one
    /// (`roomkit.providers.ai.base:ProviderError` reads `ProviderError`).
    pub fn class(&self) -> &str {
        let name = self.class.rsplit(':').next().unwrap_or(&self.class);
        name.rsplit('.').next().unwrap_or(name)
    }

    /// A task interprets only its own failure wrappers. Keep the module for
    /// names that would otherwise turn an unrelated error into one of them.
    pub(crate) fn record_class(&self) -> &str {
        if let Some((package, name)) = self.class.rsplit_once(':')
            && let Some((native, _)) = crate::turns::wire::native_class(name, None)
            && package != native
        {
            return &self.class;
        }
        match self.class() {
            "TurnCutShortError" | "TaskCutShortError" | "TaskTurnFailedError" => &self.class,
            other => other,
        }
    }

    /// The error raised.
    pub fn error(&self) -> &(dyn Error + Send + Sync + 'static) {
        &*self.error
    }
}

impl fmt::Display for ClassedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, formatter)
    }
}

impl Error for ClassedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.error.source()
    }
}

/// The name of `error`'s Python class, for diagnostics
/// (Python's `type(exc).__name__`): a kit error's class, the one a
/// [`ClassedError`](crate::ClassedError) names, else `ChannelError`, as the
/// kit reads an error of no class.
pub(crate) fn class_of(error: &crate::ChannelError) -> String {
    if let Some(kit) = error.downcast_ref::<crate::RoomKitError>() {
        return kit.class_name();
    }
    error.downcast_ref::<ClassedError>().map_or_else(
        || "ChannelError".to_owned(),
        |classed| classed.class().to_owned(),
    )
}
