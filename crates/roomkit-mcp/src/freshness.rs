//! When an MCP provider's tool listing is stale, for a tool source (RFC
//! §21.2): Python's `tools/_mcp_freshness.py`.
//!
//! A provider read as a tool source lists its server's tools again at the
//! start of a turn when the listing it holds is stale:
//!
//! - a change the server announced since it was asked for makes it stale: a
//!   `notifications/tools/list_changed`, on a `subscriptions/listen` stream
//!   asking for it (MCP 2026-07-28) or on the connection (an earlier
//!   revision), one arriving while it was read included;
//! - on 2026-07-28, a listing whose `ttlMs` elapsed is stale. One whose
//!   `ttlMs` is 0 is stale as soon as it is taken, unless the provider
//!   listened for the server's announcements before taking it and still
//!   does: a server that announces its changes is listed again on an
//!   announcement alone;
//! - on an earlier revision a listing carries no time: it stays as taken
//!   until the server announces a change.
//!
//! The time is a freshness hint the provider reads when it needs the tools,
//! never a polling interval (MCP 2026-07-28, caching).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rmcp::model::{ServerNotification, SubscriptionFilter};
use rmcp::service::{Peer, RoleClient, ServiceError, SubscriptionEnd};
use serde_json::{Map, Value};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::raw::Capture;
use crate::texts::bounded_message;

/// The `ttlMs` a listing page carries: 0 when absent, negative or not an
/// integer (MCP 2026-07-28, caching).
pub(crate) fn listing_ttl_ms(page: &Map<String, Value>) -> u64 {
    page.get("ttlMs").and_then(Value::as_u64).unwrap_or(0)
}

/// What the provider knows of its listing and of the stream its server's
/// announcements come on.
#[derive(Default)]
struct State {
    ttl_ms: u64,
    listed_at: Option<Instant>,
    /// The announcements counted before the listing held was asked for.
    seen: u64,
    /// Whether the stream open now was open when the listing was taken: a
    /// stream that ends clears it, so one opened after a gap does not vouch
    /// for a listing taken before it.
    heard_since_listing: bool,
    listening: bool,
    /// A stream the server refused, or ended itself, is not asked again.
    given_up: bool,
}

/// Whether a provider's listing is stale, and the `subscriptions/listen`
/// stream it opens to hear of a change on a 2026-07-28 connection to a
/// server that announces them (`tools.listChanged`): Python's
/// `ListingFreshness`.
pub(crate) struct Freshness {
    modern: bool,
    announces: bool,
    target: String,
    /// Where the announcements are counted: the connection's, which counts
    /// a notification on an earlier revision; the stream counts its own.
    capture: Capture,
    state: Arc<Mutex<State>>,
    watch: Mutex<Option<JoinHandle<()>>>,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Freshness {
    /// The freshness of a connection to `target`, speaking 2026-07-28 when
    /// `modern`, to a server that announces its tools' changes when
    /// `announces`, its announcements counted in `capture`.
    pub(crate) fn new(modern: bool, announces: bool, target: &str, capture: Capture) -> Self {
        Self {
            modern,
            announces,
            target: target.to_owned(),
            capture,
            state: Arc::default(),
            watch: Mutex::new(None),
        }
    }

    /// A listing was taken now, carrying `ttl_ms` (its pages' least), asked
    /// for after `announcements` announcements: one that arrived while it
    /// was being read leaves it stale.
    pub(crate) fn listed(&self, ttl_ms: u64, announcements: u64) {
        let mut state = lock(&self.state);
        state.ttl_ms = ttl_ms;
        state.listed_at = Some(Instant::now());
        state.seen = announcements;
        state.heard_since_listing = state.listening;
    }

    /// Whether the listing held should be taken again before it is read.
    pub(crate) fn stale(&self) -> bool {
        let announced = self.capture.announcements();
        let state = lock(&self.state);
        if announced > state.seen {
            return true;
        }
        if !self.modern {
            return false;
        }
        if state.ttl_ms > 0 {
            return state.listed_at.is_none_or(|listed_at| {
                Instant::now() >= listed_at + Duration::from_millis(state.ttl_ms)
            });
        }
        !(state.heard_since_listing && state.listening)
    }

    /// Opens the stream the server's announcements come on, once, when the
    /// connection speaks 2026-07-28 and the server announces its changes;
    /// again after a stream that was lost. Waits `timeout` at most for the
    /// server to acknowledge it: one that does not is not asked again, nor
    /// one that refused it or ended it. The stream carries none of the
    /// caller's context: it outlives the turn that opens it.
    pub(crate) async fn listen(&self, peer: &Peer<RoleClient>, timeout: Duration) {
        if !(self.modern && self.announces) || lock(&self.state).given_up {
            return;
        }
        let (acknowledged, heard) = oneshot::channel();
        {
            let mut watch = lock(&self.watch);
            if watch.as_ref().is_some_and(|task| !task.is_finished()) {
                return;
            }
            let hearing = Hearing {
                state: Arc::clone(&self.state),
                capture: self.capture.clone(),
                target: self.target.clone(),
            };
            *watch = Some(tokio::spawn(hearing.hear(peer.clone(), acknowledged)));
        }
        match tokio::time::timeout(timeout, heard).await {
            Ok(Ok(true)) => {}
            Ok(Ok(false) | Err(_)) => lock(&self.state).given_up = true,
            Err(_elapsed) => {
                let within = timeout.as_secs_f64();
                tracing::warn!(
                    target: "roomkit::mcp",
                    server = self.target,
                    within,
                    "MCP server {} did not acknowledge subscriptions/listen within {within} s; its tool listing is read by its time alone",
                    self.target
                );
                lock(&self.state).given_up = true;
                self.close().await;
            }
        }
    }

    /// Ends the stream, if one is open, and waits for its end.
    pub(crate) async fn close(&self) {
        let watch = lock(&self.watch).take();
        let Some(watch) = watch else {
            return;
        };
        watch.abort();
        let _ended = watch.await;
    }
}

impl Drop for Freshness {
    fn drop(&mut self) {
        if let Some(watch) = lock(&self.watch).take() {
            watch.abort();
        }
    }
}

/// The stream's side of the freshness: what it records as it hears.
struct Hearing {
    state: Arc<Mutex<State>>,
    capture: Capture,
    target: String,
}

/// Clears what an open stream vouches for when it ends, aborted included.
struct Listening(Arc<Mutex<State>>);

impl Drop for Listening {
    fn drop(&mut self) {
        let mut state = lock(&self.0);
        state.listening = false;
        state.heard_since_listing = false;
    }
}

impl Hearing {
    /// Listens on `peer` for the tools' changes, saying on `acknowledged`
    /// whether the server acknowledged them, then counts each announcement
    /// until the stream ends.
    async fn hear(self, peer: Peer<RoleClient>, acknowledged: oneshot::Sender<bool>) {
        let filter = SubscriptionFilter::builder().tools_list_changed().build();
        let mut subscription = match peer.listen(filter).await {
            Ok(subscription) => subscription,
            Err(error) => {
                self.refused(&error);
                let _told = acknowledged.send(false);
                return;
            }
        };
        if subscription.acknowledged().tools_list_changed != Some(true) {
            // Acknowledged without the tools' changes: not asked again.
            let _told = acknowledged.send(false);
            return;
        }
        let listening = Listening(Arc::clone(&self.state));
        lock(&self.state).listening = true;
        let _told = acknowledged.send(true);
        let lost = loop {
            match subscription.next().await {
                Ok(Some(notification)) => {
                    if matches!(
                        notification,
                        ServerNotification::ToolListChangedNotification(_)
                    ) {
                        self.capture.announce();
                    }
                }
                Ok(None) => {
                    break !matches!(subscription.end(), Some(SubscriptionEnd::Graceful(_)));
                }
                Err(_) => break true,
            }
        };
        drop(listening);
        if lost {
            // An announcement may have gone unheard: the listing is taken
            // again at the next read, which opens the stream again.
            self.capture.announce();
            tracing::info!(
                target: "roomkit::mcp",
                server = self.target,
                "MCP server {}: the tools-list subscription was lost",
                self.target
            );
        } else {
            // The server ended the stream itself: it is not asked again.
            lock(&self.state).given_up = true;
        }
    }

    /// Warns that the server did not take the stream, as `error` says, in
    /// Python's words: a refusal, or a connection closed before the
    /// acknowledgment, is the server refusing it.
    fn refused(&self, error: &ServiceError) {
        // A result before any acknowledgment: a stream that opened closed,
        // acknowledging nothing.
        if matches!(error, ServiceError::UnexpectedResponse) {
            return;
        }
        let refusal = if let ServiceError::McpError(refusal) = error {
            Some(refusal.message.to_string())
        } else if matches!(error, ServiceError::TransportClosed) {
            Some("Connection closed".to_owned())
        } else {
            None
        };
        if let Some(refusal) = refusal {
            let refusal = bounded_message(&refusal);
            tracing::warn!(
                target: "roomkit::mcp",
                server = self.target,
                error = %refusal,
                "MCP server {} refused subscriptions/listen ({refusal}); its tool listing is read by its time alone",
                self.target
            );
            return;
        }
        tracing::warn!(
            target: "roomkit::mcp",
            server = self.target,
            error = %bounded_message(&error.to_string()),
            "MCP server {}: the tools-list subscription failed; its tool listing is read by its time alone",
            self.target
        );
    }
}
