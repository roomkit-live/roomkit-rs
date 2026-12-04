//! The channel's connection to its agent and the rooms' sessions: Python's
//! `ACPConnectionMixin` and the room half of `ACPSessionsMixin`.

mod cancellation;
pub(super) use cancellation::cancel_prompt;
mod context;
mod detachment;
pub(super) mod release;
mod session_updates;
mod sessions;
pub(super) mod standalone;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use agent_client_protocol_schema::ProtocolVersion;
use agent_client_protocol_schema::v1::{
    AuthenticateRequest, ClientCapabilities, CloseSessionRequest, FileSystemCapabilities,
    Implementation, InitializeRequest, InitializeResponse,
};
use roomkit::model::{ChannelId, Metadata, RoomId};
use serde_json::Value;

use super::client::{ChannelClient, PendingPermissions, Turns};
use crate::connection::AcpConnection;
use crate::error::AcpError;
use crate::mcp::McpServers;
use crate::transport::AcpTransport;

/// The protocol's version RoomKit speaks: the stable ACP v1.
pub(super) const PROTOCOL_VERSION: u16 = 1;

/// The connection, its agent's answer to `initialize`, and the rooms'
/// sessions on it.
pub(super) struct Connector<T: AcpTransport> {
    pub(super) transport: Arc<T>,
    authentication_method: Option<String>,
    channel_id: ChannelId,
    setup: Metadata,
    additional_directories: Vec<PathBuf>,
    mcp_servers: Option<McpServers>,
    pub(super) turns: Arc<Turns>,
    /// The agent's permission requests waiting on their decision, by session.
    pub(super) pending: Arc<PendingPermissions>,
    pub(super) publication: super::publication::Publisher,
    pub(super) handler: Arc<super::permissions::HandlerService>,
    /// One connection at a time.
    connecting: Arc<tokio::sync::Mutex<()>>,
    state: Arc<Mutex<State<T::Connection>>>,
    /// Each room's lock its session is opened under.
    openings: Mutex<HashMap<RoomId, Arc<tokio::sync::Mutex<()>>>>,
    /// The release under way of each room's session whose setup failed or
    /// was cut, which the room's next opening waits for.
    releases: Arc<release::Releases>,
    closed: tokio::sync::Notify,
}

struct State<C> {
    connection: Option<Arc<C>>,
    agent_info: Option<Value>,
    closes_sessions: bool,
    sessions: HashMap<RoomId, String>,
    turn_sessions: HashMap<RoomId, String>,
    seen: HashMap<RoomId, super::context::Seen>,
    options: HashMap<RoomId, Vec<Value>>,
    config: HashMap<RoomId, Metadata>,
    detached: HashMap<RoomId, u64>,
    /// No turn connects any more.
    closed: bool,
}

impl<T: AcpTransport> Connector<T> {
    pub(super) fn new(
        transport: T,
        authentication_method: Option<String>,
        publication: super::publication::Publisher,
        setup: Metadata,
        additional_directories: Vec<PathBuf>,
        mcp_servers: Option<McpServers>,
        handler: Option<Arc<dyn roomkit_ai::ExternalToolHandler>>,
    ) -> Self {
        Self {
            transport: Arc::new(transport),
            authentication_method,
            channel_id: publication.channel_id.clone(),
            setup,
            additional_directories,
            mcp_servers,
            turns: Arc::new(Turns::default()),
            pending: Arc::new(PendingPermissions::default()),
            publication,
            handler: Arc::new(super::permissions::HandlerService::new(handler)),
            connecting: Arc::new(tokio::sync::Mutex::new(())),
            state: Arc::new(Mutex::new(State {
                connection: None,
                agent_info: None,
                closes_sessions: true,
                sessions: HashMap::new(),
                turn_sessions: HashMap::new(),
                seen: HashMap::new(),
                options: HashMap::new(),
                config: HashMap::new(),
                detached: HashMap::new(),
                closed: false,
            })),
            openings: Mutex::new(HashMap::new()),
            releases: Arc::default(),
            closed: tokio::sync::Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T::Connection>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Closing and prompt admission share the state lock. Once close marks
    /// it closed, no replacement prompt can enter the turn registry.
    pub(super) fn register_prompt(
        &self,
        session: &str,
        text: super::updates::Sink,
        prompt: tokio::task::AbortHandle,
        activity: Arc<std::sync::atomic::AtomicBool>,
        usage: Arc<super::usage::Usage>,
    ) -> bool {
        let state = self.lock();
        if state.closed {
            return false;
        }
        self.turns.register(session, text, prompt, activity, usage);
        true
    }

    /// Subscribe before reading the flag, so a concurrent close cannot be missed.
    pub(super) async fn closed(&self) {
        let notified = self.closed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_closed() {
            notified.await;
        }
    }

    /// The live connection, opened and initialized when there is none, or
    /// opened again, every session dropped, when the transport says its
    /// connection is dead: Python's `_ensure_connection`.
    ///
    /// # Errors
    ///
    /// `AcpError::Runtime` once the channel is closed or when the agent
    /// selects a protocol version that is not 1; the transport's or the
    /// handshake's error, the transport closed then.
    pub(super) async fn connection(&self) -> Result<Arc<T::Connection>, AcpError> {
        if let Some(connection) = self.live()? {
            return Ok(connection);
        }
        let connecting = Arc::clone(&self.connecting).lock_owned().await;
        if let Some(connection) = self.live()? {
            return Ok(connection);
        }
        let dead = self.lock().connection.take();
        if dead.is_some() {
            // The agent behind the old connection is gone, its sessions
            // with it: a reconnect never resumes them.
            self.transport.close().await;
            let mut state = self.lock();
            state.sessions.clear();
            state.turn_sessions.clear();
            state.seen.clear();
            self.turns.clear_rooms();
            state.options.clear();
        }
        let client = Arc::new(ChannelClient {
            turns: Arc::clone(&self.turns),
            pending: Arc::clone(&self.pending),
            handler: self.handler.handler.clone(),
            publication: self.publication.clone(),
            trusted_usage: self.transport.provides_usage_metadata(),
            sessions: Arc::new(session_updates::SessionUpdates::new(Arc::downgrade(
                &self.state,
            ))),
        });
        // A turn dropped part-way through the handshake closes what it
        // opened, as Python's closes on any exception, still under the
        // connecting lock, so that no turn opens before the close ran.
        let mut opening = Opening {
            transport: Some(Arc::clone(&self.transport)),
            connecting: Some(connecting),
        };
        let handshake = self.handshake(client).await;
        opening.transport = None;
        let handshake = match handshake {
            // A close that came meanwhile, waiting for this lock to close
            // the transport, finds no connection to keep.
            Ok(_) if self.lock().closed => {
                Err(AcpError::Runtime("ACPChannel is closed".to_owned()))
            }
            other => other,
        };
        match handshake {
            Ok((connection, answer)) => {
                let connection = Arc::new(connection);
                let mut state = self.lock();
                state.agent_info = answer
                    .agent_info
                    .as_ref()
                    .and_then(|info| serde_json::to_value(info).ok());
                state.closes_sessions = answer
                    .agent_capabilities
                    .session_capabilities
                    .close
                    .is_some();
                state.connection = Some(Arc::clone(&connection));
                Ok(connection)
            }
            Err(error) => {
                // A transport that never opened as well as a handshake that
                // failed on a live one: closing tolerates both.
                self.transport.close().await;
                Err(error)
            }
        }
    }

    /// The connection, when it is there and its transport alive.
    fn live(&self) -> Result<Option<Arc<T::Connection>>, AcpError> {
        let state = self.lock();
        if state.closed {
            return Err(AcpError::Runtime("ACPChannel is closed".to_owned()));
        }
        Ok(state
            .connection
            .as_ref()
            .filter(|_| self.transport.is_alive())
            .map(Arc::clone))
    }

    async fn handshake(
        &self,
        client: Arc<ChannelClient>,
    ) -> Result<(T::Connection, InitializeResponse), AcpError> {
        let connection = self.transport.open(client).await?;
        let capabilities = ClientCapabilities::new()
            .fs(FileSystemCapabilities::new()
                .read_text_file(false)
                .write_text_file(false))
            .terminal(false);
        let request = InitializeRequest::new(ProtocolVersion::from(PROTOCOL_VERSION))
            .client_capabilities(capabilities)
            .client_info(
                Implementation::new("roomkit", env!("CARGO_PKG_VERSION")).title("RoomKit"),
            );
        let answer = connection.initialize(request).await?;
        let version = answer.protocol_version.as_u16();
        if version != PROTOCOL_VERSION {
            return Err(AcpError::Runtime(format!(
                "ACP protocol negotiation failed: agent selected version {version}, expected \
                 {PROTOCOL_VERSION}"
            )));
        }
        if let Some(method) = &self.authentication_method {
            connection
                .authenticate(AuthenticateRequest::new(method.clone()))
                .await?;
        }
        self.handler.start().await?;
        Ok((connection, answer))
    }

    /// The room's session, if it has one.
    pub(super) fn session_of(&self, room_id: &RoomId) -> Option<String> {
        self.lock().sessions.get(room_id).cloned()
    }

    /// What `info` reports of the connection: whether it is open, the
    /// agent's `agentInfo`, how many sessions it holds.
    pub(super) fn report(&self) -> (bool, Option<Value>, usize) {
        let state = self.lock();
        (
            state.connection.is_some(),
            state.agent_info.clone(),
            state.sessions.len(),
        )
    }

    /// Closes the channel, as Python's `close()`: the prompts in flight
    /// cancelled and the sessions closed where the agent takes
    /// `session/close`, at once and within [`SHUTDOWN_GRACE`], then the
    /// transport, whatever the agent answered; nothing opens after. A
    /// standalone turn's own session is closed first and its close not
    /// waited for: the transport's close ends it. A second close does
    /// nothing; a close cut short still closes the transport, in the
    /// background. Never fails.
    pub(super) async fn close(&self) {
        let (connection, turns, rooms, closes) = {
            let mut state = self.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            state.options.clear();
            state.config.clear();
            state.seen.clear();
            let turns: Vec<String> = state
                .turn_sessions
                .drain()
                .map(|(_, session)| session)
                .collect();
            let rooms: Vec<String> = state.sessions.drain().map(|(_, session)| session).collect();
            (state.connection.take(), turns, rooms, state.closes_sessions)
        };
        self.closed.notify_waiters();
        let mut teardown = Teardown {
            transport: Some(Arc::clone(&self.transport)),
            handler: Arc::clone(&self.handler),
            connecting: Arc::clone(&self.connecting),
            turns: Arc::clone(&self.turns),
            releases: Arc::clone(&self.releases),
        };
        if let Some(connection) = connection {
            let prompting = self.turns.stop();
            let (turns, rooms) = if closes {
                (turns, rooms)
            } else {
                (Vec::new(), Vec::new())
            };
            // An agent that stopped answering cannot hold the close.
            let goodbye = goodbye(connection, &self.pending, prompting, turns, rooms);
            let _late = tokio::time::timeout(SHUTDOWN_GRACE, goodbye).await;
        }
        // Under the connecting lock, as Python's teardown: a handshake under
        // way, or the close of one that was cut, ends first.
        let _connecting = self.connecting.lock().await;
        self.transport.close().await;
        self.releases.stop();
        self.handler.stop().await;
        self.turns.clear_rooms();
        teardown.transport = None;
    }
}

/// The graceful half of a close: each prompt in flight cancelled, then
/// each session closed, at once, as Python's `_say_goodbye` gathers them.
/// The standalone turns' own sessions are closed first and not waited for,
/// as Python's cut turns leave their closes to the transport's close; it
/// ends once the agent answered the rooms' closes.
async fn goodbye<C: AcpConnection>(
    connection: Arc<C>,
    pending: &PendingPermissions,
    prompting: Vec<String>,
    turns: Vec<String>,
    rooms: Vec<String>,
) {
    for session in prompting {
        // An agent already gone has nothing to cancel.
        let abandoned = pending.abandon(&session);
        let _gone = cancel_prompt(&*connection, abandoned, session).await;
    }
    let connection = &connection;
    let close = move |session: String| {
        Box::pin(async move {
            // An agent that refuses keeps the session until the connection
            // closes, which it does now.
            let _refused = connection
                .close_session(CloseSessionRequest::new(session))
                .await;
        })
    };
    let mut turns: Vec<_> = turns.into_iter().map(close).collect();
    let mut rooms: Vec<_> = rooms.into_iter().map(close).collect();
    // Polled in this order, the requests go out in it: the turns' first.
    std::future::poll_fn(|cx| {
        turns.retain_mut(|closing| closing.as_mut().poll(cx).is_pending());
        rooms.retain_mut(|closing| closing.as_mut().poll(cx).is_pending());
        if rooms.is_empty() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
}

/// A close under way: dropped before its transport was closed, it closes
/// it in the background, as Python's `finally` tears it down when its
/// caller is cancelled.
struct Teardown<T: AcpTransport> {
    transport: Option<Arc<T>>,
    handler: Arc<super::permissions::HandlerService>,
    connecting: Arc<tokio::sync::Mutex<()>>,
    turns: Arc<Turns>,
    releases: Arc<release::Releases>,
}

impl<T: AcpTransport> Drop for Teardown<T> {
    fn drop(&mut self) {
        let Some(transport) = self.transport.take() else {
            return;
        };
        self.releases.stop();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let handler = Arc::clone(&self.handler);
            let connecting = Arc::clone(&self.connecting);
            let turns = Arc::clone(&self.turns);
            runtime.spawn(async move {
                let _connecting = connecting.lock().await;
                transport.close().await;
                handler.stop().await;
                turns.clear_rooms();
            });
        }
    }
}

/// How long the agent is given to acknowledge the sessions' closes:
/// Python's `_SHUTDOWN_TIMEOUT`.
const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// A handshake under way: dropped before it ended, it closes the transport
/// it opened, holding the connecting lock until the close ran.
struct Opening<T: AcpTransport> {
    transport: Option<Arc<T>>,
    connecting: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl<T: AcpTransport> Drop for Opening<T> {
    fn drop(&mut self) {
        let Some(transport) = self.transport.take() else {
            return;
        };
        let connecting = self.connecting.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                transport.close().await;
                drop(connecting);
            });
        }
    }
}
