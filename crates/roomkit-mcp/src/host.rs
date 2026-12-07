//! Host access beside the model's discovered tools (RFC §21.2).

use std::collections::BTreeMap;
use std::time::Duration;

use rmcp::model::{ClientRequest, CustomRequest};
use rmcp::service::ServiceError;
use roomkit::model::Metadata;
use serde_json::Value;

use crate::provider::within;
use crate::questions::settling::{Answered, Retry, ServerTime, Subject, asks};
use crate::server::McpServer;
use crate::{McpError, McpToolProvider, texts::bounded_message};

/// Python's `request(*, timeout=30.0)` keyword arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestOptions {
    /// How long the server may take to answer.
    pub timeout: Duration,
}

impl Default for RequestOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
        }
    }
}

/// Python's `read_resource(*, timeout=30.0)` keyword arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadResourceOptions {
    /// How long the server may take to answer.
    pub timeout: Duration,
}

impl Default for ReadResourceOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
        }
    }
}

impl McpToolProvider {
    /// The admitted tools' metadata from the connection's one listing,
    /// as an owned copy: Python's `tool_meta()`. A tool an MCP App alone
    /// calls (a `ui.visibility` naming no `"model"`) is here although no
    /// model is offered it, so the host can tell which tools the app's frame
    /// may call.
    ///
    /// # Errors
    /// Returns `NotConnected` outside a live connection.
    pub fn tool_meta(&self) -> Result<BTreeMap<String, Metadata>, McpError> {
        Ok(self.connected_server()?.tool_meta())
    }

    /// The handshake's server information, including extension fields.
    ///
    /// # Errors
    /// Returns `NotConnected` outside a live connection.
    pub fn server_info(&self) -> Result<Metadata, McpError> {
        Ok(self.connected_server()?.host_capture().server_info())
    }

    /// Extensions declared by the server with object-valued settings.
    ///
    /// # Errors
    /// Returns `NotConnected` outside a live connection.
    pub fn server_extensions(&self) -> Result<BTreeMap<String, Metadata>, McpError> {
        Ok(self.connected_server()?.host_capture().server_extensions())
    }

    /// Send a host request, preserving result fields even when they resemble a
    /// typed SDK result. `params` go out as written, but for a `_meta` that
    /// is `null` or empty, which goes as none; no parameters, or an empty
    /// set, go out as no `params` member (RFC §21.2, RK-21.2-046). On a
    /// 2026-07-28 connection the protocol's own `_meta` entries go with
    /// them, over the caller's of the same names; a provider given
    /// `propagate_trace_context` adds the host's trace context, unless the
    /// caller wrote one of its own, which goes whole.
    ///
    /// # Errors
    /// Returns `NotConnected`; `Validation`, with nothing sent, when the
    /// `_meta` of `params` is neither an object nor `null`; a
    /// server/transport `Call` error, or `CallTimeout` when the configured
    /// deadline expires. A malformed result metadata field returns
    /// `Validation`, as Python's generic result model.
    pub async fn request(
        &self,
        method: &str,
        params: Option<&Metadata>,
        options: RequestOptions,
    ) -> Result<Metadata, McpError> {
        self.connected_server()?;
        let mut result = self
            .host_request(
                method,
                host_params(params)?,
                (options.timeout, options.timeout),
            )
            .await?;
        validate_metadata(&result)?;
        // Python's generic Result.model_dump(exclude_none=True) removes null
        // model fields, but leaves nulls inside nested JSON values intact.
        result.retain(|_, value| !value.is_null());
        Ok(result)
    }

    /// Read a resource as JSON, including ordered contents, explicit nulls and
    /// server extension fields that the SDK's concrete result cannot represent.
    /// What a server of MCP 2026-07-28 asks first is answered as in
    /// [`call_tool_result`](Self::call_tool_result).
    ///
    /// # Errors
    /// As `request`; an invalid URI or result is a `Validation` error. What
    /// the server asks first and gets no answer to is an `InputRequired`, an
    /// `AnswerRefused` or a `QuestionHandler` error.
    pub async fn read_resource(
        &self,
        uri: &str,
        options: ReadResourceOptions,
    ) -> Result<Metadata, McpError> {
        let modern = self.connected_server()?.host_capture().modern();
        let uri = crate::resources::uri(uri)?;
        let read = |retry: Retry, left| {
            let params = read_params(&uri, retry);
            async move {
                let bounds = (left, options.timeout);
                let result = self
                    .host_request("resources/read", Some(params), bounds)
                    .await?;
                Ok(if modern && asks(&result) {
                    Answered::InputRequired(result)
                } else {
                    Answered::Result(result)
                })
            }
        };
        let subject = Subject::Resource(uri.clone());
        let mut time = ServerTime::new(options.timeout);
        let result = self.questions().settled(read, &subject, &mut time).await?;
        crate::resources::result(result)
    }

    /// Send `method` with `params` written as given, the host's trace
    /// context added when the provider propagates it: `None` writes no
    /// `params` member. It has `left` of the caller's `timeout`, which the
    /// error past it names.
    async fn host_request(
        &self,
        method: &str,
        params: Option<Metadata>,
        (left, timeout): (Duration, Duration),
    ) -> Result<Metadata, McpError> {
        let server = self.connected_server()?;
        let late = || McpError::CallTimeout {
            tool: method.into(),
            after: timeout,
        };
        let params = server.carrying_trace(params);
        server.asked(method, params, left, late).await
    }
}

impl McpServer {
    /// `params` with the host's trace context, when the connection propagates
    /// it. Read where the request is made: the context is the caller's.
    pub(crate) fn carrying_trace(&self, params: Option<Metadata>) -> Option<Metadata> {
        if self.host_capture().propagates() {
            crate::trace::stamped(params, &crate::trace::host_context())
        } else {
            params
        }
    }

    /// The server's own result of `method`, sent with `params` as they are,
    /// within `left`; `late` past it.
    pub(crate) async fn asked(
        &self,
        method: &str,
        params: Option<Metadata>,
        left: Duration,
        late: impl FnOnce() -> McpError,
    ) -> Result<Metadata, McpError> {
        let ticket = self.host_capture().ticket();
        let mut request = CustomRequest::new(method, params.clone().map(Value::Object));
        request.extensions.insert(ticket.marker(params));
        let response = async {
            self.host_request(ClientRequest::CustomRequest(request))
                .await
                .map_err(|error| McpError::Call {
                    message: bounded_message(&if let ServiceError::McpError(error) = &error {
                        error.message.to_string()
                    } else {
                        error.to_string()
                    }),
                })
        };
        within(response, left, late).await?;
        ticket
            .take()
            .and_then(|value| value.as_object().cloned())
            .ok_or_else(|| McpError::Call {
                message: "expected an MCP result object".into(),
            })
    }
}

/// The parameters of a read of `uri`, with what `retry` carries when the
/// server asked something first.
fn read_params(uri: &str, retry: Retry) -> Metadata {
    let mut params = Metadata::from_iter([("uri".to_owned(), Value::from(uri))]);
    if let Some(answers) = retry.answers {
        params.insert("inputResponses".to_owned(), Value::Object(answers));
    }
    if let Some(state) = retry.state {
        params.insert("requestState".to_owned(), Value::String(state));
    }
    params
}

/// A host request's parameters as they go out (RFC §21.2, RK-21.2-046): as
/// the caller wrote them, but for a `_meta` that is `null` or empty, which
/// goes as none; `None` when nothing is left, so that the request carries no
/// `params` member, as Python's SDK sends it.
///
/// # Errors
/// Returns `Validation` when `_meta` is neither an object nor `null`, as
/// Python's request model refuses it.
fn host_params(params: Option<&Metadata>) -> Result<Option<Metadata>, McpError> {
    let Some(params) = params else {
        return Ok(None);
    };
    let mut sent = params.clone();
    let empty = match sent.get("_meta") {
        None => false,
        Some(Value::Null) => true,
        Some(Value::Object(meta)) => meta.is_empty(),
        Some(_) => {
            return Err(McpError::Validation {
                reason: "expected request metadata to be an object or null",
            });
        }
    };
    if empty {
        sent.shift_remove("_meta");
    }
    Ok((!sent.is_empty()).then_some(sent))
}

pub(crate) fn validate_metadata(result: &Metadata) -> Result<(), McpError> {
    if result
        .get("_meta")
        .is_some_and(|value| !value.is_null() && !value.is_object())
    {
        return Err(McpError::Validation {
            reason: "expected result metadata to be an object or null",
        });
    }
    Ok(())
}
