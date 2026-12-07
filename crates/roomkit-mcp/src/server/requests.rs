//! Preserve SDK request/result handling while legacy callers own queued writes.

use rmcp::model::{CallToolRequestParams, CallToolResponse, ClientRequest, ServerResult};
use rmcp::service::ServiceError;

use super::McpServer;
use crate::questions::settling::Answered;
use crate::tasks::{Called, gives_a_task};

impl McpServer {
    pub(crate) async fn host_request(
        &self,
        request: ClientRequest,
    ) -> Result<ServerResult, ServiceError> {
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            return crate::http::legacy::request::send(&self.inner.peer, writer, request).await;
        }
        self.inner.peer.send_request(request).await
    }

    /// The server's answer to a tool call: its result, or, on a 2026-07-28
    /// connection, what it asks first or the task it runs the call as.
    pub(super) async fn tool_request(
        &self,
        params: CallToolRequestParams,
    ) -> Result<Answered<Called>, ServiceError> {
        let result = |result| Answered::Result(Called::Result(Box::new(result)));
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            let request = ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(params));
            let answer =
                crate::http::legacy::request::send(&self.inner.peer, writer, request).await?;
            return if let ServerResult::CallToolResult(answer) = answer {
                Ok(result(answer))
            } else {
                Err(ServiceError::UnexpectedResponse)
            };
        }
        let given = match self.inner.peer.call_tool_once(params).await? {
            CallToolResponse::Complete(answer) => return Ok(result(answer)),
            CallToolResponse::InputRequired(shown) => crate::raw::carried(&shown),
            CallToolResponse::Task(_) | _ => None,
        };
        let given = given.ok_or(ServiceError::UnexpectedResponse)?;
        Ok(if gives_a_task(&given) {
            let server = self.clone();
            Answered::Result(Called::Task { server, given })
        } else {
            Answered::InputRequired(given)
        })
    }
}
