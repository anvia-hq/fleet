//! Model Context Protocol (stdio) adapter over `fleet-engine`.
//!
//! `fleet-mcp` is a thin transport (ADR 0001, ADR 0008): it parses JSON-RPC, maps tool calls to
//! requests, and dispatches them in-process through the `fleet-server` router so that every
//! validation and security policy lives in a single place.

pub mod tools;

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, header};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tower::ServiceExt;

use crate::tools::{RouterCall, ToolError};

const LATEST_PROTOCOL_VERSION: &str = "2025-06-18";
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const MAX_TOOL_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const OWNER_HEADER: &str = "x-fleet-owner";
/// Maximum accepted size of one JSON-RPC line (matches the router's request body ceiling).
const MAX_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum concurrently executing requests per session; reading pauses when saturated.
const MAX_IN_FLIGHT_REQUESTS: usize = 32;
const REPLY_BUFFER: usize = 256;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;

const INSTRUCTIONS: &str = "fleet runs commands in hardware-isolated microVM sandboxes. Typical flow: \
sandbox_create (optionally with workspace_path to get a copy-on-write fork of the project), then \
sandbox_exec / fs_read / fs_write, then sandbox_diff to review changes and sandbox_export to \
copy them out, and finally sandbox_destroy. Networking is off unless egress_hosts is set. \
Secrets are never visible in the guest; reference them by host env var name.";

/// In-process MCP server bound to one owner identity and one `fleet-server` router.
pub struct McpServer {
    router: Router,
    owner: String,
}

impl McpServer {
    #[must_use]
    pub fn new(router: Router, owner: impl Into<String>) -> Self {
        Self {
            router,
            owner: owner.into(),
        }
    }

    /// Handles one newline-delimited JSON-RPC message and returns the reply line, if any.
    pub async fn handle_line(&self, line: &str) -> Option<String> {
        let reply = match serde_json::from_str::<Value>(line) {
            Ok(message) => self.handle_message(message).await,
            Err(_) => Some(error_response(Value::Null, PARSE_ERROR, "parse error")),
        };
        reply.map(|value| value.to_string())
    }

    async fn handle_message(&self, message: Value) -> Option<Value> {
        let Value::Object(obj) = message else {
            return Some(error_response(
                Value::Null,
                INVALID_REQUEST,
                "batch and non-object messages are not supported",
            ));
        };

        let method = obj.get("method").and_then(Value::as_str);
        let id = obj.get("id").cloned();

        let Some(method) = method else {
            // A response to a server-initiated request (none are sent) or a malformed message.
            if obj.contains_key("result") || obj.contains_key("error") {
                return None;
            }
            return Some(error_response(
                id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "missing method",
            ));
        };

        // Notifications (no id) never receive a reply.
        let id = id?;
        if !matches!(id, Value::String(_) | Value::Number(_)) {
            return Some(error_response(
                Value::Null,
                INVALID_REQUEST,
                "id must be a string or number",
            ));
        }

        let params = obj.get("params").cloned().unwrap_or(Value::Null);
        let outcome = match method {
            "initialize" => Ok(initialize_result(&params)),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": tools::definitions() })),
            "tools/call" => self.call_tool(&params).await,
            other => Err((METHOD_NOT_FOUND, format!("method not found: {other}"))),
        };

        Some(match outcome {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err((code, message)) => error_response(id, code, &message),
        })
    }

    async fn call_tool(&self, params: &Value) -> Result<Value, (i64, String)> {
        let name = params.get("name").and_then(Value::as_str).ok_or((
            INVALID_PARAMS,
            "tools/call requires a string 'name'".to_string(),
        ))?;
        let empty = Map::new();
        let args = match params.get("arguments") {
            None | Some(Value::Null) => &empty,
            Some(Value::Object(map)) => map,
            Some(_) => {
                return Err((INVALID_PARAMS, "'arguments' must be an object".to_string()));
            }
        };

        let call = match tools::build_call(name, args) {
            Ok(call) => call,
            Err(ToolError::UnknownTool(tool)) => {
                return Err((INVALID_PARAMS, format!("unknown tool: {tool}")));
            }
            Err(ToolError::InvalidArguments(message)) => return Ok(tool_result(true, &message)),
        };

        Ok(match self.dispatch(call).await {
            Ok((false, text)) if name == "sandbox_exec" => {
                tool_result(false, &exec_output_as_text(&text))
            }
            Ok((is_error, text)) => tool_result(is_error, &text),
            Err(message) => tool_result(true, &message),
        })
    }

    async fn dispatch(&self, call: RouterCall) -> Result<(bool, String), String> {
        let mut builder = Request::builder()
            .method(call.method)
            .uri(&call.path)
            .header(OWNER_HEADER, &self.owner);
        let body = match call.body {
            Some(value) => {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
                Body::from(value.to_string())
            }
            None => Body::empty(),
        };
        let request = builder
            .body(body)
            .map_err(|err| format!("failed to build request: {err}"))?;

        let response = self
            .router
            .clone()
            .oneshot(request)
            .await
            .map_err(|err| format!("router error: {err}"))?;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), MAX_TOOL_RESPONSE_BYTES)
            .await
            .map_err(|_| "tool response exceeded the maximum size".to_string())?;
        Ok((
            !status.is_success(),
            String::from_utf8_lossy(&bytes).into_owned(),
        ))
    }
}

fn initialize_result(params: &Value) -> Value {
    let requested = params.get("protocolVersion").and_then(Value::as_str);
    let version = requested
        .filter(|candidate| SUPPORTED_PROTOCOL_VERSIONS.contains(candidate))
        .unwrap_or(LATEST_PROTOCOL_VERSION);
    json!({
        "protocolVersion": version,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "fleet-mcp", "version": env!("CARGO_PKG_VERSION") },
        "instructions": INSTRUCTIONS
    })
}

/// The engine serializes exec `stdout`/`stderr` as arrays of byte values, which a model cannot read.
/// Rewrites them as lossy UTF-8 strings; any other shape is returned untouched.
fn exec_output_as_text(body: &str) -> String {
    let Ok(Value::Object(mut outcome)) = serde_json::from_str::<Value>(body) else {
        return body.to_string();
    };
    for key in ["stdout", "stderr"] {
        let Some(Value::Array(items)) = outcome.get(key) else {
            continue;
        };
        let bytes: Option<Vec<u8>> = items
            .iter()
            .map(|item| item.as_u64().and_then(|n| u8::try_from(n).ok()))
            .collect();
        if let Some(bytes) = bytes {
            let text = String::from_utf8_lossy(&bytes).into_owned();
            outcome.insert(key.to_string(), Value::String(text));
        }
    }
    Value::Object(outcome).to_string()
}

fn tool_result(is_error: bool, text: &str) -> Value {
    json!({ "content": [{ "type": "text", "text": text }], "isError": is_error })
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

/// Serves newline-delimited JSON-RPC until the reader reaches EOF.
///
/// Requests run concurrently so a long `sandbox_exec` never blocks `ping` or other calls;
/// replies are serialized through a single writer so lines are never interleaved.
pub async fn serve<R, W>(
    server: Arc<McpServer>,
    mut reader: R,
    mut writer: W,
) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel::<String>(REPLY_BUFFER);
    let writer_task = tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            if writer.write_all(line.as_bytes()).await.is_err()
                || writer.write_all(b"\n").await.is_err()
                || writer.flush().await.is_err()
            {
                break;
            }
        }
    });

    let permits = Arc::new(Semaphore::new(MAX_IN_FLIGHT_REQUESTS));
    let mut in_flight = JoinSet::new();
    let mut buf: Vec<u8> = Vec::new();
    let result = loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) => break Ok(()),
            Ok(_) => {}
            Err(err) => break Err(err),
        }

        let rejection = if buf.len() > MAX_LINE_BYTES {
            Some(error_response(
                Value::Null,
                INVALID_REQUEST,
                "message too large",
            ))
        } else if std::str::from_utf8(&buf).is_err() {
            Some(error_response(
                Value::Null,
                PARSE_ERROR,
                "message is not valid UTF-8",
            ))
        } else {
            None
        };
        if let Some(reply) = rejection {
            if tx.send(reply.to_string()).await.is_err() {
                break Ok(());
            }
            continue;
        }
        let owned = String::from_utf8_lossy(&buf).trim().to_string();
        if owned.is_empty() {
            continue;
        }

        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            break Ok(());
        };
        let server = Arc::clone(&server);
        let tx = tx.clone();
        in_flight.spawn(async move {
            if let Some(reply) = server.handle_line(&owned).await {
                let _ = tx.send(reply).await;
            }
            drop(permit);
        });
    };

    while in_flight.join_next().await.is_some() {}
    drop(tx);
    let _ = writer_task.await;
    result
}

#[cfg(test)]
mod tests {
    use super::exec_output_as_text;
    use serde_json::{Value, json};

    #[test]
    fn exec_byte_arrays_become_text() {
        let body =
            json!({ "exit_code": 0, "stdout": [104, 105, 10], "stderr": [], "timed_out": false });
        let out: Value =
            serde_json::from_str(&exec_output_as_text(&body.to_string())).unwrap_or_default();
        assert_eq!(out["stdout"], "hi\n");
        assert_eq!(out["stderr"], "");
        assert_eq!(out["exit_code"], 0);
    }

    #[test]
    fn invalid_utf8_is_lossy_and_other_shapes_pass_through() {
        let out: Value = serde_json::from_str(&exec_output_as_text(r#"{"stdout":[255,65]}"#))
            .unwrap_or_default();
        assert_eq!(out["stdout"], "\u{fffd}A");
        assert_eq!(exec_output_as_text("not json"), "not json");
        let untouched = r#"{"stdout":"already text","stderr":[300]}"#;
        let out: Value = serde_json::from_str(&exec_output_as_text(untouched)).unwrap_or_default();
        assert_eq!(out["stdout"], "already text");
        assert_eq!(out["stderr"], json!([300]));
    }
}
