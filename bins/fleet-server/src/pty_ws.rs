use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use fleet_core::{PtyOutputEvent, PtySession};
use fleet_proto::{
    DEFAULT_PTY_COLS, DEFAULT_PTY_ROWS, MAX_PTY_CHUNK_BYTES, MAX_PTY_DIMENSION, PtyOpenRequest,
    SandboxId,
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::warn;

use crate::error::ApiError;
use crate::routes::require_owner;
use crate::state::ServerState;

#[derive(Debug, Deserialize)]
pub(crate) struct PtyQuery {
    pub cols: Option<u16>,
    pub rows: Option<u16>,
    pub cwd: Option<String>,
    pub term: Option<String>,
    pub shell: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsPtyClientMsg {
    Input { data: String },
    Resize { cols: u16, rows: u16 },
    Close,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WsPtyServerMsg {
    Exit { exit_code: i32 },
    Error { message: String },
}

pub(crate) async fn pty_websocket(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Query(query): Query<PtyQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let pty_req = build_pty_request(query)?;

    // Validate ownership, running state, and open the PTY BEFORE upgrading to WebSocket
    // so errors return standard JSON HTTP responses (401/403/404/409).
    let pty = state.engine.open_pty(&id, Some(&owner), pty_req).await?;
    let shutdown_rx = state.shutdown_receiver();

    let max_ws_bytes = MAX_PTY_CHUNK_BYTES.saturating_mul(2);
    Ok(ws
        .max_message_size(max_ws_bytes)
        .max_frame_size(max_ws_bytes)
        .on_upgrade(move |socket| serve_ws_pty(socket, pty, shutdown_rx)))
}

fn build_pty_request(query: PtyQuery) -> Result<PtyOpenRequest, ApiError> {
    if query.cols == Some(0) || query.rows == Some(0) {
        return Err(ApiError::bad_request(
            "pty cols and rows must be greater than zero",
        ));
    }
    if let Some(cols) = query.cols {
        if cols > MAX_PTY_DIMENSION {
            return Err(ApiError::bad_request(format!(
                "pty cols must not exceed {MAX_PTY_DIMENSION}"
            )));
        }
    }
    if let Some(rows) = query.rows {
        if rows > MAX_PTY_DIMENSION {
            return Err(ApiError::bad_request(format!(
                "pty rows must not exceed {MAX_PTY_DIMENSION}"
            )));
        }
    }
    if let Some(cwd) = &query.cwd {
        if cwd.is_empty() || cwd.contains('\0') {
            return Err(ApiError::bad_request(
                "pty cwd must be non-empty without NUL",
            ));
        }
    }
    if let Some(term) = &query.term {
        if term.is_empty() || term.contains('\0') || term.chars().any(char::is_control) {
            return Err(ApiError::bad_request(
                "pty term must be non-empty without control characters",
            ));
        }
    }
    if let Some(shell) = &query.shell {
        if shell.is_empty() || shell.contains('\0') || shell.chars().any(char::is_control) {
            return Err(ApiError::bad_request(
                "pty shell must be non-empty without control characters",
            ));
        }
    }

    let mut req = PtyOpenRequest::new_shell(
        query.cols.unwrap_or(DEFAULT_PTY_COLS),
        query.rows.unwrap_or(DEFAULT_PTY_ROWS),
    );
    if let Some(shell) = query.shell {
        req.command = vec![shell];
    }
    req.cwd = query.cwd;
    if let Some(term) = query.term {
        req.term = Some(term);
    }
    Ok(req)
}

async fn serve_ws_pty(
    mut socket: WebSocket,
    mut pty: PtySession,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut input_closed = false;

    loop {
        if *shutdown_rx.borrow() {
            let _ = pty.writer.close().await;
            let _ = socket.send(Message::Close(None)).await;
            return;
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = pty.writer.close().await;
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                }
            }
            ev = pty.reader.next_event() => {
                match ev {
                    Ok(Some(PtyOutputEvent::Data(bytes))) => {
                        if socket.send(Message::Binary(bytes.into())).await.is_err() {
                            let _ = pty.writer.close().await;
                            return;
                        }
                    }
                    Ok(Some(PtyOutputEvent::Exit { exit_code })) => {
                        if let Ok(payload) = serde_json::to_string(&WsPtyServerMsg::Exit { exit_code }) {
                            let _ = socket.send(Message::Text(payload.into())).await;
                        }
                        let _ = socket.send(Message::Close(None)).await;
                        return;
                    }
                    Ok(None) => {
                        let _ = socket.send(Message::Close(None)).await;
                        return;
                    }
                    Err(err) => {
                        warn!(error = %err, "PTY WebSocket stream error");
                        send_ws_error(&mut socket, "runtime driver error".into()).await;
                        let _ = socket.send(Message::Close(None)).await;
                        return;
                    }
                }
            }
            ws_msg = socket.recv(), if !input_closed => {
                match ws_msg {
                    Some(Ok(Message::Binary(bytes))) => {
                        if bytes.len() > MAX_PTY_CHUNK_BYTES {
                            send_ws_error(
                                &mut socket,
                                format!("pty input exceeds {MAX_PTY_CHUNK_BYTES} bytes"),
                            )
                            .await;
                            let _ = pty.writer.close().await;
                            let _ = socket.send(Message::Close(None)).await;
                            return;
                        }
                        if pty.writer.write_input(bytes.to_vec()).await.is_err() {
                            input_closed = true;
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<WsPtyClientMsg>(&text) {
                            Ok(WsPtyClientMsg::Input { data }) => {
                                if data.len() > MAX_PTY_CHUNK_BYTES {
                                    send_ws_error(
                                        &mut socket,
                                        format!("pty input exceeds {MAX_PTY_CHUNK_BYTES} bytes"),
                                    )
                                    .await;
                                    let _ = pty.writer.close().await;
                                    let _ = socket.send(Message::Close(None)).await;
                                    return;
                                }
                                if pty.writer.write_input(data.into_bytes()).await.is_err() {
                                    input_closed = true;
                                }
                            }
                            Ok(WsPtyClientMsg::Resize { cols, rows }) => {
                                if cols == 0 || rows == 0 || cols > MAX_PTY_DIMENSION || rows > MAX_PTY_DIMENSION {
                                    send_ws_error(
                                        &mut socket,
                                        format!("pty resize dimensions must be in 1..={MAX_PTY_DIMENSION}"),
                                    )
                                    .await;
                                    continue;
                                }
                                if pty.writer.resize(cols, rows).await.is_err() {
                                    input_closed = true;
                                }
                            }
                            Ok(WsPtyClientMsg::Close) => {
                                let _ = pty.writer.close().await;
                                let _ = socket.send(Message::Close(None)).await;
                                return;
                            }
                            Err(_) => {
                                send_ws_error(
                                    &mut socket,
                                    "invalid PTY WebSocket control message".into(),
                                )
                                .await;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {
                        // Axum/tungstenite automatically replies to Ping frames with Pong.
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        let _ = pty.writer.close().await;
                        return;
                    }
                }
            }
        }
    }
}

async fn send_ws_error(socket: &mut WebSocket, message: String) {
    if let Ok(payload) = serde_json::to_string(&WsPtyServerMsg::Error { message }) {
        let _ = socket.send(Message::Text(payload.into())).await;
    }
}
