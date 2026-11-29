use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{
    AgentRequest, AgentResponse, ExecOutputChunk, ExecRequest, ExecResult, OutputStream,
    PROTOCOL_VERSION, ProtoError, ProtoErrorCode,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::process::Command;
use tokio::sync::mpsc;

const STREAM_CHUNK_BYTES: usize = 8192;
const STREAM_CHANNEL_CAPACITY: usize = 32;
/// Hard ceiling for exec timeouts (24 hours) so huge `timeout_ms` values never overflow `Instant`.
const MAX_EXEC_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Debug)]
pub struct AgentState {
    started_at: Instant,
    agent_version: &'static str,
}

impl Default for AgentState {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentState {
    #[must_use]
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            agent_version: env!("CARGO_PKG_VERSION"),
        }
    }

    #[must_use]
    pub fn uptime_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionOutcome {
    Closed,
    ShutdownRequested,
}

/// Serves a single framed `fleet-proto` connection (vsock or unix stream).
/// Requires a matching `Hello` protocol version handshake before other requests.
pub async fn serve_stream<S>(
    mut stream: S,
    state: Arc<AgentState>,
) -> Result<SessionOutcome, ProtoError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut negotiated = false;

    while let Some(request) = read_frame::<_, AgentRequest>(&mut stream).await? {
        if !negotiated {
            match request {
                AgentRequest::Hello { protocol_version } => {
                    if protocol_version != PROTOCOL_VERSION {
                        write_frame(
                            &mut stream,
                            &AgentResponse::Error {
                                code: ProtoErrorCode::UnsupportedVersion,
                                message: format!(
                                    "unsupported protocol version {protocol_version}, expected {PROTOCOL_VERSION}"
                                ),
                            },
                        )
                        .await?;
                        return Err(ProtoError::UnsupportedProtocolVersion {
                            received: protocol_version,
                            expected: PROTOCOL_VERSION,
                        });
                    }
                    negotiated = true;
                    write_frame(
                        &mut stream,
                        &AgentResponse::HelloAck {
                            protocol_version: PROTOCOL_VERSION,
                            agent_version: state.agent_version.to_string(),
                        },
                    )
                    .await?;
                    continue;
                }
                _ => {
                    write_frame(
                        &mut stream,
                        &AgentResponse::Error {
                            code: ProtoErrorCode::InvalidRequest,
                            message: "must send Hello handshake before other requests".into(),
                        },
                    )
                    .await?;
                    continue;
                }
            }
        }

        match request {
            AgentRequest::Hello { protocol_version } => {
                if protocol_version != PROTOCOL_VERSION {
                    write_frame(
                        &mut stream,
                        &AgentResponse::Error {
                            code: ProtoErrorCode::UnsupportedVersion,
                            message: format!(
                                "unsupported protocol version {protocol_version}, expected {PROTOCOL_VERSION}"
                            ),
                        },
                    )
                    .await?;
                } else {
                    write_frame(
                        &mut stream,
                        &AgentResponse::HelloAck {
                            protocol_version: PROTOCOL_VERSION,
                            agent_version: state.agent_version.to_string(),
                        },
                    )
                    .await?;
                }
            }
            AgentRequest::Health => {
                write_frame(
                    &mut stream,
                    &AgentResponse::HealthOk {
                        uptime_ms: state.uptime_ms(),
                    },
                )
                .await?;
            }
            AgentRequest::Exec(exec_req) => {
                handle_exec(&mut stream, exec_req).await?;
            }
            AgentRequest::SyncFs => match run_sync_fs().await {
                Ok(()) => write_frame(&mut stream, &AgentResponse::SyncFsOk).await?,
                Err(message) => {
                    write_frame(
                        &mut stream,
                        &AgentResponse::Error {
                            code: ProtoErrorCode::Internal,
                            message,
                        },
                    )
                    .await?;
                }
            },
            AgentRequest::Shutdown => {
                write_frame(&mut stream, &AgentResponse::ShutdownAck).await?;
                return Ok(SessionOutcome::ShutdownRequested);
            }
        }
    }

    Ok(SessionOutcome::Closed)
}

async fn run_sync_fs() -> Result<(), String> {
    let join_res = tokio::task::spawn_blocking(|| {
        let bin = ["/bin/sync", "/usr/bin/sync"]
            .into_iter()
            .find(|candidate| Path::new(candidate).exists())
            .unwrap_or("sync");
        let status = std::process::Command::new(bin)
            .status()
            .map_err(|err| format!("failed to run '{bin}': {err}"))?;
        if status.success() {
            Ok(())
        } else {
            Err(format!("'{bin}' exited with status {status}"))
        }
    })
    .await;

    match join_res {
        Ok(inner) => inner,
        Err(err) => Err(format!("sync task failed: {err}")),
    }
}

async fn handle_exec<W>(writer: &mut W, req: ExecRequest) -> Result<(), ProtoError>
where
    W: AsyncWrite + Unpin,
{
    let Some((program, args)) = req.command.split_first() else {
        write_frame(
            writer,
            &AgentResponse::Error {
                code: ProtoErrorCode::InvalidRequest,
                message: "exec command must not be empty".into(),
            },
        )
        .await?;
        return Ok(());
    };

    let started = Instant::now();
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    cmd.process_group(0);

    if let Some(cwd) = &req.cwd {
        cmd.current_dir(cwd);
    }
    if !req.env.is_empty() {
        cmd.envs(&req.env);
    }

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            write_frame(
                writer,
                &AgentResponse::Error {
                    code: ProtoErrorCode::ExecFailed,
                    message: format!("failed to spawn '{program}': {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };

    let (tx, mut rx) = mpsc::channel::<ExecOutputChunk>(STREAM_CHANNEL_CAPACITY);

    let stdout_task = child.stdout.take().map(|stdout| {
        let tx = tx.clone();
        tokio::spawn(pump_output(stdout, OutputStream::Stdout, tx))
    });
    let stderr_task = child.stderr.take().map(|stderr| {
        let tx = tx.clone();
        tokio::spawn(pump_output(stderr, OutputStream::Stderr, tx))
    });
    drop(tx);

    let deadline = req.timeout_ms.and_then(|ms| {
        let bounded = ms.min(MAX_EXEC_TIMEOUT_MS);
        tokio::time::Instant::now().checked_add(Duration::from_millis(bounded))
    });
    let mut timed_out = false;
    let mut wait_status = None;

    loop {
        if let Some(deadline_at) = deadline {
            tokio::select! {
                chunk = rx.recv() => {
                    match chunk {
                        Some(chunk) => write_frame(writer, &AgentResponse::ExecStream(chunk)).await?,
                        None => break,
                    }
                }
                () = tokio::time::sleep_until(deadline_at) => {
                    timed_out = true;
                    let _ = child.kill().await;
                    wait_status = child.wait().await.ok();
                    break;
                }
            }
        } else {
            match rx.recv().await {
                Some(chunk) => write_frame(writer, &AgentResponse::ExecStream(chunk)).await?,
                None => break,
            }
        }
    }

    // Drop the receiver before awaiting/aborting pump tasks so no writer can deadlock on a full channel.
    drop(rx);
    if timed_out {
        if let Some(handle) = stdout_task {
            handle.abort();
            let _ = handle.await;
        }
        if let Some(handle) = stderr_task {
            handle.abort();
            let _ = handle.await;
        }
    } else {
        if let Some(handle) = stdout_task {
            let _ = handle.await;
        }
        if let Some(handle) = stderr_task {
            let _ = handle.await;
        }
    }

    let status = match wait_status {
        Some(status) => Some(status),
        None => child.wait().await.ok(),
    };
    let exit_code = if timed_out {
        124
    } else {
        status.and_then(|s| s.code()).unwrap_or(-1)
    };
    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

    write_frame(
        writer,
        &AgentResponse::ExecDone(ExecResult {
            exit_code,
            duration_ms,
            timed_out,
        }),
    )
    .await
}

async fn pump_output<R>(mut reader: R, stream: OutputStream, tx: mpsc::Sender<ExecOutputChunk>)
where
    R: AsyncRead + Unpin,
{
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let chunk = ExecOutputChunk {
                    stream,
                    data: buf[..n].to_vec(),
                };
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn handshake(
        client: &mut tokio::io::DuplexStream,
    ) -> Result<(), Box<dyn std::error::Error>> {
        write_frame(
            client,
            &AgentRequest::Hello {
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await?;
        let ack = read_frame::<_, AgentResponse>(client).await?;
        assert!(matches!(
            ack,
            Some(AgentResponse::HelloAck {
                protocol_version: PROTOCOL_VERSION,
                ..
            })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn handshake_health_exec_and_shutdown() -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));

        handshake(&mut client).await?;

        write_frame(&mut client, &AgentRequest::Health).await?;
        let health = read_frame::<_, AgentResponse>(&mut client).await?;
        assert!(matches!(health, Some(AgentResponse::HealthOk { .. })));

        let mut req = ExecRequest::new(vec![
            "/bin/sh".into(),
            "-c".into(),
            "printf out; printf err >&2".into(),
        ]);
        req.timeout_ms = Some(5_000);
        write_frame(&mut client, &AgentRequest::Exec(req)).await?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let done = loop {
            match read_frame::<_, AgentResponse>(&mut client).await? {
                Some(AgentResponse::ExecStream(chunk)) => match chunk.stream {
                    OutputStream::Stdout => stdout.extend_from_slice(&chunk.data),
                    OutputStream::Stderr => stderr.extend_from_slice(&chunk.data),
                },
                Some(AgentResponse::ExecDone(res)) => break res,
                other => return Err(format!("unexpected frame: {other:?}").into()),
            }
        };
        assert_eq!(done.exit_code, 0);
        assert!(!done.timed_out);
        assert_eq!(stdout, b"out");
        assert_eq!(stderr, b"err");

        write_frame(&mut client, &AgentRequest::Shutdown).await?;
        let shut = read_frame::<_, AgentResponse>(&mut client).await?;
        assert!(matches!(shut, Some(AgentResponse::ShutdownAck)));

        let outcome = server_task.await??;
        assert_eq!(outcome, SessionOutcome::ShutdownRequested);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_unsupported_protocol_version() -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(4096);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));

        write_frame(
            &mut client,
            &AgentRequest::Hello {
                protocol_version: 999,
            },
        )
        .await?;
        let resp = read_frame::<_, AgentResponse>(&mut client).await?;
        assert!(matches!(
            resp,
            Some(AgentResponse::Error {
                code: ProtoErrorCode::UnsupportedVersion,
                ..
            })
        ));
        let server_res = server_task.await?;
        assert!(matches!(
            server_res,
            Err(ProtoError::UnsupportedProtocolVersion { received: 999, .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn enforces_exec_timeout_under_heavy_output_and_grandchildren()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));

        handshake(&mut client).await?;

        // High-output command + grandchild holding stdout open must still terminate promptly at timeout.
        let mut req = ExecRequest::new(vec![
            "/bin/sh".into(),
            "-c".into(),
            "(sleep 5) & while true; do echo noisy-output-line; done".into(),
        ]);
        req.timeout_ms = Some(120);
        write_frame(&mut client, &AgentRequest::Exec(req)).await?;

        let started = Instant::now();
        let done = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match read_frame::<_, AgentResponse>(&mut client).await? {
                    Some(AgentResponse::ExecStream(_)) => {}
                    Some(AgentResponse::ExecDone(res)) => return Ok::<_, ProtoError>(res),
                    other => {
                        return Err(ProtoError::Io(std::io::Error::other(format!(
                            "unexpected frame: {other:?}"
                        ))));
                    }
                }
            }
        })
        .await??;

        assert!(done.timed_out);
        assert_eq!(done.exit_code, 124);
        assert!(started.elapsed() < Duration::from_secs(2));

        drop(client);
        let _ = server_task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn handles_extreme_timeout_without_panicking() -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(4096);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));

        handshake(&mut client).await?;

        let mut req = ExecRequest::new(vec!["/bin/sh".into(), "-c".into(), "printf ok".into()]);
        req.timeout_ms = Some(u64::MAX);
        write_frame(&mut client, &AgentRequest::Exec(req)).await?;

        let done = loop {
            match read_frame::<_, AgentResponse>(&mut client).await? {
                Some(AgentResponse::ExecStream(_)) => {}
                Some(AgentResponse::ExecDone(res)) => break res,
                other => return Err(format!("unexpected frame: {other:?}").into()),
            }
        };
        assert_eq!(done.exit_code, 0);
        assert!(!done.timed_out);

        drop(client);
        let _ = server_task.await?;
        Ok(())
    }
}
