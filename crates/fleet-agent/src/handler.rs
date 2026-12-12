use std::fs;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{
    AgentRequest, AgentResponse, ExecOutputChunk, ExecRequest, ExecResult, FsEntry, FsEntryKind,
    FsStat, MAX_FS_LIST_ENTRIES, MAX_FS_PAYLOAD_BYTES, OutputStream, PROTOCOL_VERSION, ProtoError,
    ProtoErrorCode,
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
    fs_root: Option<PathBuf>,
    default_cwd: Option<PathBuf>,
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
            fs_root: None,
            default_cwd: None,
        }
    }

    #[must_use]
    pub fn with_fs_root(root: impl Into<PathBuf>) -> Self {
        Self {
            started_at: Instant::now(),
            agent_version: env!("CARGO_PKG_VERSION"),
            fs_root: Some(root.into()),
            default_cwd: None,
        }
    }

    #[must_use]
    pub fn with_default_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.default_cwd = Some(cwd.into());
        self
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
                handle_exec(&mut stream, exec_req, state.default_cwd.as_deref()).await?;
            }
            AgentRequest::PtyOpen(pty_req) => {
                crate::pty::handle_pty(&mut stream, pty_req, state.default_cwd.as_deref()).await?;
                return Ok(SessionOutcome::Closed);
            }
            AgentRequest::PtyInput { .. }
            | AgentRequest::PtyResize { .. }
            | AgentRequest::PtyClose => {
                write_frame(
                    &mut stream,
                    &AgentResponse::Error {
                        code: ProtoErrorCode::InvalidRequest,
                        message: "PTY control frames require an active PtyOpen session".into(),
                    },
                )
                .await?;
            }
            AgentRequest::FsRead { path } => {
                let resp = handle_fs_read(state.fs_root.clone(), path).await;
                write_frame(&mut stream, &resp).await?;
            }
            AgentRequest::FsWrite { path, data } => {
                let resp = handle_fs_write(state.fs_root.clone(), path, data).await;
                write_frame(&mut stream, &resp).await?;
            }
            AgentRequest::FsList { path } => {
                let resp = handle_fs_list(state.fs_root.clone(), path).await;
                write_frame(&mut stream, &resp).await?;
            }
            AgentRequest::FsStat { path } => {
                let resp = handle_fs_stat(state.fs_root.clone(), path).await;
                write_frame(&mut stream, &resp).await?;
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

fn resolve_agent_path(
    fs_root: Option<&Path>,
    raw: &str,
) -> Result<(Option<PathBuf>, PathBuf), (ProtoErrorCode, String)> {
    if raw.is_empty() || raw.contains('\0') {
        return Err((
            ProtoErrorCode::InvalidRequest,
            "path must be non-empty without NUL bytes".into(),
        ));
    }
    let Some(root) = fs_root else {
        return Ok((None, PathBuf::from(raw)));
    };

    let canonical_root = fs::canonicalize(root).map_err(|err| {
        (
            ProtoErrorCode::Internal,
            format!("failed canonicalizing agent fs_root: {err}"),
        )
    })?;
    let mut clean = PathBuf::new();
    for component in Path::new(raw).components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => clean.push(part),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err((
                    ProtoErrorCode::InvalidRequest,
                    format!("path '{raw}' escapes agent fs_root"),
                ));
            }
        }
    }

    let components: Vec<_> = clean.components().collect();
    let mut current = canonical_root.clone();
    for (idx, component) in components.iter().enumerate() {
        current.push(component);
        if idx + 1 < components.len() {
            match fs::symlink_metadata(&current) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err((
                            ProtoErrorCode::InvalidRequest,
                            format!("refusing to traverse symlink ancestor in '{raw}'"),
                        ));
                    }
                    if !meta.is_dir() {
                        return Err((
                            ProtoErrorCode::InvalidRequest,
                            format!("ancestor in '{raw}' is not a directory"),
                        ));
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err((
                        ProtoErrorCode::Internal,
                        format!("failed inspecting ancestor in '{raw}': {err}"),
                    ));
                }
            }
        }
    }
    Ok((Some(canonical_root), current))
}

async fn handle_fs_read(fs_root: Option<PathBuf>, path: String) -> AgentResponse {
    match tokio::task::spawn_blocking(move || -> Result<Vec<u8>, (ProtoErrorCode, String)> {
        let (_, target) = resolve_agent_path(fs_root.as_deref(), &path)?;
        let meta = fs::symlink_metadata(&target).map_err(|err| {
            let code = if err.kind() == std::io::ErrorKind::NotFound {
                ProtoErrorCode::NotFound
            } else {
                ProtoErrorCode::Internal
            };
            (code, format!("failed inspecting '{path}': {err}"))
        })?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err((
                ProtoErrorCode::InvalidRequest,
                format!("'{path}' is not a regular file"),
            ));
        }
        if meta.len() > MAX_FS_PAYLOAD_BYTES as u64 {
            return Err((
                ProtoErrorCode::InvalidRequest,
                format!("'{path}' exceeds max payload size ({MAX_FS_PAYLOAD_BYTES} bytes)"),
            ));
        }
        let file = fs::File::open(&target).map_err(|err| {
            (
                ProtoErrorCode::Internal,
                format!("failed opening '{path}': {err}"),
            )
        })?;
        let mut buf = Vec::new();
        file.take((MAX_FS_PAYLOAD_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .map_err(|err| {
                (
                    ProtoErrorCode::Internal,
                    format!("failed reading '{path}': {err}"),
                )
            })?;
        if buf.len() > MAX_FS_PAYLOAD_BYTES {
            return Err((
                ProtoErrorCode::InvalidRequest,
                format!("'{path}' exceeded max payload size ({MAX_FS_PAYLOAD_BYTES} bytes)"),
            ));
        }
        Ok(buf)
    })
    .await
    {
        Ok(Ok(data)) => AgentResponse::FsReadOk { data },
        Ok(Err((code, message))) => AgentResponse::Error { code, message },
        Err(err) => AgentResponse::Error {
            code: ProtoErrorCode::Internal,
            message: format!("fs_read task failed: {err}"),
        },
    }
}

async fn handle_fs_write(fs_root: Option<PathBuf>, path: String, data: Vec<u8>) -> AgentResponse {
    if data.len() > MAX_FS_PAYLOAD_BYTES {
        return AgentResponse::Error {
            code: ProtoErrorCode::InvalidRequest,
            message: format!(
                "write payload ({} bytes) exceeds maximum ({MAX_FS_PAYLOAD_BYTES} bytes)",
                data.len()
            ),
        };
    }

    match tokio::task::spawn_blocking(move || -> Result<usize, (ProtoErrorCode, String)> {
        let (canonical_root, target) = resolve_agent_path(fs_root.as_deref(), &path)?;
        if canonical_root.as_ref().is_some_and(|root| root == &target) {
            return Err((
                ProtoErrorCode::InvalidRequest,
                "fs_write path must name a file inside fs_root".into(),
            ));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                (
                    ProtoErrorCode::Internal,
                    format!("failed creating parent dir for '{path}': {err}"),
                )
            })?;
        }
        match fs::symlink_metadata(&target) {
            Ok(meta) => {
                if meta.file_type().is_dir() {
                    return Err((
                        ProtoErrorCode::InvalidRequest,
                        format!("cannot overwrite directory '{path}' with a file"),
                    ));
                }
                if meta.file_type().is_symlink() {
                    fs::remove_file(&target).map_err(|err| {
                        (
                            ProtoErrorCode::Internal,
                            format!("failed unlinking symlink '{path}': {err}"),
                        )
                    })?;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err((
                    ProtoErrorCode::Internal,
                    format!("failed inspecting '{path}': {err}"),
                ));
            }
        }
        fs::write(&target, &data).map_err(|err| {
            (
                ProtoErrorCode::Internal,
                format!("failed writing '{path}': {err}"),
            )
        })?;
        Ok(data.len())
    })
    .await
    {
        Ok(Ok(bytes_written)) => AgentResponse::FsWriteOk { bytes_written },
        Ok(Err((code, message))) => AgentResponse::Error { code, message },
        Err(err) => AgentResponse::Error {
            code: ProtoErrorCode::Internal,
            message: format!("fs_write task failed: {err}"),
        },
    }
}

async fn handle_fs_list(fs_root: Option<PathBuf>, path: String) -> AgentResponse {
    match tokio::task::spawn_blocking(move || -> Result<Vec<FsEntry>, (ProtoErrorCode, String)> {
        let (_, target) = resolve_agent_path(fs_root.as_deref(), &path)?;
        let meta = fs::symlink_metadata(&target).map_err(|err| {
            let code = if err.kind() == std::io::ErrorKind::NotFound {
                ProtoErrorCode::NotFound
            } else {
                ProtoErrorCode::Internal
            };
            (code, format!("failed inspecting '{path}': {err}"))
        })?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err((
                ProtoErrorCode::InvalidRequest,
                format!("'{path}' is not a directory"),
            ));
        }
        let mut entries = Vec::new();
        for entry_res in fs::read_dir(&target).map_err(|err| {
            (
                ProtoErrorCode::Internal,
                format!("failed listing '{path}': {err}"),
            )
        })? {
            if entries.len() >= MAX_FS_LIST_ENTRIES {
                return Err((
                    ProtoErrorCode::InvalidRequest,
                    format!(
                        "directory '{path}' exceeds maximum listable entries ({MAX_FS_LIST_ENTRIES})"
                    ),
                ));
            }
            let entry = entry_res.map_err(|err| {
                (
                    ProtoErrorCode::Internal,
                    format!("failed reading dir entry: {err}"),
                )
            })?;
            let meta = fs::symlink_metadata(entry.path()).map_err(|err| {
                (
                    ProtoErrorCode::Internal,
                    format!("failed inspecting dir entry: {err}"),
                )
            })?;
            let kind = if meta.file_type().is_dir() {
                FsEntryKind::Directory
            } else if meta.file_type().is_symlink() {
                FsEntryKind::Symlink
            } else {
                FsEntryKind::File
            };
            entries.push(FsEntry {
                name: entry.file_name().to_string_lossy().into_owned(),
                kind,
                size_bytes: if kind == FsEntryKind::File {
                    meta.len()
                } else {
                    0
                },
            });
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    })
    .await
    {
        Ok(Ok(entries)) => AgentResponse::FsListOk { entries },
        Ok(Err((code, message))) => AgentResponse::Error { code, message },
        Err(err) => AgentResponse::Error {
            code: ProtoErrorCode::Internal,
            message: format!("fs_list task failed: {err}"),
        },
    }
}

async fn handle_fs_stat(fs_root: Option<PathBuf>, path: String) -> AgentResponse {
    match tokio::task::spawn_blocking(move || -> Result<FsStat, (ProtoErrorCode, String)> {
        let (_, target) = resolve_agent_path(fs_root.as_deref(), &path)?;
        let meta = fs::symlink_metadata(&target).map_err(|err| {
            let code = if err.kind() == std::io::ErrorKind::NotFound {
                ProtoErrorCode::NotFound
            } else {
                ProtoErrorCode::Internal
            };
            (code, format!("failed stating '{path}': {err}"))
        })?;
        let kind = if meta.file_type().is_dir() {
            FsEntryKind::Directory
        } else if meta.file_type().is_symlink() {
            FsEntryKind::Symlink
        } else {
            FsEntryKind::File
        };
        Ok(FsStat {
            kind,
            size_bytes: if kind == FsEntryKind::File {
                meta.len()
            } else {
                0
            },
        })
    })
    .await
    {
        Ok(Ok(stat)) => AgentResponse::FsStatOk(stat),
        Ok(Err((code, message))) => AgentResponse::Error { code, message },
        Err(err) => AgentResponse::Error {
            code: ProtoErrorCode::Internal,
            message: format!("fs_stat task failed: {err}"),
        },
    }
}

async fn run_sync_fs() -> Result<(), String> {
    let join_res = tokio::task::spawn_blocking(|| {
        let bin = ["/bin/sync", "/usr/bin/sync"]
            .into_iter()
            .find(|candidate| Path::new(candidate).exists())
            .unwrap_or("sync");
        let mut child = std::process::Command::new(bin)
            .spawn()
            .map_err(|err| format!("failed to run '{bin}': {err}"))?;
        let _pid_guard = crate::init::OwnedPidGuard::track(child.id());
        let status = child
            .wait()
            .map_err(|err| format!("failed waiting for '{bin}': {err}"))?;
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

async fn handle_exec<W>(
    writer: &mut W,
    req: ExecRequest,
    default_cwd: Option<&Path>,
) -> Result<(), ProtoError>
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
    } else if let Some(default_dir) = default_cwd {
        if default_dir.is_dir() {
            cmd.current_dir(default_dir);
        }
    }
    if std::env::var_os("PATH").is_none() && !req.env.contains_key("PATH") {
        cmd.env("PATH", crate::init::DEFAULT_GUEST_PATH);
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
    let _pid_guard = child.id().map(crate::init::OwnedPidGuard::track);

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

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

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

    /// Whether `pid` is still a live process, via `kill -0` so the test needs no `unsafe`.
    fn process_is_alive(pid: &str) -> bool {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[tokio::test]
    async fn background_process_with_redirected_stdio_outlives_exec_completion()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let state = Arc::new(AgentState::new());
        let server_task = tokio::spawn(serve_stream(server, state));
        handshake(&mut client).await?;

        // The documented pattern: detach stdio so the exec's pipes close when the shell exits.
        let mut req = ExecRequest::new(vec![
            "/bin/sh".into(),
            "-c".into(),
            "nohup sleep 60 >> /dev/null 2>&1 < /dev/null & echo $!".into(),
        ]);
        req.timeout_ms = Some(10_000);
        write_frame(&mut client, &AgentRequest::Exec(req)).await?;

        let mut stdout = Vec::new();
        let started = std::time::Instant::now();
        let done = loop {
            match read_frame::<_, AgentResponse>(&mut client).await? {
                Some(AgentResponse::ExecStream(chunk)) => {
                    if matches!(chunk.stream, OutputStream::Stdout) {
                        stdout.extend_from_slice(&chunk.data);
                    }
                }
                Some(AgentResponse::ExecDone(res)) => break res,
                other => return Err(format!("unexpected frame: {other:?}").into()),
            }
        };
        let pid = String::from_utf8(stdout)?.trim().to_string();

        // Exec returned promptly (it did not wait for the sleeper) and succeeded...
        assert_eq!(done.exit_code, 0);
        assert!(!done.timed_out);
        assert!(started.elapsed() < Duration::from_secs(5));
        // ...and the background process is still running after exec completion and teardown.
        assert!(
            process_is_alive(&pid),
            "background pid {pid} must survive exec"
        );

        let _ = std::process::Command::new("kill").arg(&pid).status();
        write_frame(&mut client, &AgentRequest::Shutdown).await?;
        let _ = read_frame::<_, AgentResponse>(&mut client).await?;
        let _ = server_task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn fs_rpcs_read_write_list_stat_and_reject_traversal()
    -> Result<(), Box<dyn std::error::Error>> {
        let root =
            TempDir(std::env::temp_dir().join(format!("fleet-agent-fs-{}", std::process::id())));
        fs::create_dir_all(&root.0)?;

        let (mut client, server) = tokio::io::duplex(16 * 1024);
        let state = Arc::new(AgentState::with_fs_root(&root.0));
        let server_task = tokio::spawn(serve_stream(server, state));

        handshake(&mut client).await?;

        write_frame(
            &mut client,
            &AgentRequest::FsWrite {
                path: "src/app.txt".into(),
                data: b"hello-agent".to_vec(),
            },
        )
        .await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::FsWriteOk { bytes_written: 11 })
        ));

        write_frame(
            &mut client,
            &AgentRequest::FsRead {
                path: "src/app.txt".into(),
            },
        )
        .await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::FsReadOk { data }) if data == b"hello-agent"
        ));

        write_frame(
            &mut client,
            &AgentRequest::FsStat {
                path: "src/app.txt".into(),
            },
        )
        .await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::FsStatOk(FsStat {
                kind: FsEntryKind::File,
                size_bytes: 11
            }))
        ));

        write_frame(&mut client, &AgentRequest::FsList { path: "src".into() }).await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::FsListOk { entries }) if entries.len() == 1 && entries[0].name == "app.txt"
        ));

        // Path traversal and writing directly onto fs_root (".") must be rejected cleanly.
        write_frame(
            &mut client,
            &AgentRequest::FsRead {
                path: "../etc/passwd".into(),
            },
        )
        .await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::Error {
                code: ProtoErrorCode::InvalidRequest,
                ..
            })
        ));

        write_frame(
            &mut client,
            &AgentRequest::FsWrite {
                path: ".".into(),
                data: b"x".to_vec(),
            },
        )
        .await?;
        assert!(matches!(
            read_frame::<_, AgentResponse>(&mut client).await?,
            Some(AgentResponse::Error {
                code: ProtoErrorCode::InvalidRequest,
                ..
            })
        ));

        drop(client);
        let _ = server_task.await?;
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
