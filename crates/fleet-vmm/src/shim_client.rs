use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::{
    BackendAbiVersion, CoreError, ExecChunkSink, ExecOutcome, MemorySnapshotRef, PtyOutputEvent,
    PtyReader, PtySession, PtyWriter, SandboxConfig, VmCapabilities, VmDriver, VmHandle,
};
use fleet_proto::codec::{FrameReader, read_frame, write_frame};
use fleet_proto::{
    ExecRequest, ExecResult, MAX_PTY_CHUNK_BYTES, MAX_PTY_DIMENSION, OutputStream, PtyOpenRequest,
    SandboxId, ShimRequest, ShimResponse,
};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, timeout};
use tracing::debug;

use crate::registration::{LockState, SHIM_EXIT_SANDBOX_LOCKED, ShimRegistration, probe};

const SHIM_READY_TIMEOUT: Duration = Duration::from_secs(5);
const LIBKRUN_SHIM_READY_TIMEOUT: Duration = Duration::from_secs(20);
const SHIM_STOP_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const SHIM_MEMORY_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(60);
const GUEST_PROXY_URL: &str = "http://127.0.0.1:18080";
const GUEST_CA_CERT_PATH: &str = "/etc/fleet/ca.pem";
const SHIM_RPC_TIMEOUT: Duration = Duration::from_secs(5);

fn next_shim_poll_delay(attempt: u32) -> Duration {
    match attempt {
        0..=14 => Duration::from_millis(2),
        15..=39 => Duration::from_millis(5),
        _ => Duration::from_millis(15),
    }
}
const EXEC_RPC_GRACE: Duration = Duration::from_secs(5);
const DEFAULT_EXEC_RPC_TIMEOUT: Duration = Duration::from_secs(65);
const MAX_EXEC_RPC_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum buffered stdout or stderr bytes returned by a single `ShimClient::exec` call (16 MiB).
pub const MAX_EXEC_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum safe Unix domain socket path length across macOS (`sun_path` = 104 bytes) and Linux.
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShimStatusInfo {
    pub sandbox_id: SandboxId,
    pub pid: u32,
    pub driver: String,
    pub protocol_version: u16,
}

/// Client for communicating with a running `fleet-shim` over its Unix control socket.
#[derive(Debug, Clone)]
pub struct ShimClient {
    socket_path: PathBuf,
}

impl ShimClient {
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    pub async fn status(&self) -> Result<ShimStatusInfo, CoreError> {
        timeout(SHIM_RPC_TIMEOUT, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::Status).await?;
            match read_frame::<_, ShimResponse>(&mut stream).await? {
                Some(ShimResponse::Status {
                    sandbox_id,
                    pid,
                    driver,
                    protocol_version,
                }) => Ok(ShimStatusInfo {
                    sandbox_id,
                    pid,
                    driver,
                    protocol_version,
                }),
                Some(ShimResponse::Error { message, .. }) => Err(CoreError::Driver(message)),
                other => Err(CoreError::Driver(format!(
                    "unexpected shim status response: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out querying shim status".into()))?
    }

    pub async fn exec(&self, req: &ExecRequest) -> Result<ExecOutcome, CoreError> {
        let rpc_budget = match req.timeout_ms {
            Some(ms) => Duration::from_millis(ms.min(MAX_EXEC_RPC_TIMEOUT_MS))
                .saturating_add(EXEC_RPC_GRACE),
            None => DEFAULT_EXEC_RPC_TIMEOUT,
        };

        timeout(rpc_budget, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::Exec(req.clone())).await?;

            let mut stdout = Vec::new();
            let mut stderr = Vec::new();

            loop {
                match read_frame::<_, ShimResponse>(&mut stream).await? {
                    Some(ShimResponse::ExecStream(chunk)) => {
                        let target = match chunk.stream {
                            OutputStream::Stdout => &mut stdout,
                            OutputStream::Stderr => &mut stderr,
                        };
                        if target.len().saturating_add(chunk.data.len()) > MAX_EXEC_OUTPUT_BYTES {
                            return Err(CoreError::Driver(format!(
                                "exec output exceeded maximum buffer limit ({MAX_EXEC_OUTPUT_BYTES} bytes)"
                            )));
                        }
                        target.extend_from_slice(&chunk.data);
                    }
                    Some(ShimResponse::ExecDone(result)) => {
                        return Ok(ExecOutcome {
                            exit_code: result.exit_code,
                            stdout,
                            stderr,
                            duration_ms: result.duration_ms,
                            timed_out: result.timed_out,
                        });
                    }
                    Some(ShimResponse::Error { message, .. }) => {
                        return Err(CoreError::Driver(message));
                    }
                    None => {
                        return Err(CoreError::Driver(
                            "shim closed connection before completing exec".into(),
                        ));
                    }
                    other => {
                        return Err(CoreError::Driver(format!(
                            "unexpected shim exec response: {other:?}"
                        )));
                    }
                }
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out waiting for shim exec response".into()))?
    }

    pub async fn exec_stream(
        &self,
        req: &ExecRequest,
        on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError> {
        let rpc_budget = match req.timeout_ms {
            Some(ms) => Duration::from_millis(ms.min(MAX_EXEC_RPC_TIMEOUT_MS))
                .saturating_add(EXEC_RPC_GRACE),
            None => DEFAULT_EXEC_RPC_TIMEOUT,
        };

        timeout(rpc_budget, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::Exec(req.clone())).await?;

            loop {
                match read_frame::<_, ShimResponse>(&mut stream).await? {
                    Some(ShimResponse::ExecStream(chunk)) => {
                        on_chunk(chunk);
                    }
                    Some(ShimResponse::ExecDone(result)) => return Ok(result),
                    Some(ShimResponse::Error { message, .. }) => {
                        return Err(CoreError::Driver(message));
                    }
                    None => {
                        return Err(CoreError::Driver(
                            "shim closed connection before completing exec".into(),
                        ));
                    }
                    other => {
                        return Err(CoreError::Driver(format!(
                            "unexpected shim exec response: {other:?}"
                        )));
                    }
                }
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out waiting for shim exec_stream response".into()))?
    }

    pub async fn open_pty(&self, req: &PtyOpenRequest) -> Result<PtySession, CoreError> {
        let stream = timeout(SHIM_RPC_TIMEOUT, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::PtyOpen(req.clone().normalized())).await?;
            match read_frame::<_, ShimResponse>(&mut stream).await? {
                Some(ShimResponse::PtyOpened) => Ok(stream),
                Some(ShimResponse::Error { message, .. }) => Err(CoreError::Driver(message)),
                None => Err(CoreError::Driver(
                    "shim closed connection before opening PTY".into(),
                )),
                other => Err(CoreError::Driver(format!(
                    "unexpected shim pty_open response: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out opening shim PTY session".into()))??;

        let (reader, writer) = stream.into_split();
        Ok(PtySession {
            writer: Arc::new(ShimPtyWriter {
                writer: Mutex::new(writer),
            }),
            reader: Box::new(ShimPtyReader {
                reader: FrameReader::new(reader),
            }),
        })
    }

    pub async fn sync_fs(&self) -> Result<(), CoreError> {
        timeout(SHIM_RPC_TIMEOUT, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::SyncFs).await?;
            match read_frame::<_, ShimResponse>(&mut stream).await? {
                Some(ShimResponse::SyncFsOk) => Ok(()),
                Some(ShimResponse::Error { message, .. }) => Err(CoreError::Driver(message)),
                other => Err(CoreError::Driver(format!(
                    "unexpected shim sync_fs response: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out waiting for shim sync_fs".into()))?
    }

    pub async fn snapshot_memory(
        &self,
        state_path: &str,
        mem_path: &str,
        disk_path: Option<&str>,
    ) -> Result<MemorySnapshotRef, CoreError> {
        timeout(SHIM_MEMORY_SNAPSHOT_TIMEOUT, async {
            let mut stream = self.connect().await?;
            write_frame(
                &mut stream,
                &ShimRequest::MemorySnapshot {
                    state_path: state_path.to_string(),
                    mem_path: mem_path.to_string(),
                    disk_path: disk_path.map(ToString::to_string),
                },
            )
            .await?;
            match read_frame::<_, ShimResponse>(&mut stream).await? {
                Some(ShimResponse::MemorySnapshotOk {
                    state_bytes,
                    mem_bytes,
                }) => Ok(MemorySnapshotRef {
                    digest: String::new(),
                    size_bytes: state_bytes.saturating_add(mem_bytes),
                }),
                Some(ShimResponse::Error { message, .. }) => Err(CoreError::Driver(message)),
                other => Err(CoreError::Driver(format!(
                    "unexpected shim memory_snapshot response: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out waiting for shim memory snapshot".into()))?
    }

    pub async fn stop(&self) -> Result<(), CoreError> {
        timeout(SHIM_STOP_RPC_TIMEOUT, async {
            let mut stream = self.connect().await?;
            write_frame(&mut stream, &ShimRequest::Stop).await?;
            match read_frame::<_, ShimResponse>(&mut stream).await? {
                Some(ShimResponse::StopAck) | None => Ok(()),
                Some(ShimResponse::Error { message, .. }) => Err(CoreError::Driver(message)),
                other => Err(CoreError::Driver(format!(
                    "unexpected shim stop response: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| CoreError::Driver("timed out waiting for shim stop".into()))?
    }

    async fn connect(&self) -> Result<UnixStream, CoreError> {
        timeout(SHIM_RPC_TIMEOUT, UnixStream::connect(&self.socket_path))
            .await
            .map_err(|_| {
                CoreError::Driver(format!(
                    "timed out connecting to shim socket '{}'",
                    self.socket_path.display()
                ))
            })?
            .map_err(|err| {
                CoreError::Driver(format!(
                    "failed to connect to shim socket '{}': {err}",
                    self.socket_path.display()
                ))
            })
    }
}

struct ShimPtyWriter {
    writer: Mutex<OwnedWriteHalf>,
}

#[async_trait]
impl PtyWriter for ShimPtyWriter {
    async fn write_input(&self, data: Vec<u8>) -> Result<(), CoreError> {
        let mut guard = self.writer.lock().await;
        for chunk in data.chunks(MAX_PTY_CHUNK_BYTES) {
            write_frame(
                &mut *guard,
                &ShimRequest::PtyInput {
                    data: chunk.to_vec(),
                },
            )
            .await
            .map_err(|err| CoreError::Driver(format!("failed writing PTY input: {err}")))?;
        }
        Ok(())
    }

    async fn resize(&self, cols: u16, rows: u16) -> Result<(), CoreError> {
        let mut guard = self.writer.lock().await;
        write_frame(
            &mut *guard,
            &ShimRequest::PtyResize {
                cols: cols.clamp(1, MAX_PTY_DIMENSION),
                rows: rows.clamp(1, MAX_PTY_DIMENSION),
            },
        )
        .await
        .map_err(|err| CoreError::Driver(format!("failed sending PTY resize: {err}")))
    }

    async fn close(&self) -> Result<(), CoreError> {
        let mut guard = self.writer.lock().await;
        let _ = write_frame(&mut *guard, &ShimRequest::PtyClose).await;
        let _ = guard.shutdown().await;
        Ok(())
    }
}

struct ShimPtyReader {
    reader: FrameReader<OwnedReadHalf>,
}

#[async_trait]
impl PtyReader for ShimPtyReader {
    async fn next_event(&mut self) -> Result<Option<PtyOutputEvent>, CoreError> {
        match self.reader.read_frame::<ShimResponse>().await {
            Ok(Some(ShimResponse::PtyOutput { data })) => Ok(Some(PtyOutputEvent::Data(data))),
            Ok(Some(ShimResponse::PtyExit { exit_code })) => {
                Ok(Some(PtyOutputEvent::Exit { exit_code }))
            }
            Ok(Some(ShimResponse::Error { message, .. })) => Err(CoreError::Driver(message)),
            Ok(None) => Ok(None),
            Ok(other) => Err(CoreError::Driver(format!(
                "unexpected shim PTY response frame: {other:?}"
            ))),
            Err(err) => Err(CoreError::Driver(format!("PTY stream read error: {err}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ShimDriverConfig {
    pub shim_binary: PathBuf,
    pub run_dir: PathBuf,
    pub backend: String,
    /// Optional static Linux `fleet-agent` binary staged into `<rootfs>/sbin/fleet-agent` for `libkrun`.
    pub agent_binary: Option<PathBuf>,
    /// Optional Firecracker VMM executable path (`--driver firecracker`, defaults to `firecracker`).
    pub firecracker_binary: Option<PathBuf>,
    /// Uncompressed Linux kernel (`vmlinux`) for `--driver firecracker`.
    pub firecracker_kernel: Option<PathBuf>,
    /// Optional initrd image for `--driver firecracker`.
    pub firecracker_initrd: Option<PathBuf>,
    /// Optional ext4 rootfs image override for `--driver firecracker` (when rootfs_path is a directory).
    pub firecracker_rootfs_image: Option<PathBuf>,
}

impl ShimDriverConfig {
    #[must_use]
    pub fn new(
        shim_binary: impl Into<PathBuf>,
        run_dir: impl Into<PathBuf>,
        backend: impl Into<String>,
    ) -> Self {
        Self {
            shim_binary: shim_binary.into(),
            run_dir: run_dir.into(),
            backend: backend.into(),
            agent_binary: None,
            firecracker_binary: None,
            firecracker_kernel: None,
            firecracker_initrd: None,
            firecracker_rootfs_image: None,
        }
    }

    #[must_use]
    pub fn with_agent_binary(mut self, agent_binary: impl Into<PathBuf>) -> Self {
        self.agent_binary = Some(agent_binary.into());
        self
    }

    #[must_use]
    pub fn with_firecracker(
        mut self,
        firecracker_binary: Option<PathBuf>,
        kernel: Option<PathBuf>,
        initrd: Option<PathBuf>,
        rootfs_image: Option<PathBuf>,
    ) -> Self {
        self.firecracker_binary = firecracker_binary;
        self.firecracker_kernel = kernel;
        self.firecracker_initrd = initrd;
        self.firecracker_rootfs_image = rootfs_image;
        self
    }
}

/// `VmDriver` that spawns one isolated `fleet-shim` OS process per sandbox (ADR 0002).
pub struct ShimVmDriver {
    config: ShimDriverConfig,
}

impl ShimVmDriver {
    #[must_use]
    pub fn new(config: ShimDriverConfig) -> Self {
        Self { config }
    }

    fn socket_path(&self, sandbox_id: &SandboxId) -> Result<PathBuf, CoreError> {
        let raw = sandbox_id.as_str();
        let file_name = if raw.len() <= 24 {
            format!("{raw}.sock")
        } else {
            let hash = fnv1a_64(raw.as_bytes());
            format!("{}-{hash:016x}.sock", &raw[..8])
        };
        let path = self.config.run_dir.join(file_name);
        if path.as_os_str().len() > MAX_UNIX_SOCKET_PATH_BYTES {
            return Err(CoreError::Driver(format!(
                "shim socket path '{}' exceeds {MAX_UNIX_SOCKET_PATH_BYTES}-byte Unix socket limit; configure a shorter --run-dir",
                path.display()
            )));
        }
        Ok(path)
    }
}

/// Locates the static Linux `fleet-agent` binary strictly from an explicit path or locations
/// anchored to `std::env::current_exe()` (never the untrusted process current working directory).
#[must_use]
pub fn resolve_agent_binary(explicit: Option<PathBuf>) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path);
    }
    let current = std::env::current_exe().ok()?;
    let exe_dir = current.parent()?;
    resolve_agent_binary_near_exe_dir(exe_dir)
}

fn resolve_agent_binary_near_exe_dir(exe_dir: &Path) -> Option<PathBuf> {
    #[cfg(target_arch = "aarch64")]
    const CANDIDATES: &[&str] = &[
        "fleet-agent-linux-arm64",
        "fleet-agent-linux-aarch64",
        "fleet-agent-linux",
    ];
    #[cfg(target_arch = "x86_64")]
    const CANDIDATES: &[&str] = &["fleet-agent-linux-x86_64", "fleet-agent-linux"];
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    const CANDIDATES: &[&str] = &["fleet-agent-linux"];

    for candidate in CANDIDATES {
        let path = exe_dir.join(candidate);
        if path.is_file() {
            return Some(path);
        }
    }
    // Dev build layout: `<repo>/target/{debug,release}/fleet` -> `<repo>/target/guest/fleet-agent`.
    if let Some(target_dir) = exe_dir.parent() {
        let dev_guest = target_dir.join("guest").join("fleet-agent");
        if dev_guest.is_file() {
            return Some(dev_guest);
        }
    }
    None
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Safely stages a host file (such as static Linux `fleet-agent` or ephemeral CA PEM)
/// into a sandbox's isolated CoW `rootfs_dir` without following any guest-controlled symlink.
async fn stage_guest_file_safely(
    rootfs_dir: &Path,
    rel_dest: &str,
    src_host_file: &Path,
    mode: u32,
) -> Result<(), CoreError> {
    let rootfs = rootfs_dir.to_path_buf();
    let rel = rel_dest.to_string();
    let src = src_host_file.to_path_buf();

    tokio::task::spawn_blocking(move || -> Result<(), CoreError> {
        if !src.is_file() {
            return Err(CoreError::Driver(format!(
                "guest staging source '{}' does not exist or is not a regular file",
                src.display()
            )));
        }
        let canonical_root = std::fs::canonicalize(&rootfs).map_err(|err| {
            CoreError::Driver(format!(
                "failed canonicalizing guest rootfs '{}': {err}",
                rootfs.display()
            ))
        })?;
        let mut current = canonical_root.clone();
        let mut parts: Vec<std::ffi::OsString> = Vec::new();
        for comp in Path::new(&rel).components() {
            match comp {
                std::path::Component::Normal(p) => parts.push(p.to_os_string()),
                _ => {
                    return Err(CoreError::Driver(format!(
                        "invalid guest staging relative path '{rel}'"
                    )));
                }
            }
        }
        if parts.is_empty() {
            return Err(CoreError::Driver("empty guest staging path".into()));
        }
        for dir_part in &parts[..parts.len() - 1] {
            current.push(dir_part);
            match std::fs::symlink_metadata(&current) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        // Replace guest symlink (e.g. Alpine `/sbin -> usr/sbin` is a real dir,
                        // whereas Ubuntu `/sbin -> usr/sbin` may be a relative symlink inside rootfs).
                        // Resolve strictly within `canonical_root`!
                        let resolved = std::fs::canonicalize(&current).map_err(|err| {
                            CoreError::Driver(format!(
                                "failed resolving guest staging directory '{}': {err}",
                                current.display()
                            ))
                        })?;
                        if !resolved.starts_with(&canonical_root) || !resolved.is_dir() {
                            return Err(CoreError::Driver(format!(
                                "guest staging path '{}' escapes rootfs via symlink",
                                current.display()
                            )));
                        }
                        current = resolved;
                    } else if !meta.is_dir() {
                        return Err(CoreError::Driver(format!(
                            "guest staging ancestor '{}' is not a directory",
                            current.display()
                        )));
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    std::fs::create_dir(&current).map_err(|e| {
                        CoreError::Driver(format!(
                            "failed creating guest dir '{}': {e}",
                            current.display()
                        ))
                    })?;
                }
                Err(err) => {
                    return Err(CoreError::Driver(format!(
                        "failed inspecting guest dir '{}': {err}",
                        current.display()
                    )));
                }
            }
        }

        let target = current.join(&parts[parts.len() - 1]);
        if let Ok(meta) = std::fs::symlink_metadata(&target) {
            if meta.file_type().is_symlink() || meta.is_file() {
                std::fs::remove_file(&target).map_err(|err| {
                    CoreError::Driver(format!(
                        "failed removing existing guest file '{}': {err}",
                        target.display()
                    ))
                })?;
            } else {
                return Err(CoreError::Driver(format!(
                    "guest staging target '{}' is not a regular file",
                    target.display()
                )));
            }
        }

        std::fs::copy(&src, &target).map_err(|err| {
            CoreError::Driver(format!(
                "failed copying '{}' into guest rootfs '{}': {err}",
                src.display(),
                target.display()
            ))
        })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&target, std::fs::Permissions::from_mode(mode)).map_err(
                |err| {
                    CoreError::Driver(format!(
                        "failed setting mode {mode:o} on '{}': {err}",
                        target.display()
                    ))
                },
            )?;
        }
        #[cfg(not(unix))]
        let _ = mode;

        Ok(())
    })
    .await
    .map_err(|err| CoreError::Driver(format!("guest staging task failed: {err}")))?
}

const MAX_DRAINED_STDERR_BYTES: usize = 4096;

async fn drain_bounded_stderr(
    mut stderr: tokio::process::ChildStderr,
    buf: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
) {
    use tokio::io::AsyncReadExt;
    let mut chunk = [0u8; 512];
    loop {
        match stderr.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Ok(mut guard) = buf.lock() {
                    guard.extend_from_slice(&chunk[..n]);
                    if guard.len() > MAX_DRAINED_STDERR_BYTES {
                        let excess = guard.len() - MAX_DRAINED_STDERR_BYTES;
                        guard.drain(..excess);
                    }
                }
            }
        }
    }
}

fn format_drained_stderr(buf: &std::sync::Arc<std::sync::Mutex<Vec<u8>>>) -> String {
    let Ok(guard) = buf.lock() else {
        return String::new();
    };
    let text = String::from_utf8_lossy(&guard).trim().to_string();
    if text.is_empty() {
        String::new()
    } else {
        format!(": {text}")
    }
}

/// Gracefully signals the shim's process group (`SIGTERM`), then escalates to `SIGKILL`
/// on the entire process group so `--enter-krun` children can never be orphaned.
async fn terminate_shim_tree(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    {
        if let Some(pid) = child.id() {
            if let Ok(pgid) = i32::try_from(pid) {
                unix_kill_process_group(pgid, 15); // SIGTERM
            }
        }
        if timeout(Duration::from_secs(1), child.wait()).await.is_ok() {
            return;
        }
        if let Some(pid) = child.id() {
            if let Ok(pgid) = i32::try_from(pid) {
                unix_kill_process_group(pgid, 9); // SIGKILL
            }
        }
    }
    let _ = child.kill().await;
    let _ = timeout(Duration::from_secs(1), child.wait()).await;
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn unix_kill_process_group(pgid: i32, sig: i32) {
    unsafe extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    if pgid > 0 {
        // SAFETY: Sending SIGTERM/SIGKILL to `-pgid` targets only the child process group
        // created via `Command::process_group(0)`.
        let _ = unsafe { kill(-pgid, sig) };
    }
}

async fn ensure_private_run_dir(dir: &Path) -> Result<(), CoreError> {
    match tokio::fs::symlink_metadata(dir).await {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CoreError::Driver(format!(
                    "shim run_dir '{}' must be a real directory, not a symlink or file",
                    dir.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(dir).await.map_err(|create_err| {
                CoreError::Driver(format!(
                    "failed to create shim run_dir '{}': {create_err}",
                    dir.display()
                ))
            })?;
        }
        Err(err) => {
            return Err(CoreError::Driver(format!(
                "failed to inspect shim run_dir '{}': {err}",
                dir.display()
            )));
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|err| {
                CoreError::Driver(format!(
                    "failed to set 0700 permissions on shim run_dir '{}': {err}",
                    dir.display()
                ))
            })?;
    }

    Ok(())
}

#[async_trait]
impl VmDriver for ShimVmDriver {
    fn name(&self) -> &'static str {
        "shim"
    }

    fn capabilities(&self) -> VmCapabilities {
        VmCapabilities {
            disk_snapshot: true,
            live_memory_snapshot: self.config.backend == "firecracker",
            warm_pool: false,
        }
    }

    fn backend_abi(&self) -> BackendAbiVersion {
        let abi = if self.config.backend == "firecracker" {
            crate::firecracker::FIRECRACKER_ABI_VERSION.to_string()
        } else {
            format!("proto-v{}", fleet_proto::PROTOCOL_VERSION)
        };
        BackendAbiVersion {
            driver: format!("shim:{}", self.config.backend),
            abi,
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
        ensure_private_run_dir(&self.config.run_dir).await?;
        let socket_path = self.socket_path(&config.id)?;
        let sandbox_dir = config
            .launch_spec
            .as_ref()
            .and_then(|spec| spec.sandbox_dir.clone());

        // With a sandbox directory the shim removes a stale socket itself, after it has taken
        // the directory's lock: the socket may belong to a VM that is still running (ADR 0014).
        if sandbox_dir.is_none() {
            match tokio::fs::remove_file(&socket_path).await {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(CoreError::Driver(format!(
                        "failed to remove stale shim socket '{}': {err}",
                        socket_path.display()
                    )));
                }
            }
        }

        let mut guest_env = config.env.clone();
        let is_libkrun = self.config.backend == "libkrun";
        let is_firecracker = self.config.backend == "firecracker";

        let mut cmd = Command::new(&self.config.shim_binary);
        // Strip inherited host environment so raw host secrets NEVER leak into `fleet-shim`
        // (`/proc/<pid>/environ`). Forward only minimal operational variables.
        cmd.env_clear();
        for key in [
            "PATH",
            "RUST_LOG",
            "TMPDIR",
            "HOME",
            "DYLD_LIBRARY_PATH",
            "LD_LIBRARY_PATH",
            "FLEET_VM_CONSOLE",
        ] {
            if config.secrets.iter().any(|s| s.env_var == key) {
                continue;
            }
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }
        cmd.arg("--sandbox-id")
            .arg(config.id.as_str())
            .arg("--socket")
            .arg(&socket_path)
            .arg("--driver")
            .arg(&self.config.backend)
            .arg("--vcpus")
            .arg(config.limits.vcpus.to_string())
            .arg("--memory-mib")
            .arg(config.limits.memory_mib.to_string())
            .arg("--guest-env-stdin")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(dir) = &sandbox_dir {
            cmd.arg("--sandbox-dir").arg(dir);
        }

        // Isolate `fleet-shim` in its own process group so timeout/error teardown terminates
        // both the supervisor and any `--enter-krun` child without orphaning VMs.
        #[cfg(unix)]
        cmd.process_group(0);

        if is_libkrun {
            let launch = config.launch_spec.as_ref().ok_or_else(|| {
                CoreError::Driver(
                    "libkrun backend requires a prepared rootfs (configure StorageDriver and pull the image first)".into(),
                )
            })?;
            let rootfs_str = launch.rootfs_path.as_deref().ok_or_else(|| {
                CoreError::Driver("libkrun backend requires launch_spec.rootfs_path".into())
            })?;
            let rootfs_dir = PathBuf::from(rootfs_str);
            let agent_bin = self.config.agent_binary.as_ref().ok_or_else(|| {
                CoreError::Driver(
                    "libkrun backend requires a static Linux fleet-agent binary (--agent-bin / FLEET_AGENT_BIN)".into(),
                )
            })?;
            stage_guest_file_safely(&rootfs_dir, "sbin/fleet-agent", agent_bin, 0o755).await?;

            if let Some(ca_host_path) = &launch.ca_cert_path {
                stage_guest_file_safely(
                    &rootfs_dir,
                    "etc/fleet/ca.pem",
                    Path::new(ca_host_path),
                    0o644,
                )
                .await?;
                for var in [
                    "SSL_CERT_FILE",
                    "NODE_EXTRA_CA_CERTS",
                    "CARGO_HTTP_CAINFO",
                    "REQUESTS_CA_BUNDLE",
                    "CURL_CA_BUNDLE",
                ] {
                    guest_env.insert(var.into(), GUEST_CA_CERT_PATH.into());
                }
            }

            if let Some(proxy_addr) = &launch.host_proxy_addr {
                cmd.arg("--proxy-target").arg(proxy_addr);
                for var in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
                    guest_env.insert(var.into(), GUEST_PROXY_URL.into());
                }
            }

            cmd.arg("--rootfs").arg(&rootfs_dir);
            if let Some(ws_path) = &launch.workspace_path {
                cmd.arg("--workspace").arg(ws_path);
                if launch.workspace_read_only {
                    cmd.arg("--workspace-ro");
                }
            }
        } else if is_firecracker {
            let fc_bin = self
                .config
                .firecracker_binary
                .clone()
                .unwrap_or_else(|| PathBuf::from("firecracker"));
            cmd.arg("--firecracker-bin").arg(&fc_bin);

            if let Some(launch) = &config.launch_spec {
                if let Some(ca_host_path) = &launch.ca_cert_path {
                    cmd.arg("--ca-cert").arg(ca_host_path);
                    for var in [
                        "SSL_CERT_FILE",
                        "NODE_EXTRA_CA_CERTS",
                        "CARGO_HTTP_CAINFO",
                        "REQUESTS_CA_BUNDLE",
                        "CURL_CA_BUNDLE",
                    ] {
                        guest_env.insert(var.into(), GUEST_CA_CERT_PATH.into());
                    }
                }
                if let Some(proxy_addr) = &launch.host_proxy_addr {
                    cmd.arg("--proxy-target").arg(proxy_addr);
                    for var in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
                        guest_env.insert(var.into(), GUEST_PROXY_URL.into());
                    }
                }
                if let Some(restore) = &launch.restore_memory {
                    cmd.arg("--restore-state")
                        .arg(&restore.state_path)
                        .arg("--restore-mem")
                        .arg(&restore.mem_path);
                    if let Some(restore_disk) = &restore.rootfs_image_path {
                        cmd.arg("--restore-rootfs").arg(restore_disk);
                    }
                } else {
                    let kernel = self.config.firecracker_kernel.as_ref().ok_or_else(|| {
                        CoreError::Driver(
                            "firecracker backend requires --kernel / FLEET_FIRECRACKER_KERNEL for cold boot".into(),
                        )
                    })?;
                    cmd.arg("--kernel").arg(kernel);
                    if let Some(initrd) = &self.config.firecracker_initrd {
                        cmd.arg("--initrd").arg(initrd);
                    }
                    let rootfs_img = self
                        .config
                        .firecracker_rootfs_image
                        .clone()
                        .or_else(|| launch.rootfs_path.as_ref().map(PathBuf::from))
                        .ok_or_else(|| {
                            CoreError::Driver(
                                "firecracker backend requires an ext4 rootfs image (--firecracker-rootfs / launch_spec.rootfs_path)".into(),
                            )
                        })?;
                    cmd.arg("--rootfs").arg(&rootfs_img);
                    if let Some(disk) = &launch.persistent_disk_path {
                        cmd.arg("--persistent-rootfs").arg(disk);
                    }
                }
            } else {
                let kernel = self.config.firecracker_kernel.as_ref().ok_or_else(|| {
                    CoreError::Driver(
                        "firecracker backend requires --kernel / FLEET_FIRECRACKER_KERNEL".into(),
                    )
                })?;
                let rootfs_img = self.config.firecracker_rootfs_image.as_ref().ok_or_else(|| {
                    CoreError::Driver(
                        "firecracker backend requires --firecracker-rootfs / FLEET_FIRECRACKER_ROOTFS".into(),
                    )
                })?;
                cmd.arg("--kernel")
                    .arg(kernel)
                    .arg("--rootfs")
                    .arg(rootfs_img);
                if let Some(initrd) = &self.config.firecracker_initrd {
                    cmd.arg("--initrd").arg(initrd);
                }
            }
        }

        let mut child = cmd.spawn().map_err(|err| {
            CoreError::Driver(format!(
                "failed to spawn fleet-shim '{}': {err}",
                self.config.shim_binary.display()
            ))
        })?;
        // Drain shim stderr continuously into a bounded 4 KiB buffer so pipe writes never block.
        let stderr_buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        if let Some(stderr) = child.stderr.take() {
            let buf_clone = std::sync::Arc::clone(&stderr_buf);
            tokio::spawn(drain_bounded_stderr(stderr, buf_clone));
        }

        if let Some(mut stdin) = child.stdin.take() {
            use tokio::io::AsyncWriteExt;
            let env_json = serde_json::to_vec(&guest_env).map_err(|err| {
                CoreError::Driver(format!("failed serializing guest env for shim: {err}"))
            })?;
            if let Err(err) = stdin.write_all(&env_json).await {
                terminate_shim_tree(&mut child).await;
                return Err(CoreError::Driver(format!(
                    "failed piping guest env to fleet-shim: {err}"
                )));
            }
            let _ = stdin.shutdown().await;
        }
        let expected_pid = child.id().ok_or_else(|| {
            CoreError::Driver("spawned fleet-shim process did not report a PID".into())
        })?;

        let client = ShimClient::new(&socket_path);
        let ready_timeout = if is_libkrun || is_firecracker {
            LIBKRUN_SHIM_READY_TIMEOUT
        } else {
            SHIM_READY_TIMEOUT
        };
        let deadline = Instant::now() + ready_timeout;
        let mut attempt: u32 = 0;
        loop {
            if let Some(status) = child.try_wait().map_err(|err| {
                CoreError::Driver(format!("failed checking shim exit status: {err}"))
            })? {
                if status.code() == Some(SHIM_EXIT_SANDBOX_LOCKED) {
                    return Err(CoreError::ConcurrentModification {
                        sandbox_id: config.id.clone(),
                    });
                }
                sleep(Duration::from_millis(20)).await;
                let stderr_msg = format_drained_stderr(&stderr_buf);
                return Err(CoreError::Driver(format!(
                    "fleet-shim exited prematurely with status {status}{stderr_msg}"
                )));
            }

            if let Ok(status) = client.status().await {
                if status.pid == expected_pid && status.sandbox_id == config.id {
                    debug!(sandbox_id = %config.id, pid = expected_pid, "fleet-shim ready");
                    return Ok(VmHandle {
                        sandbox_id: config.id.clone(),
                        driver: format!("shim:{}", status.driver),
                        pid: Some(expected_pid),
                        control_socket: Some(socket_path.to_string_lossy().into_owned()),
                    });
                }
                if sandbox_dir.is_some() {
                    // The socket still belongs to the VM that holds the sandbox directory. Ours
                    // either exits with `SHIM_EXIT_SANDBOX_LOCKED` or, once that VM is gone and
                    // it holds the lock, replaces the socket: keep waiting for one of the two.
                    if Instant::now() >= deadline {
                        terminate_shim_tree(&mut child).await;
                        return Err(CoreError::ConcurrentModification {
                            sandbox_id: config.id.clone(),
                        });
                    }
                    sleep(next_shim_poll_delay(attempt)).await;
                    attempt = attempt.saturating_add(1);
                    continue;
                }
                terminate_shim_tree(&mut child).await;
                return Err(CoreError::Driver(format!(
                    "shim socket '{}' belonged to unexpected process (pid={}, sandbox_id={})",
                    socket_path.display(),
                    status.pid,
                    status.sandbox_id
                )));
            }

            if Instant::now() >= deadline {
                terminate_shim_tree(&mut child).await;
                let stderr_msg = format_drained_stderr(&stderr_buf);
                return Err(CoreError::Driver(format!(
                    "timed out waiting for fleet-shim socket '{}'{stderr_msg}",
                    socket_path.display()
                )));
            }

            sleep(next_shim_poll_delay(attempt)).await;
            attempt = attempt.saturating_add(1);
        }
    }

    async fn exec(&self, handle: &VmHandle, req: &ExecRequest) -> Result<ExecOutcome, CoreError> {
        let client = client_from_handle(handle)?;
        client.exec(req).await
    }

    async fn exec_stream(
        &self,
        handle: &VmHandle,
        req: &ExecRequest,
        on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError> {
        let client = client_from_handle(handle)?;
        client.exec_stream(req, on_chunk).await
    }

    async fn open_pty(
        &self,
        handle: &VmHandle,
        req: &PtyOpenRequest,
    ) -> Result<PtySession, CoreError> {
        let client = client_from_handle(handle)?;
        client.open_pty(req).await
    }

    async fn sync_fs(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let client = client_from_handle(handle)?;
        client.sync_fs().await
    }

    async fn snapshot_memory(
        &self,
        handle: &VmHandle,
        state_path: &str,
        mem_path: &str,
        disk_path: Option<&str>,
    ) -> Result<MemorySnapshotRef, CoreError> {
        if self.config.backend != "firecracker" {
            return Err(CoreError::UnsupportedCapability(
                "live memory-state snapshots require the firecracker VMM backend",
            ));
        }
        let client = client_from_handle(handle)?;
        client
            .snapshot_memory(state_path, mem_path, disk_path)
            .await
    }

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let client = client_from_handle(handle)?;
        if let Err(err) = client.stop().await {
            if client.status().await.is_err() {
                return Ok(());
            }
            return Err(err);
        }
        Ok(())
    }

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError> {
        let client = client_from_handle(handle)?;
        match client.status().await {
            Ok(status) => Ok(status.sandbox_id == handle.sandbox_id
                && handle.pid.is_none_or(|pid| status.pid == pid)),
            Err(_) => Ok(false),
        }
    }

    async fn stop_registered(&self, sandbox_dir: &str) -> Result<(), CoreError> {
        let dir = PathBuf::from(sandbox_dir);
        let started = Instant::now();
        let mut asked = false;
        let mut terminated = false;
        let mut killed = false;
        loop {
            let probe_dir = dir.clone();
            let state = tokio::task::spawn_blocking(move || probe(&probe_dir))
                .await
                .map_err(|err| CoreError::Driver(format!("probe task failed: {err}")))?
                .map_err(|err| {
                    CoreError::Driver(format!(
                        "failed probing sandbox lock in '{}': {err}",
                        dir.display()
                    ))
                })?;
            let LockState::Held(registration) = state else {
                return Ok(());
            };
            let elapsed = started.elapsed();
            if elapsed >= REGISTERED_STOP_TIMEOUT {
                return Err(CoreError::Driver(format!(
                    "VM registered in '{}' did not stop within {}s",
                    dir.display(),
                    REGISTERED_STOP_TIMEOUT.as_secs()
                )));
            }
            // `None` while the shim is still writing its record: look again shortly.
            if let Some(registration) = registration {
                if !asked {
                    asked = true;
                    if let Some(socket) = &registration.control_socket {
                        let _ = ShimClient::new(socket).stop().await;
                    }
                } else if !terminated && elapsed >= REGISTERED_TERM_AFTER {
                    terminated = true;
                    signal_registered_group(&registration, 15); // SIGTERM
                } else if !killed && elapsed >= REGISTERED_KILL_AFTER {
                    killed = true;
                    signal_registered_group(&registration, 9); // SIGKILL
                }
            }
            sleep(Duration::from_millis(25)).await;
        }
    }
}

/// How long `stop_registered` asks, then signals, a registered VM before giving up.
const REGISTERED_TERM_AFTER: Duration = Duration::from_secs(5);
const REGISTERED_KILL_AFTER: Duration = Duration::from_secs(8);
const REGISTERED_STOP_TIMEOUT: Duration = Duration::from_secs(12);

/// Signals a registered shim's process group, which includes its VM child. The pid is valid: it
/// was read while the lock was held, and a process group's id is not reused while any member,
/// and so the lock's holder, is alive.
fn signal_registered_group(registration: &ShimRegistration, sig: i32) {
    #[cfg(unix)]
    if let Ok(pgid) = i32::try_from(registration.pid) {
        if pgid > 1 {
            unix_kill_process_group(pgid, sig);
        }
    }
    #[cfg(not(unix))]
    let _ = (registration, sig);
}

fn client_from_handle(handle: &VmHandle) -> Result<ShimClient, CoreError> {
    let socket = handle.control_socket.as_deref().ok_or_else(|| {
        CoreError::Driver(format!(
            "sandbox '{}' handle is missing a control_socket path",
            handle.sandbox_id
        ))
    })?;
    Ok(ShimClient::new(socket))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_long_sandbox_ids_to_fit_unix_socket_limit() -> Result<(), Box<dyn std::error::Error>>
    {
        let driver = ShimVmDriver::new(ShimDriverConfig::new(
            "/bin/true",
            "/tmp/fleet-1000",
            "mock",
        ));
        let long_id = SandboxId::new("a".repeat(64))?;
        let path = driver.socket_path(&long_id)?;
        assert!(path.as_os_str().len() <= MAX_UNIX_SOCKET_PATH_BYTES);
        Ok(())
    }

    #[tokio::test]
    async fn stage_guest_file_safely_blocks_escaping_symlinks_and_allows_in_rootfs_links()
    -> Result<(), Box<dyn std::error::Error>> {
        let base = std::env::temp_dir().join(format!("fleet-stage-test-{}", std::process::id()));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(base.clone());
        let rootfs = base.join("rootfs");
        let outside = base.join("outside");
        let src_bin = base.join("agent.bin");
        std::fs::create_dir_all(rootfs.join("usr/sbin"))?;
        std::fs::create_dir_all(&outside)?;
        std::fs::write(&src_bin, b"elf-bytes")?;

        // Normal file staging creates intermediate dirs and copies file.
        stage_guest_file_safely(&rootfs, "etc/fleet/ca.pem", &src_bin, 0o644).await?;
        assert_eq!(
            std::fs::read(rootfs.join("etc/fleet/ca.pem"))?,
            b"elf-bytes"
        );

        // Relative in-rootfs symlink (`sbin -> usr/sbin`, common in Debian/Ubuntu) is allowed safely.
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("usr/sbin", rootfs.join("sbin"))?;
            stage_guest_file_safely(&rootfs, "sbin/fleet-agent", &src_bin, 0o755).await?;
            assert_eq!(
                std::fs::read(rootfs.join("usr/sbin/fleet-agent"))?,
                b"elf-bytes"
            );

            // Escaping symlink (`evil -> <outside>`) MUST be rejected!
            std::os::unix::fs::symlink(&outside, rootfs.join("evil"))?;
            assert!(
                stage_guest_file_safely(&rootfs, "evil/escape", &src_bin, 0o644)
                    .await
                    .is_err()
            );
            assert!(!outside.join("escape").exists());

            // Parent traversal (`../escape`) MUST be rejected!
            assert!(
                stage_guest_file_safely(&rootfs, "../escape", &src_bin, 0o644)
                    .await
                    .is_err()
            );

            // Symlink at leaf target must be unlinked (never followed onto host victim).
            let victim = outside.join("victim.txt");
            std::fs::write(&victim, b"untouched")?;
            std::os::unix::fs::symlink(&victim, rootfs.join("etc/fleet/leaf-link"))?;
            stage_guest_file_safely(&rootfs, "etc/fleet/leaf-link", &src_bin, 0o644).await?;
            assert_eq!(std::fs::read(&victim)?, b"untouched");

            // Directory at leaf target must fail cleanly.
            std::fs::create_dir_all(rootfs.join("etc/fleet/adir"))?;
            assert!(
                stage_guest_file_safely(&rootfs, "etc/fleet/adir", &src_bin, 0o644)
                    .await
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn resolve_agent_binary_uses_exe_dir_not_untrusted_cwd()
    -> Result<(), Box<dyn std::error::Error>> {
        let base = std::env::temp_dir().join(format!("fleet-agent-res-{}", std::process::id()));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(base.clone());
        let exe_dir = base.join("target/debug");
        let guest_dir = base.join("target/guest");
        std::fs::create_dir_all(&exe_dir)?;
        std::fs::create_dir_all(&guest_dir)?;
        assert_eq!(resolve_agent_binary_near_exe_dir(&exe_dir), None);

        let guest_bin = guest_dir.join("fleet-agent");
        std::fs::write(&guest_bin, b"elf")?;
        assert_eq!(
            resolve_agent_binary_near_exe_dir(&exe_dir),
            Some(guest_bin.clone())
        );

        // Foreign-arch binaries next to the executable must be ignored in favor of
        // matching-arch (or dev fallback) candidates.
        #[cfg(target_arch = "aarch64")]
        let (foreign_name, native_name) = ("fleet-agent-linux-x86_64", "fleet-agent-linux-arm64");
        #[cfg(target_arch = "x86_64")]
        let (foreign_name, native_name) = ("fleet-agent-linux-arm64", "fleet-agent-linux-x86_64");

        #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
        {
            std::fs::write(exe_dir.join(foreign_name), b"foreign")?;
            assert_eq!(
                resolve_agent_binary_near_exe_dir(&exe_dir),
                Some(guest_bin),
                "foreign-arch agent binary must not be selected"
            );

            let native_bin = exe_dir.join(native_name);
            std::fs::write(&native_bin, b"native")?;
            assert_eq!(
                resolve_agent_binary_near_exe_dir(&exe_dir),
                Some(native_bin),
                "matching-arch agent binary next to exe must take precedence"
            );
        }
        Ok(())
    }
}
