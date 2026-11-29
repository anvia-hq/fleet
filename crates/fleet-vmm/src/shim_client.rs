use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::{
    CoreError, ExecChunkSink, ExecOutcome, SandboxConfig, VmCapabilities, VmDriver, VmHandle,
};
use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{ExecRequest, ExecResult, OutputStream, SandboxId, ShimRequest, ShimResponse};
use tokio::net::UnixStream;
use tokio::process::Command;
use tokio::time::{Instant, sleep, timeout};
use tracing::debug;

const SHIM_READY_TIMEOUT: Duration = Duration::from_secs(5);
const SHIM_POLL_INTERVAL: Duration = Duration::from_millis(20);
const SHIM_RPC_TIMEOUT: Duration = Duration::from_secs(5);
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

    pub async fn stop(&self) -> Result<(), CoreError> {
        timeout(SHIM_RPC_TIMEOUT, async {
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

#[derive(Debug, Clone)]
pub struct ShimDriverConfig {
    pub shim_binary: PathBuf,
    pub run_dir: PathBuf,
    pub backend: String,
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
        }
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

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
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
            live_memory_snapshot: false,
            warm_pool: false,
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
        ensure_private_run_dir(&self.config.run_dir).await?;
        let socket_path = self.socket_path(&config.id)?;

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

        let mut cmd = Command::new(&self.config.shim_binary);
        // Strip inherited host environment so raw host secrets NEVER leak into `fleet-shim`
        // (`/proc/<pid>/environ`). Forward only minimal operational variables.
        cmd.env_clear();
        for key in ["PATH", "RUST_LOG", "TMPDIR", "HOME"] {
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
            .stderr(Stdio::null());

        let mut child = cmd.spawn().map_err(|err| {
            CoreError::Driver(format!(
                "failed to spawn fleet-shim '{}': {err}",
                self.config.shim_binary.display()
            ))
        })?;
        if let Some(mut stdin) = child.stdin.take() {
            use tokio::io::AsyncWriteExt;
            let env_json = serde_json::to_vec(&config.env).map_err(|err| {
                CoreError::Driver(format!("failed serializing guest env for shim: {err}"))
            })?;
            if let Err(err) = stdin.write_all(&env_json).await {
                let _ = child.kill().await;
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
        let deadline = Instant::now() + SHIM_READY_TIMEOUT;
        loop {
            if let Some(status) = child.try_wait().map_err(|err| {
                CoreError::Driver(format!("failed checking shim exit status: {err}"))
            })? {
                return Err(CoreError::Driver(format!(
                    "fleet-shim exited prematurely with status {status}"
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
                let _ = child.kill().await;
                return Err(CoreError::Driver(format!(
                    "shim socket '{}' belonged to unexpected process (pid={}, sandbox_id={})",
                    socket_path.display(),
                    status.pid,
                    status.sandbox_id
                )));
            }

            if Instant::now() >= deadline {
                let _ = child.kill().await;
                return Err(CoreError::Driver(format!(
                    "timed out waiting for fleet-shim socket '{}'",
                    socket_path.display()
                )));
            }

            sleep(SHIM_POLL_INTERVAL).await;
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

    async fn sync_fs(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let client = client_from_handle(handle)?;
        client.sync_fs().await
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
}
