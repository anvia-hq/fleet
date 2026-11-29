use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{AgentRequest, AgentResponse, PROTOCOL_VERSION, ProtoError, SandboxId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};
use tracing::info;

use crate::proxy_bridge::{parse_loopback_proxy_target, spawn_host_proxy_bridge};

const AGENT_BOOT_TIMEOUT: Duration = Duration::from_secs(15);
const VSOCK_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn next_poll_delay(attempt: u32) -> Duration {
    match attempt {
        0..=14 => Duration::from_millis(2),
        15..=39 => Duration::from_millis(5),
        _ => Duration::from_millis(15),
    }
}
const MAX_DRAINED_STDERR_BYTES: usize = 4096;
const MAX_LOG_TAIL_BYTES: usize = 512;
/// Maximum safe Unix domain socket path length across macOS (`sun_path` = 104 bytes) and Linux.
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 100;

pub struct LibkrunSupervisorConfig {
    pub sandbox_id: SandboxId,
    pub socket: PathBuf,
    pub vcpus: u8,
    pub memory_mib: u32,
    pub rootfs: PathBuf,
    pub workspace: Option<PathBuf>,
    pub workspace_ro: bool,
    pub vsock_socket: Option<PathBuf>,
    pub vsock_port: u32,
    pub proxy_target: Option<String>,
    pub proxy_vsock_port: u32,
    pub console_log: Option<PathBuf>,
    pub guest_env: BTreeMap<String, String>,
}

pub struct RunningLibkrunVm {
    pub vsock_socket: PathBuf,
    pub proxy_vsock_socket: Option<PathBuf>,
    pub console_log: PathBuf,
    pub child: tokio::process::Child,
    bridge_shut_tx: watch::Sender<bool>,
    proxy_bridge_task: Option<tokio::task::JoinHandle<()>>,
}

impl RunningLibkrunVm {
    /// Gracefully shuts down the guest microVM, waits/kills the `--enter-krun` child,
    /// stops the host proxy bridge, and cleans up all sockets and console logs.
    pub async fn shutdown_and_cleanup(mut self, ctrl_sock: &Path) {
        let _ = request_guest_shutdown(&self.vsock_socket).await;
        if timeout(Duration::from_secs(2), self.child.wait())
            .await
            .is_err()
        {
            let _ = self.child.kill().await;
            let _ = timeout(Duration::from_secs(1), self.child.wait()).await;
        }
        let _ = self.bridge_shut_tx.send(true);
        if let Some(task) = self.proxy_bridge_task.take() {
            let _ = timeout(Duration::from_secs(1), task).await;
        }
        cleanup_libkrun_paths(
            ctrl_sock,
            &self.vsock_socket,
            self.proxy_vsock_socket.as_deref(),
            &self.console_log,
        )
        .await;
    }
}

/// Launches the `--enter-krun` child process with continuous bounded stderr draining,
/// optional loopback host proxy bridge, strict `0o700`/`0o600` socket permissions,
/// and waits until guest `fleet-agent` passes `Hello` + `Health` over `AF_VSOCK`.
pub async fn start_libkrun_vm(
    cfg: LibkrunSupervisorConfig,
) -> Result<(UnixListener, RunningLibkrunVm), Box<dyn std::error::Error>> {
    if !cfg.rootfs.is_dir() {
        return Err(format!("rootfs directory '{}' does not exist", cfg.rootfs.display()).into());
    }

    let validated_proxy_target = match &cfg.proxy_target {
        Some(raw) => Some(parse_loopback_proxy_target(raw)?),
        None => None,
    };

    let vsock_socket = cfg
        .vsock_socket
        .unwrap_or_else(|| derive_sibling_path(&cfg.socket, "vs"));
    let proxy_vsock_socket = validated_proxy_target
        .as_ref()
        .map(|_| derive_sibling_path(&cfg.socket, "px"));
    let console_log = cfg
        .console_log
        .unwrap_or_else(|| derive_sibling_path(&cfg.socket, "log"));

    validate_unix_socket_path_len(&cfg.socket)?;
    validate_unix_socket_path_len(&vsock_socket)?;
    if let Some(px) = &proxy_vsock_socket {
        validate_unix_socket_path_len(px)?;
    }
    if vsock_socket == cfg.socket {
        return Err("--vsock-socket must differ from --socket".into());
    }

    prepare_socket_path(&cfg.socket).await?;
    remove_if_exists(&vsock_socket).await?;
    if let Some(px) = &proxy_vsock_socket {
        remove_if_exists(px).await?;
    }
    remove_if_exists(&console_log).await?;

    let (bridge_shut_tx, bridge_shut_rx) = watch::channel(false);
    let proxy_bridge_task = match (&proxy_vsock_socket, validated_proxy_target) {
        (Some(px_sock), Some(target_addr)) => {
            let px_listener = bind_private_unix_listener(px_sock).await?;
            Some(spawn_host_proxy_bridge(
                px_listener,
                target_addr,
                bridge_shut_rx,
            ))
        }
        _ => None,
    };

    let self_exe = std::env::current_exe()?;
    let mut cmd = tokio::process::Command::new(&self_exe);
    cmd.kill_on_drop(true);
    cmd.env_clear();
    for key in ["DYLD_LIBRARY_PATH", "LD_LIBRARY_PATH", "RUST_LOG"] {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.arg("--enter-krun")
        .arg("--sandbox-id")
        .arg(cfg.sandbox_id.as_str())
        .arg("--socket")
        .arg(&cfg.socket)
        .arg("--driver")
        .arg("libkrun")
        .arg("--vcpus")
        .arg(cfg.vcpus.to_string())
        .arg("--memory-mib")
        .arg(cfg.memory_mib.to_string())
        .arg("--rootfs")
        .arg(&cfg.rootfs)
        .arg("--vsock-socket")
        .arg(&vsock_socket)
        .arg("--vsock-port")
        .arg(cfg.vsock_port.to_string())
        .arg("--console-log")
        .arg(&console_log)
        .arg("--guest-env-stdin")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    if let Some(ws) = &cfg.workspace {
        cmd.arg("--workspace").arg(ws);
        if cfg.workspace_ro {
            cmd.arg("--workspace-ro");
        }
    }
    if let Some(px_sock) = &proxy_vsock_socket {
        cmd.arg("--proxy-vsock-socket")
            .arg(px_sock)
            .arg("--proxy-vsock-port")
            .arg(cfg.proxy_vsock_port.to_string());
    }

    let env_bytes = serde_json::to_vec(&cfg.guest_env)?;
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            let _ = bridge_shut_tx.send(true);
            cleanup_libkrun_paths(
                &cfg.socket,
                &vsock_socket,
                proxy_vsock_socket.as_deref(),
                &console_log,
            )
            .await;
            return Err(err.into());
        }
    };

    // CRITICAL: Drain child stderr continuously for the entire VM lifetime into a bounded
    // 4 KiB ring buffer so the pipe can NEVER fill up and deadlock `libkrun`.
    let stderr_ring = Arc::new(Mutex::new(Vec::<u8>::new()));
    if let Some(stderr) = child.stderr.take() {
        let ring_clone = Arc::clone(&stderr_ring);
        tokio::spawn(drain_child_stderr_forever(stderr, ring_clone));
    }

    if let Some(mut stdin) = child.stdin.take() {
        if let Err(err) = stdin.write_all(&env_bytes).await {
            let _ = child.kill().await;
            let _ = child.wait().await;
            let _ = bridge_shut_tx.send(true);
            cleanup_libkrun_paths(
                &cfg.socket,
                &vsock_socket,
                proxy_vsock_socket.as_deref(),
                &console_log,
            )
            .await;
            return Err(format!("failed writing guest env to libkrun child: {err}").into());
        }
        let _ = stdin.shutdown().await;
    }

    // Wait for guest `fleet-agent` readiness while monitoring child exit.
    let deadline = Instant::now() + AGENT_BOOT_TIMEOUT;
    let mut attempt: u32 = 0;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                sleep(Duration::from_millis(20)).await;
                let child_err = read_ring_snapshot(&stderr_ring);
                let log_tail = read_log_tail(&console_log).await;
                let _ = bridge_shut_tx.send(true);
                cleanup_libkrun_paths(
                    &cfg.socket,
                    &vsock_socket,
                    proxy_vsock_socket.as_deref(),
                    &console_log,
                )
                .await;
                return Err(format!(
                    "libkrun VM exited prematurely ({status}) before fleet-agent became ready; stderr: {child_err}; console: {log_tail}"
                )
                .into());
            }
            Ok(None) => {}
            Err(err) => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                let _ = bridge_shut_tx.send(true);
                cleanup_libkrun_paths(
                    &cfg.socket,
                    &vsock_socket,
                    proxy_vsock_socket.as_deref(),
                    &console_log,
                )
                .await;
                return Err(err.into());
            }
        }

        if probe_guest_agent(&vsock_socket).await.is_ok() {
            // Tighten permissions on libkrun-created vsock Unix socket to 0600.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = tokio::fs::set_permissions(
                    &vsock_socket,
                    std::fs::Permissions::from_mode(0o600),
                )
                .await;
            }
            break;
        }

        if Instant::now() >= deadline {
            let _ = child.kill().await;
            let _ = child.wait().await;
            let child_err = read_ring_snapshot(&stderr_ring);
            let log_tail = read_log_tail(&console_log).await;
            let _ = bridge_shut_tx.send(true);
            cleanup_libkrun_paths(
                &cfg.socket,
                &vsock_socket,
                proxy_vsock_socket.as_deref(),
                &console_log,
            )
            .await;
            return Err(format!(
                "timed out waiting for guest fleet-agent on '{}'; stderr: {child_err}; console: {log_tail}",
                vsock_socket.display()
            )
            .into());
        }
        sleep(next_poll_delay(attempt)).await;
        attempt = attempt.saturating_add(1);
    }

    let listener = match bind_private_unix_listener(&cfg.socket).await {
        Ok(l) => l,
        Err(err) => {
            let _ = request_guest_shutdown(&vsock_socket).await;
            let _ = child.kill().await;
            let _ = child.wait().await;
            let _ = bridge_shut_tx.send(true);
            cleanup_libkrun_paths(
                &cfg.socket,
                &vsock_socket,
                proxy_vsock_socket.as_deref(),
                &console_log,
            )
            .await;
            return Err(err);
        }
    };

    info!(
        sandbox_id = %cfg.sandbox_id,
        socket = %cfg.socket.display(),
        vsock = %vsock_socket.display(),
        pid = std::process::id(),
        "fleet-shim ready (libkrun)"
    );

    Ok((
        listener,
        RunningLibkrunVm {
            vsock_socket,
            proxy_vsock_socket,
            console_log,
            child,
            bridge_shut_tx,
            proxy_bridge_task,
        },
    ))
}

#[derive(Debug, Clone)]
pub enum GuestVsockTransport {
    /// `libkrun` exposes one Unix socket per guest vsock port.
    DirectUnix(PathBuf),
    /// Firecracker multiplexes all guest vsock ports over one hybrid Unix socket (`CONNECT <port>\n`).
    FirecrackerHybrid { uds_path: PathBuf, guest_port: u32 },
}

pub async fn connect_agent_session_over(
    transport: &GuestVsockTransport,
) -> Result<UnixStream, ProtoError> {
    let mut stream = match transport {
        GuestVsockTransport::DirectUnix(vsock_socket) => {
            timeout(VSOCK_CONNECT_TIMEOUT, UnixStream::connect(vsock_socket))
                .await
                .map_err(|_| {
                    ProtoError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "timed out connecting to guest vsock socket",
                    ))
                })?
                .map_err(ProtoError::Io)?
        }
        GuestVsockTransport::FirecrackerHybrid {
            uds_path,
            guest_port,
        } => fleet_vmm::connect_firecracker_vsock(uds_path, *guest_port)
            .await
            .map_err(|err| ProtoError::Io(std::io::Error::other(err.to_string())))?,
    };

    timeout(
        VSOCK_CONNECT_TIMEOUT,
        write_frame(
            &mut stream,
            &AgentRequest::Hello {
                protocol_version: PROTOCOL_VERSION,
            },
        ),
    )
    .await
    .map_err(|_| {
        ProtoError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out sending guest Hello",
        ))
    })??;

    let ack = timeout(
        VSOCK_CONNECT_TIMEOUT,
        read_frame::<_, AgentResponse>(&mut stream),
    )
    .await
    .map_err(|_| {
        ProtoError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out reading guest HelloAck",
        ))
    })??;

    match ack {
        Some(AgentResponse::HelloAck {
            protocol_version: PROTOCOL_VERSION,
            ..
        }) => Ok(stream),
        Some(AgentResponse::HelloAck {
            protocol_version, ..
        }) => Err(ProtoError::UnsupportedProtocolVersion {
            received: protocol_version,
            expected: PROTOCOL_VERSION,
        }),
        Some(AgentResponse::Error { message, .. }) => {
            Err(ProtoError::Io(std::io::Error::other(message)))
        }
        other => Err(ProtoError::Io(std::io::Error::other(format!(
            "unexpected guest handshake response: {other:?}"
        )))),
    }
}

pub(crate) async fn probe_guest_agent_over(
    transport: &GuestVsockTransport,
) -> Result<(), ProtoError> {
    let mut stream = connect_agent_session_over(transport).await?;
    timeout(
        VSOCK_CONNECT_TIMEOUT,
        write_frame(&mut stream, &AgentRequest::Health),
    )
    .await
    .map_err(|_| {
        ProtoError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out sending Health",
        ))
    })??;
    let resp = timeout(
        VSOCK_CONNECT_TIMEOUT,
        read_frame::<_, AgentResponse>(&mut stream),
    )
    .await
    .map_err(|_| {
        ProtoError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out reading HealthOk",
        ))
    })??;
    match resp {
        Some(AgentResponse::HealthOk { .. }) => Ok(()),
        other => Err(ProtoError::Io(std::io::Error::other(format!(
            "unexpected guest agent health response: {other:?}"
        )))),
    }
}

async fn probe_guest_agent(vsock_socket: &Path) -> Result<(), ProtoError> {
    probe_guest_agent_over(&GuestVsockTransport::DirectUnix(vsock_socket.to_path_buf())).await
}

pub(crate) async fn request_guest_shutdown_over(
    transport: &GuestVsockTransport,
) -> Result<(), ProtoError> {
    let mut stream = connect_agent_session_over(transport).await?;
    let _ = timeout(
        Duration::from_millis(500),
        write_frame(&mut stream, &AgentRequest::Shutdown),
    )
    .await;
    let _ = timeout(
        Duration::from_millis(500),
        read_frame::<_, AgentResponse>(&mut stream),
    )
    .await;
    Ok(())
}

async fn request_guest_shutdown(vsock_socket: &Path) -> Result<(), ProtoError> {
    request_guest_shutdown_over(&GuestVsockTransport::DirectUnix(vsock_socket.to_path_buf())).await
}

pub(crate) async fn drain_child_stderr_forever<R>(mut stream: R, ring: Arc<Mutex<Vec<u8>>>)
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut chunk = [0u8; 512];
    loop {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Ok(mut guard) = ring.lock() {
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

pub(crate) fn read_ring_snapshot(ring: &Arc<Mutex<Vec<u8>>>) -> String {
    let Ok(guard) = ring.lock() else {
        return "<unavailable>".to_string();
    };
    let text = String::from_utf8_lossy(&guard).trim().to_string();
    if text.is_empty() {
        "<empty>".to_string()
    } else {
        text
    }
}

pub fn derive_sibling_path(socket: &Path, ext: &str) -> PathBuf {
    let mut path = socket.to_path_buf();
    path.set_extension(ext);
    path
}

pub fn validate_unix_socket_path_len(path: &Path) -> Result<(), String> {
    if path.as_os_str().len() > MAX_UNIX_SOCKET_PATH_BYTES {
        return Err(format!(
            "Unix socket path '{}' exceeds {MAX_UNIX_SOCKET_PATH_BYTES}-byte platform limit; use a shorter --run-dir",
            path.display()
        ));
    }
    Ok(())
}

pub async fn prepare_socket_path(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            tokio::fs::create_dir_all(parent).await?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                    .await
                    .map_err(|err| {
                        format!(
                            "failed enforcing 0700 on shim socket parent dir '{}': {err}",
                            parent.display()
                        )
                    })?;
            }
        }
    }
    remove_if_exists(path).await
}

pub async fn remove_if_exists(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

pub async fn bind_private_unix_listener(
    path: &Path,
) -> Result<UnixListener, Box<dyn std::error::Error>> {
    let listener = UnixListener::bind(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    Ok(listener)
}

async fn cleanup_libkrun_paths(
    ctrl_sock: &Path,
    vsock_sock: &Path,
    proxy_sock: Option<&Path>,
    console_log: &Path,
) {
    let _ = tokio::fs::remove_file(ctrl_sock).await;
    let _ = tokio::fs::remove_file(vsock_sock).await;
    if let Some(px) = proxy_sock {
        let _ = tokio::fs::remove_file(px).await;
    }
    let _ = tokio::fs::remove_file(console_log).await;
}

/// Safely reads at most the last `MAX_LOG_TAIL_BYTES` bytes of `log_path` without panicking on
/// multi-byte UTF-8 boundaries or loading unbounded log files into memory.
pub async fn read_log_tail(log_path: &Path) -> String {
    let path = log_path.to_path_buf();
    tokio::task::spawn_blocking(move || read_log_tail_sync(&path))
        .await
        .unwrap_or_else(|_| "<unavailable>".to_string())
}

fn read_log_tail_sync(log_path: &Path) -> String {
    let Ok(mut file) = std::fs::File::open(log_path) else {
        return "<unavailable>".to_string();
    };
    let Ok(meta) = file.metadata() else {
        return "<unavailable>".to_string();
    };
    let len = meta.len();
    let start = len.saturating_sub(MAX_LOG_TAIL_BYTES as u64);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return "<unavailable>".to_string();
    }
    let mut buf = Vec::with_capacity(MAX_LOG_TAIL_BYTES);
    if file
        .take(MAX_LOG_TAIL_BYTES as u64)
        .read_to_end(&mut buf)
        .is_err()
    {
        return "<unavailable>".to_string();
    }
    let text = String::from_utf8_lossy(&buf).trim().to_string();
    if text.is_empty() {
        "<empty>".to_string()
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_log_tail_handles_multibyte_utf8_without_panicking()
    -> Result<(), Box<dyn std::error::Error>> {
        let path =
            std::env::temp_dir().join(format!("fleet-shim-log-tail-{}.log", std::process::id()));
        // 4-byte emoji repeated 200 times = 800 bytes (> 512 bytes), so offset -512 lands mid-codepoint.
        let payload = "🚀".repeat(200);
        std::fs::write(&path, payload.as_bytes())?;
        let tail = read_log_tail_sync(&path);
        let _ = std::fs::remove_file(&path);
        assert!(!tail.is_empty());
        assert!(tail.len() <= MAX_LOG_TAIL_BYTES + 4);
        Ok(())
    }

    #[test]
    fn derive_sibling_and_socket_length_checks() {
        let sock = Path::new("/tmp/fleet-1000/sbx-1.sock");
        assert_eq!(
            derive_sibling_path(sock, "vs"),
            PathBuf::from("/tmp/fleet-1000/sbx-1.vs")
        );
        assert!(validate_unix_socket_path_len(sock).is_ok());

        let too_long = PathBuf::from(format!("/tmp/{}.sock", "a".repeat(110)));
        assert!(validate_unix_socket_path_len(&too_long).is_err());
    }
}
