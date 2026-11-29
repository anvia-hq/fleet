use std::path::{Path, PathBuf};
use std::time::Duration;

use fleet_core::CoreError;
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::timeout;

/// Stable ABI tag persisted alongside Tier 3 Firecracker memory snapshots (ADR 0007).
pub const FIRECRACKER_ABI_VERSION: &str = "firecracker-v1+proto-v1";

const FIRECRACKER_API_TIMEOUT: Duration = Duration::from_secs(15);
const FIRECRACKER_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(55);
const FIRECRACKER_VSOCK_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 64 * 1024;
const MAX_VSOCK_GREETING_BYTES: usize = 128;

/// HTTP/1.1-over-Unix-Domain-Socket client for Firecracker's official REST management API (v1.x).
#[derive(Debug, Clone)]
pub struct FirecrackerApiClient {
    api_socket: PathBuf,
}

impl FirecrackerApiClient {
    #[must_use]
    pub fn new(api_socket: impl Into<PathBuf>) -> Self {
        Self {
            api_socket: api_socket.into(),
        }
    }

    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.api_socket
    }

    /// `PUT /machine-config` with `track_dirty_pages: true` so full/diff snapshots are supported.
    pub async fn configure_machine(&self, vcpus: u8, memory_mib: u32) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct MachineConfig {
            vcpu_count: u8,
            mem_size_mib: u32,
            smt: bool,
            track_dirty_pages: bool,
        }
        self.request_json(
            "PUT",
            "/machine-config",
            &MachineConfig {
                vcpu_count: vcpus,
                mem_size_mib: memory_mib,
                smt: false,
                track_dirty_pages: true,
            },
        )
        .await
    }

    /// `PUT /boot-source` specifying uncompressed Linux kernel (`vmlinux`), cmdline, and optional initrd.
    pub async fn configure_boot_source(
        &self,
        kernel_image_path: &str,
        boot_args: &str,
        initrd_path: Option<&str>,
    ) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct BootSource<'a> {
            kernel_image_path: &'a str,
            boot_args: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            initrd_path: Option<&'a str>,
        }
        self.request_json(
            "PUT",
            "/boot-source",
            &BootSource {
                kernel_image_path,
                boot_args,
                initrd_path,
            },
        )
        .await
    }

    /// `PUT /drives/rootfs` attaching the ext4/raw block device rootfs image.
    pub async fn configure_rootfs(
        &self,
        path_on_host: &str,
        is_read_only: bool,
    ) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct Drive<'a> {
            drive_id: &'a str,
            path_on_host: &'a str,
            is_root_device: bool,
            is_read_only: bool,
        }
        self.request_json(
            "PUT",
            "/drives/rootfs",
            &Drive {
                drive_id: "rootfs",
                path_on_host,
                is_root_device: true,
                is_read_only,
            },
        )
        .await
    }

    /// `PUT /vsock` exposing Firecracker's hybrid `virtio-vsock` Unix domain socket.
    pub async fn configure_vsock(&self, guest_cid: u32, uds_path: &str) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct VsockConfig<'a> {
            guest_cid: u32,
            uds_path: &'a str,
        }
        self.request_json(
            "PUT",
            "/vsock",
            &VsockConfig {
                guest_cid,
                uds_path,
            },
        )
        .await
    }

    /// `PUT /actions` with `InstanceStart`.
    pub async fn start_instance(&self) -> Result<(), CoreError> {
        self.send_action("InstanceStart").await
    }

    /// `PUT /actions` with `SendCtrlAltDel`.
    pub async fn send_ctrl_alt_del(&self) -> Result<(), CoreError> {
        self.send_action("SendCtrlAltDel").await
    }

    async fn send_action(&self, action_type: &str) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct Action<'a> {
            action_type: &'a str,
        }
        self.request_json("PUT", "/actions", &Action { action_type })
            .await
    }

    /// `PATCH /vm` with `{"state": "Paused"}`.
    pub async fn pause_vm(&self) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct VmState<'a> {
            state: &'a str,
        }
        self.request_json("PATCH", "/vm", &VmState { state: "Paused" })
            .await
    }

    /// `PATCH /vm` with `{"state": "Resumed"}`.
    pub async fn resume_vm(&self) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct VmState<'a> {
            state: &'a str,
        }
        self.request_json("PATCH", "/vm", &VmState { state: "Resumed" })
            .await
    }

    /// `PUT /snapshot/create` capturing full vCPU/device state (`snapshot_path`) and RAM (`mem_file_path`).
    pub async fn create_snapshot(
        &self,
        snapshot_path: &str,
        mem_file_path: &str,
    ) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct SnapshotCreate<'a> {
            snapshot_type: &'a str,
            snapshot_path: &'a str,
            mem_file_path: &'a str,
        }
        self.request_json_with_timeout(
            "PUT",
            "/snapshot/create",
            &SnapshotCreate {
                snapshot_type: "Full",
                snapshot_path,
                mem_file_path,
            },
            FIRECRACKER_SNAPSHOT_TIMEOUT,
        )
        .await
    }

    /// `PUT /snapshot/load` restoring vCPU/device state + file-backed guest RAM and resuming immediately.
    pub async fn load_snapshot(
        &self,
        snapshot_path: &str,
        mem_file_path: &str,
    ) -> Result<(), CoreError> {
        #[derive(Serialize)]
        struct MemBackend<'a> {
            backend_path: &'a str,
            backend_type: &'a str,
        }
        #[derive(Serialize)]
        struct SnapshotLoad<'a> {
            snapshot_path: &'a str,
            mem_backend: MemBackend<'a>,
            enable_diff_snapshots: bool,
            resume_vm: bool,
        }
        self.request_json_with_timeout(
            "PUT",
            "/snapshot/load",
            &SnapshotLoad {
                snapshot_path,
                mem_backend: MemBackend {
                    backend_path: mem_file_path,
                    backend_type: "File",
                },
                enable_diff_snapshots: false,
                resume_vm: true,
            },
            FIRECRACKER_SNAPSHOT_TIMEOUT,
        )
        .await
    }

    async fn request_json<T: Serialize>(
        &self,
        method: &str,
        path: &str,
        body: &T,
    ) -> Result<(), CoreError> {
        self.request_json_with_timeout(method, path, body, FIRECRACKER_API_TIMEOUT)
            .await
    }

    async fn request_json_with_timeout<T: Serialize>(
        &self,
        method: &str,
        path: &str,
        body: &T,
        op_timeout: Duration,
    ) -> Result<(), CoreError> {
        let payload = serde_json::to_vec(body).map_err(|err| {
            CoreError::Driver(format!("failed serializing Firecracker body: {err}"))
        })?;

        let raw_req = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        );

        let (status, resp_body) = timeout(op_timeout, async {
            let mut stream = UnixStream::connect(&self.api_socket).await.map_err(|err| {
                CoreError::Driver(format!(
                    "failed connecting to Firecracker API socket '{}': {err}",
                    self.api_socket.display()
                ))
            })?;
            stream.write_all(raw_req.as_bytes()).await.map_err(|err| {
                CoreError::Driver(format!("failed writing Firecracker HTTP header: {err}"))
            })?;
            stream.write_all(&payload).await.map_err(|err| {
                CoreError::Driver(format!("failed writing Firecracker HTTP body: {err}"))
            })?;
            stream.flush().await.map_err(|err| {
                CoreError::Driver(format!("failed flushing Firecracker HTTP request: {err}"))
            })?;
            read_http_response(&mut stream).await
        })
        .await
        .map_err(|_| CoreError::Driver(format!("Firecracker API {method} {path} timed out")))??;

        if (200..300).contains(&status) {
            return Ok(());
        }

        let detail = serde_json::from_slice::<Value>(&resp_body)
            .ok()
            .and_then(|v| {
                v.get("fault_message")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            })
            .unwrap_or_else(|| String::from_utf8_lossy(&resp_body).trim().to_string());

        Err(CoreError::Driver(format!(
            "Firecracker API {method} {path} failed (HTTP {status}): {detail}"
        )))
    }
}

/// Connects to a guest `AF_VSOCK` port through Firecracker's hybrid Unix domain socket protocol:
/// sends `CONNECT <guest_port>\n` and verifies the `OK <host_port>\n` acknowledgement line.
pub async fn connect_firecracker_vsock(
    uds_path: &Path,
    guest_port: u32,
) -> Result<UnixStream, CoreError> {
    timeout(FIRECRACKER_VSOCK_TIMEOUT, async {
        let mut stream = UnixStream::connect(uds_path).await.map_err(|err| {
            CoreError::Driver(format!(
                "failed connecting to Firecracker vsock socket '{}': {err}",
                uds_path.display()
            ))
        })?;
        let connect_line = format!("CONNECT {guest_port}\n");
        stream
            .write_all(connect_line.as_bytes())
            .await
            .map_err(|err| {
                CoreError::Driver(format!("failed writing Firecracker vsock CONNECT: {err}"))
            })?;
        stream.flush().await.map_err(|err| {
            CoreError::Driver(format!("failed flushing Firecracker vsock CONNECT: {err}"))
        })?;

        let mut resp = Vec::with_capacity(32);
        let mut byte = [0u8; 1];
        loop {
            let n = stream.read(&mut byte).await.map_err(|err| {
                CoreError::Driver(format!("failed reading Firecracker vsock greeting: {err}"))
            })?;
            if n == 0 {
                return Err(CoreError::Driver(
                    "Firecracker vsock closed before OK greeting".into(),
                ));
            }
            if byte[0] == b'\n' {
                break;
            }
            resp.push(byte[0]);
            if resp.len() >= MAX_VSOCK_GREETING_BYTES {
                return Err(CoreError::Driver(
                    "Firecracker vsock greeting exceeded 128 bytes".into(),
                ));
            }
        }
        let line = String::from_utf8_lossy(&resp);
        if !line.starts_with("OK ") {
            return Err(CoreError::Driver(format!(
                "Firecracker vsock rejected CONNECT {guest_port}: '{}'",
                line.trim()
            )));
        }
        Ok(stream)
    })
    .await
    .map_err(|_| {
        CoreError::Driver(format!(
            "timed out connecting to Firecracker vsock port {guest_port}"
        ))
    })?
}

async fn read_http_response(stream: &mut UnixStream) -> Result<(u16, Vec<u8>), CoreError> {
    let mut raw = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = find_header_end(&raw) {
            break pos;
        }
        if raw.len() >= MAX_HTTP_HEADER_BYTES {
            return Err(CoreError::Driver(
                "Firecracker HTTP response headers exceeded 16 KiB limit".into(),
            ));
        }
        let n = stream.read(&mut chunk).await.map_err(|err| {
            CoreError::Driver(format!("failed reading Firecracker HTTP response: {err}"))
        })?;
        if n == 0 {
            return Err(CoreError::Driver(
                "Firecracker closed API socket before completing HTTP headers".into(),
            ));
        }
        raw.extend_from_slice(&chunk[..n]);
    };

    let header_str = std::str::from_utf8(&raw[..header_end]).map_err(|_| {
        CoreError::Driver("Firecracker HTTP response headers contained invalid UTF-8".into())
    })?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| CoreError::Driver("missing Firecracker HTTP status line".into()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| {
            CoreError::Driver(format!(
                "invalid Firecracker HTTP status line '{status_line}'"
            ))
        })?;

    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let key = name.trim();
            let v = val.trim();
            if key.eq_ignore_ascii_case("transfer-encoding") {
                return Err(CoreError::Driver(format!(
                    "unsupported Firecracker HTTP Transfer-Encoding '{v}'"
                )));
            }
            if key.eq_ignore_ascii_case("content-length") {
                if content_length.is_some() {
                    return Err(CoreError::Driver(
                        "duplicate Content-Length header in Firecracker HTTP response".into(),
                    ));
                }
                let parsed = v.parse::<usize>().map_err(|_| {
                    CoreError::Driver(format!(
                        "invalid Content-Length '{v}' in Firecracker HTTP response"
                    ))
                })?;
                content_length = Some(parsed);
            }
        }
    }

    let mut body = raw[header_end + 4..].to_vec();
    if let Some(expected_len) = content_length {
        if expected_len > MAX_HTTP_BODY_BYTES {
            return Err(CoreError::Driver(format!(
                "Firecracker HTTP response body ({expected_len} bytes) exceeds limit"
            )));
        }
        while body.len() < expected_len {
            let n = stream.read(&mut chunk).await.map_err(|err| {
                CoreError::Driver(format!("failed reading Firecracker HTTP body: {err}"))
            })?;
            if n == 0 {
                return Err(CoreError::Driver(format!(
                    "Firecracker closed API socket early ({} of {expected_len} body bytes received)",
                    body.len()
                )));
            }
            let remaining = expected_len - body.len();
            body.extend_from_slice(&chunk[..n.min(remaining)]);
        }
        body.truncate(expected_len);
    } else if status != 204 {
        while body.len() < MAX_HTTP_BODY_BYTES {
            let n = stream.read(&mut chunk).await.map_err(|err| {
                CoreError::Driver(format!("failed reading Firecracker HTTP body: {err}"))
            })?;
            if n == 0 {
                break;
            }
            let remaining = MAX_HTTP_BODY_BYTES - body.len();
            body.extend_from_slice(&chunk[..n.min(remaining)]);
        }
    }

    Ok((status, body))
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::net::UnixListener;

    use super::*;

    #[tokio::test]
    async fn firecracker_api_client_executes_boot_snapshot_and_load_over_uds()
    -> Result<(), Box<dyn std::error::Error>> {
        let sock_path = std::env::temp_dir().join(format!(
            "fleet-fc-api-{}.sock",
            uuid::Uuid::new_v4().simple()
        ));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let _cleanup = Cleanup(sock_path.clone());

        let listener = UnixListener::bind(&sock_path)?;
        let seen = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let seen_srv = Arc::clone(&seen);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let seen_srv = Arc::clone(&seen_srv);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        if let Some(p) = find_header_end(&buf) {
                            break p;
                        }
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                    let first = head.lines().next().unwrap_or("").to_string();
                    let content_len = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    let mut body = buf[header_end + 4..].to_vec();
                    while body.len() < content_len {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        body.extend_from_slice(&tmp[..n]);
                    }
                    let json: Value =
                        serde_json::from_slice(&body[..content_len]).unwrap_or(Value::Null);
                    let is_bad = first.contains("/snapshot/create")
                        && json.get("snapshot_path").and_then(Value::as_str) == Some("/bad");
                    if let Ok(mut g) = seen_srv.lock() {
                        g.push((first, json));
                    }
                    if is_bad {
                        let err_body = r#"{"fault_message":"snapshot path invalid"}"#;
                        let resp = format!(
                            "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\n\r\n{err_body}",
                            err_body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        let _ = stream
                            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                            .await;
                    }
                });
            }
        });

        let api = FirecrackerApiClient::new(&sock_path);
        api.configure_machine(2, 512).await?;
        api.configure_boot_source("/boot/vmlinux", "console=ttyS0", None)
            .await?;
        api.configure_rootfs("/var/lib/rootfs.ext4", false).await?;
        api.configure_vsock(3, "/tmp/vsock.sock").await?;
        api.start_instance().await?;
        api.pause_vm().await?;
        api.create_snapshot("/tmp/vmstate.bin", "/tmp/mem.bin")
            .await?;
        api.resume_vm().await?;
        api.load_snapshot("/tmp/vmstate.bin", "/tmp/mem.bin")
            .await?;

        let err = api.create_snapshot("/bad", "/tmp/mem.bin").await;
        assert!(err.is_err());
        assert!(format!("{err:?}").contains("snapshot path invalid"));

        srv.abort();
        let recorded = seen.lock().map(|g| g.clone()).unwrap_or_default();
        assert_eq!(recorded.len(), 10);
        assert!(recorded[0].0.starts_with("PUT /machine-config"));
        assert_eq!(recorded[0].1["track_dirty_pages"], true);
        assert!(recorded[5].0.starts_with("PATCH /vm"));
        assert_eq!(recorded[5].1["state"], "Paused");
        assert!(recorded[6].0.starts_with("PUT /snapshot/create"));
        assert_eq!(recorded[6].1["snapshot_type"], "Full");
        assert!(recorded[8].0.starts_with("PUT /snapshot/load"));
        assert_eq!(recorded[8].1["resume_vm"], true);
        Ok(())
    }

    #[tokio::test]
    async fn firecracker_vsock_connect_performs_connect_ok_handshake()
    -> Result<(), Box<dyn std::error::Error>> {
        let sock_path = std::env::temp_dir().join(format!(
            "fleet-fc-vsock-{}.sock",
            uuid::Uuid::new_v4().simple()
        ));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let _cleanup = Cleanup(sock_path.clone());

        let listener = UnixListener::bind(&sock_path)?;
        let srv = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.ok()?;
            let mut line = [0u8; 13];
            s.read_exact(&mut line).await.ok()?;
            assert_eq!(&line, b"CONNECT 5000\n");
            s.write_all(b"OK 10001\n").await.ok()?;
            s.write_all(b"HELLO_AGENT").await.ok()?;
            Some(())
        });

        let mut stream = connect_firecracker_vsock(&sock_path, 5000).await?;
        let mut payload = [0u8; 11];
        stream.read_exact(&mut payload).await?;
        assert_eq!(&payload, b"HELLO_AGENT");
        srv.await?;
        Ok(())
    }
}
