use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{debug, info, warn};

/// Default guest-local TCP port forwarded over `virtio-vsock` to host `fleet-net` proxy.
pub const GUEST_PROXY_LISTEN_PORT: u16 = 18080;

const MAX_CONCURRENT_PROXY_STREAMS: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Bridges guest loopback TCP (`127.0.0.1:<listen_port>`) to a host Unix socket (for dev/tests).
pub async fn spawn_tcp_to_unix_proxy_bridge(
    listen_port: u16,
    target_unix: PathBuf,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(("127.0.0.1", listen_port)).await?;
    let local_addr = listener.local_addr()?;
    info!(%local_addr, target = %target_unix.display(), "guest TCP->Unix proxy bridge listening");

    let task = spawn_bridge_loop(listener, shutdown_rx, move || {
        let path = target_unix.clone();
        async move { UnixStream::connect(&path).await }
    });
    Ok((local_addr, task))
}

/// Bridges guest loopback TCP (`127.0.0.1:<listen_port>`) directly over Linux `AF_VSOCK`
/// `(VMADDR_CID_HOST = 2, host_vsock_port)` to the host `fleet-shim` -> `fleet-net` egress proxy.
#[cfg(target_os = "linux")]
pub async fn spawn_tcp_to_vsock_proxy_bridge(
    listen_port: u16,
    host_vsock_port: u32,
    shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    use tokio_vsock::{VMADDR_CID_HOST, VsockAddr, VsockStream};

    let listener = TcpListener::bind(("127.0.0.1", listen_port)).await?;
    let local_addr = listener.local_addr()?;
    info!(%local_addr, host_vsock_port, "guest TCP->vsock proxy bridge listening");

    let task = spawn_bridge_loop(listener, shutdown_rx, move || async move {
        VsockStream::connect(VsockAddr::new(VMADDR_CID_HOST, host_vsock_port)).await
    });
    Ok((local_addr, task))
}

fn spawn_bridge_loop<F, Fut, U>(
    listener: TcpListener,
    mut shutdown_rx: watch::Receiver<bool>,
    connect_upstream: F,
) -> JoinHandle<()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = std::io::Result<U>> + Send + 'static,
    U: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let connect_upstream = Arc::new(connect_upstream);
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_PROXY_STREAMS));

    tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((mut guest_tcp, _)) => {
                            let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                                warn!("guest proxy bridge concurrency limit reached; dropping stream");
                                continue;
                            };
                            let connector = Arc::clone(&connect_upstream);
                            let mut conn_shutdown = shutdown_rx.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if *conn_shutdown.borrow() {
                                    return;
                                }
                                let mut upstream = tokio::select! {
                                    biased;
                                    _ = conn_shutdown.changed() => return,
                                    res = timeout(CONNECT_TIMEOUT, connector()) => match res {
                                        Ok(Ok(stream)) => stream,
                                        _ => {
                                            debug!("guest proxy bridge failed connecting to host proxy");
                                            return;
                                        }
                                    }
                                };
                                tokio::select! {
                                    _ = tokio::io::copy_bidirectional(&mut guest_tcp, &mut upstream) => {}
                                    _ = conn_shutdown.changed() => {}
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "transient guest proxy bridge accept error");
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpStream, UnixListener};

    use super::*;

    #[tokio::test]
    async fn tcp_to_unix_proxy_bridge_forwards_bidirectionally()
    -> Result<(), Box<dyn std::error::Error>> {
        let sock_path = std::env::temp_dir().join(format!(
            "fleet-agent-proxy-bridge-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let unix_listener = UnixListener::bind(&sock_path)?;

        let echo_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = unix_listener.accept().await {
                let mut buf = [0u8; 64];
                if let Ok(n) = stream.read(&mut buf).await {
                    let _ = stream.write_all(&buf[..n]).await;
                    let _ = stream.shutdown().await;
                }
            }
        });

        let (shut_tx, shut_rx) = watch::channel(false);
        let (addr, bridge_task) =
            spawn_tcp_to_unix_proxy_bridge(0, sock_path.clone(), shut_rx).await?;

        let mut client = TcpStream::connect(addr).await?;
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await?;
        client.shutdown().await?;
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).await?;
        assert_eq!(resp, b"GET / HTTP/1.1\r\n\r\n");

        let _ = shut_tx.send(true);
        let _ = bridge_task.await;
        let _ = echo_task.await;
        let _ = std::fs::remove_file(&sock_path);
        Ok(())
    }
}
