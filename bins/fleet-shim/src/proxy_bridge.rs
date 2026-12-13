use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UnixListener};
use tokio::sync::{Semaphore, watch};
use tokio::time::{sleep, timeout};
use tracing::{debug, warn};

const PROXY_BRIDGE_MAX_CONNS: usize = 256;
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(15);
/// Bound how long a half-closed vsock<->TCP bridge stream may remain silent before tearing down
/// both ends and freeing its concurrency permit.
const HALF_CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

/// Parses and validates `--proxy-target` strictly as a loopback `SocketAddr` (`127.0.0.1:<port>`
/// or `[::1]:<port>`) with non-zero port so `fleet-shim` can never act as an unrestricted
/// TCP proxy to LAN/metadata/external hosts.
pub fn parse_loopback_proxy_target(raw: &str) -> Result<SocketAddr, String> {
    let addr: SocketAddr = raw
        .parse()
        .map_err(|err| format!("invalid --proxy-target '{raw}': {err}"))?;
    if !addr.ip().is_loopback() {
        return Err(format!(
            "--proxy-target '{raw}' must be a loopback address (127.0.0.1 or ::1)"
        ));
    }
    if addr.port() == 0 {
        return Err("--proxy-target port must be non-zero".into());
    }
    Ok(addr)
}

/// Bridges guest vsock proxy connections arriving on `listener` to the validated loopback
/// `fleet-net` `EgressProxy` at `target_addr`.
pub fn spawn_host_proxy_bridge(
    listener: UnixListener,
    target_addr: SocketAddr,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let semaphore = Arc::new(Semaphore::new(PROXY_BRIDGE_MAX_CONNS));
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                biased;
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((mut guest_stream, _)) => {
                            let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                                warn!("host proxy bridge concurrency cap reached");
                                continue;
                            };
                            let mut conn_shut = shutdown_rx.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if *conn_shut.borrow() {
                                    return;
                                }
                                let mut host_proxy = tokio::select! {
                                    biased;
                                    _ = conn_shut.changed() => return,
                                    res = timeout(UPSTREAM_CONNECT_TIMEOUT, TcpStream::connect(target_addr)) => {
                                        match res {
                                            Ok(Ok(stream)) => stream,
                                            _ => {
                                                debug!(%target_addr, "failed connecting to host fleet-net proxy");
                                                return;
                                            }
                                        }
                                    }
                                };
                                tokio::select! {
                                    _ = relay_with_half_close_timeout(
                                        &mut guest_stream,
                                        &mut host_proxy,
                                        HALF_CLOSE_DRAIN_TIMEOUT,
                                    ) => {}
                                    _ = conn_shut.changed() => {}
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "transient host proxy bridge accept error");
                            sleep(ACCEPT_ERR_BACKOFF).await;
                        }
                    }
                }
            }
        }
    })
}

async fn write_within<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8], limit: Duration) -> bool {
    timeout(limit, async {
        writer.write_all(data).await?;
        writer.flush().await
    })
    .await
    .is_ok_and(|result| result.is_ok())
}

async fn relay_with_half_close_timeout<A, B>(a: &mut A, b: &mut B, half_close_timeout: Duration)
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut buf_a = vec![0u8; 16 * 1024];
    let mut buf_b = vec![0u8; 16 * 1024];
    let (mut a_open, mut b_open) = (true, true);

    while a_open || b_open {
        let half_closed = !a_open || !b_open;
        let drain_deadline = tokio::time::sleep(half_close_timeout);
        tokio::pin!(drain_deadline);
        tokio::select! {
            read = a.read(&mut buf_a), if a_open => match read {
                Ok(0) => {
                    a_open = false;
                    let _ = timeout(WRITE_TIMEOUT, b.shutdown()).await;
                }
                Err(_) => return,
                Ok(n) => {
                    if !write_within(b, &buf_a[..n], WRITE_TIMEOUT).await {
                        return;
                    }
                }
            },
            read = b.read(&mut buf_b), if b_open => match read {
                Ok(0) => {
                    b_open = false;
                    let _ = timeout(WRITE_TIMEOUT, a.shutdown()).await;
                }
                Err(_) => return,
                Ok(n) => {
                    if !write_within(a, &buf_b[..n], WRITE_TIMEOUT).await {
                        return;
                    }
                }
            },
            () = &mut drain_deadline, if half_closed => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_loopback_proxy_target_strictly() {
        assert!(parse_loopback_proxy_target("127.0.0.1:18080").is_ok());
        assert!(parse_loopback_proxy_target("[::1]:18080").is_ok());
        assert!(parse_loopback_proxy_target("169.254.169.254:80").is_err());
        assert!(parse_loopback_proxy_target("10.0.0.1:8080").is_err());
        assert!(parse_loopback_proxy_target("127.0.0.1:0").is_err());
        assert!(parse_loopback_proxy_target("not-an-addr").is_err());
    }

    #[tokio::test]
    async fn half_closed_host_bridge_reaps_silent_peer_promptly()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut guest_side, mut bridge_guest) = tokio::io::duplex(1024);
        let (mut bridge_proxy, _silent_proxy) = tokio::io::duplex(1024);

        guest_side.write_all(b"ping").await?;
        drop(guest_side);

        timeout(
            Duration::from_secs(1),
            relay_with_half_close_timeout(
                &mut bridge_guest,
                &mut bridge_proxy,
                Duration::from_millis(50),
            ),
        )
        .await
        .map_err(|_| "host bridge relay hung after half-close")?;

        Ok(())
    }
}
