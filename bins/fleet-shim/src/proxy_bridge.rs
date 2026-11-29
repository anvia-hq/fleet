use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpStream, UnixListener};
use tokio::sync::{Semaphore, watch};
use tokio::time::{sleep, timeout};
use tracing::{debug, warn};

const PROXY_BRIDGE_MAX_CONNS: usize = 64;
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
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
                                    _ = tokio::io::copy_bidirectional(&mut guest_stream, &mut host_proxy) => {}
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
}
