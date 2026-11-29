use std::net::SocketAddr;
use std::time::Duration;

use thiserror::Error;
use tokio::net::{TcpStream, lookup_host};
use tokio::time::{Instant, timeout_at};

use fleet_core::OperatorNetPolicy;
pub use fleet_core::is_blocked_ip;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Error)]
pub enum ConnectError {
    #[error("{0}")]
    Blocked(String),
    #[error("{0}")]
    Resolve(String),
    #[error("{0}")]
    Timeout(String),
    #[error("{0}")]
    Io(String),
}

/// Resolves `host:port` on the host, rejects any RFC 6890 non-global / loopback /
/// private / metadata / NAT64 / tunneling IP, and connects directly to a validated
/// `SocketAddr` within a single overall deadline (eliminating DNS rebinding and
/// multi-record timeout amplification).
///
/// `operator` carries the operator's explicit exceptions (ADR 0009); with the default policy every
/// hardened range stays blocked.
pub async fn resolve_and_connect(
    host: &str,
    port: u16,
    operator: &OperatorNetPolicy,
) -> Result<TcpStream, ConnectError> {
    resolve_and_connect_inner(host, port, false, operator).await
}

#[cfg(test)]
pub(crate) async fn resolve_and_connect_for_tests(
    host: &str,
    port: u16,
    allow_blocked: bool,
    operator: &OperatorNetPolicy,
) -> Result<TcpStream, ConnectError> {
    resolve_and_connect_inner(host, port, allow_blocked, operator).await
}

async fn resolve_and_connect_inner(
    host: &str,
    port: u16,
    allow_blocked: bool,
    operator: &OperatorNetPolicy,
) -> Result<TcpStream, ConnectError> {
    if port == 0 {
        return Err(ConnectError::Blocked(
            "port 0 is not permitted for outbound egress".into(),
        ));
    }

    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let addrs: Vec<SocketAddr> = timeout_at(deadline, lookup_host((host, port)))
        .await
        .map_err(|_| ConnectError::Timeout(format!("DNS lookup timed out for '{host}:{port}'")))?
        .map_err(|err| ConnectError::Resolve(format!("DNS lookup failed for '{host}': {err}")))?
        .collect();

    if addrs.is_empty() {
        return Err(ConnectError::Resolve(format!(
            "DNS lookup returned no addresses for '{host}'"
        )));
    }

    if !allow_blocked {
        for addr in &addrs {
            if !operator.permits_ip(addr.ip()) {
                return Err(ConnectError::Blocked(format!(
                    "blocked SSRF connection to '{host}' (resolved to disallowed address {})",
                    addr.ip()
                )));
            }
        }
    }

    let mut last_err: Option<std::io::Error> = None;
    for addr in addrs {
        match timeout_at(deadline, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) => last_err = Some(err),
            Err(_) => {
                return Err(ConnectError::Timeout(format!(
                    "timed out connecting to '{host}:{port}'"
                )));
            }
        }
    }

    Err(ConnectError::Io(format!(
        "failed connecting to '{host}:{port}': {}",
        last_err.map_or_else(|| "no reachable addresses".into(), |e| e.to_string())
    )))
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use super::*;

    #[test]
    fn blocks_private_loopback_metadata_cgnat_nat64_and_tunneling_ips()
    -> Result<(), Box<dyn std::error::Error>> {
        for raw in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.168.1.1",
            "100.64.0.1",
            "198.18.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "::1",
            "64:ff9b::169.254.169.254",
            "64:ff9b:1::10.0.0.1",
            "::ffff:127.0.0.1",
            "::ffff:0:10.0.0.1",
            "2001::1",
            "2002:7f00:0001::1",
            "fc00::1",
            "fe80::1",
        ] {
            let ip: IpAddr = raw.parse()?;
            assert!(is_blocked_ip(ip), "expected {raw} to be blocked");
        }
        Ok(())
    }

    #[tokio::test]
    async fn resolve_and_connect_blocks_loopback_and_port_zero() {
        let none = OperatorNetPolicy::default();
        let err = resolve_and_connect("127.0.0.1", 80, &none).await;
        assert!(matches!(err, Err(ConnectError::Blocked(_))));

        let port0 = resolve_and_connect("1.1.1.1", 0, &none).await;
        assert!(matches!(port0, Err(ConnectError::Blocked(_))));
    }

    #[tokio::test]
    async fn operator_cidr_unblocks_only_the_listed_loopback_host()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let allowed = OperatorNetPolicy {
            allowed_cidrs: vec!["127.0.0.1".parse()?],
            extra_connect_ports: vec![],
        };
        assert!(
            resolve_and_connect("127.0.0.1", port, &allowed)
                .await
                .is_ok()
        );
        let other = OperatorNetPolicy {
            allowed_cidrs: vec!["10.0.0.0/8".parse()?],
            extra_connect_ports: vec![],
        };
        assert!(matches!(
            resolve_and_connect("127.0.0.1", port, &other).await,
            Err(ConnectError::Blocked(_))
        ));
        Ok(())
    }
}
