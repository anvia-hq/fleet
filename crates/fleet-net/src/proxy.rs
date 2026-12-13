use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::{CoreError, EgressPolicy, OperatorNetPolicy, SecretBinding};
#[cfg(test)]
use rustls::pki_types::CertificateDer;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tracing::{debug, warn};

use crate::http::{
    HttpError, HttpRequestHead, determine_body_framing, format_host_header, parse_host_port,
    parse_http_proxy_target, read_http_head, read_request_body, validate_mitm_inner_target,
};
use crate::policy::is_egress_allowed;
use crate::secrets::{ResponseScrubber, SecretPolicyError, SecretVault};
use crate::ssrf::ConnectError;
use crate::tls::{SandboxCa, build_upstream_tls_connector};

const MAX_CONCURRENT_CONNS: usize = 256;
const WRITE_TIMEOUT: Duration = Duration::from_secs(15);
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const RESPONSE_IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Raw `CONNECT` tunnels and WebSocket upgrades live as long as bytes keep flowing; they are
/// reaped after this much silence.
const DEFAULT_TUNNEL_IDLE_TIMEOUT: Duration = Duration::from_secs(900);
/// Once one side of a tunnel closes, bound how long we wait for the remaining peer to drain or
/// close so half-closed keep-alive sockets cannot pin proxy permits for the full idle window.
const HALF_CLOSE_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);
const DEFAULT_ALLOWED_CONNECT_PORT: u16 = 443;

/// Configuration for a per-sandbox host-mediated egress proxy.
pub struct ProxyConfig {
    pub egress: EgressPolicy,
    pub secrets: Vec<SecretBinding>,
    pub vault: SecretVault,
    /// Operator-controlled exceptions (internal CIDRs, extra `CONNECT` ports); see ADR 0009.
    pub operator: OperatorNetPolicy,
    /// Close raw tunnels and WebSocket upgrades after this long without traffic in either direction.
    pub tunnel_idle_timeout: Duration,
    #[cfg(test)]
    pub(crate) allow_private_upstreams_for_tests: bool,
    #[cfg(test)]
    pub(crate) allow_any_connect_port_for_tests: bool,
    #[cfg(test)]
    pub(crate) extra_upstream_roots: Vec<CertificateDer<'static>>,
}

impl ProxyConfig {
    #[must_use]
    pub fn new(egress: EgressPolicy, secrets: Vec<SecretBinding>, vault: SecretVault) -> Self {
        Self {
            egress,
            secrets,
            vault,
            operator: OperatorNetPolicy::default(),
            tunnel_idle_timeout: DEFAULT_TUNNEL_IDLE_TIMEOUT,
            #[cfg(test)]
            allow_private_upstreams_for_tests: false,
            #[cfg(test)]
            allow_any_connect_port_for_tests: false,
            #[cfg(test)]
            extra_upstream_roots: Vec::new(),
        }
    }
}

struct ProxyState {
    egress: EgressPolicy,
    secrets: Vec<SecretBinding>,
    vault: SecretVault,
    ca: Option<SandboxCa>,
    upstream_tls: Option<TlsConnector>,
    operator: OperatorNetPolicy,
    tunnel_idle_timeout: Duration,
    #[cfg(test)]
    allow_private_upstreams_for_tests: bool,
    #[cfg(test)]
    allow_any_connect_port_for_tests: bool,
}

/// Host-side HTTP/HTTPS egress proxy enforcing domain allowlists, connect-time SSRF
/// blocking, strict RFC 9112 framing, and placeholder-based HTTPS header secret injection
/// with streaming response redaction (ADR 0006).
pub struct EgressProxy {
    addr: SocketAddr,
    ca_cert_pem: Option<String>,
    shutdown_tx: watch::Sender<bool>,
    accept_task: JoinHandle<()>,
}

impl EgressProxy {
    /// Binds an ephemeral loopback listener (`127.0.0.1:0`) and starts serving proxy requests.
    pub async fn start(config: ProxyConfig) -> Result<Self, CoreError> {
        let (ca, upstream_tls) = if !config.secrets.is_empty() {
            let ca = SandboxCa::generate_async().await?;
            #[cfg(test)]
            let extra_roots: &[CertificateDer<'static>] = &config.extra_upstream_roots;
            #[cfg(not(test))]
            let extra_roots: &[rustls::pki_types::CertificateDer<'static>] = &[];
            let upstream = build_upstream_tls_connector(extra_roots)?;
            (Some(ca), Some(upstream))
        } else {
            (None, None)
        };
        let ca_cert_pem = ca.as_ref().map(|c| c.ca_cert_pem().to_string());

        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|err| {
            CoreError::Network(format!("failed binding host egress proxy listener: {err}"))
        })?;
        let addr = listener
            .local_addr()
            .map_err(|err| CoreError::Network(format!("failed reading proxy local addr: {err}")))?;

        let state = Arc::new(ProxyState {
            egress: config.egress,
            secrets: config.secrets,
            vault: config.vault,
            ca,
            upstream_tls,
            operator: config.operator,
            tunnel_idle_timeout: config.tunnel_idle_timeout,
            #[cfg(test)]
            allow_private_upstreams_for_tests: config.allow_private_upstreams_for_tests,
            #[cfg(test)]
            allow_any_connect_port_for_tests: config.allow_any_connect_port_for_tests,
        });

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let conn_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNS));

        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _peer)) => {
                                let Ok(permit) = Arc::clone(&conn_semaphore).try_acquire_owned() else {
                                    warn!("egress proxy connection limit reached; rejecting client");
                                    let mut stream = stream;
                                    let _ = write_http_error(
                                        &mut stream,
                                        "503 Service Unavailable",
                                        "proxy concurrency limit exceeded",
                                    ).await;
                                    continue;
                                };
                                let state = Arc::clone(&state);
                                let mut conn_shutdown = shutdown_rx.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    tokio::select! {
                                        res = handle_client(stream, &state) => {
                                            if let Err(err) = res {
                                                debug!(error = %err, "proxy client connection ended");
                                            }
                                        }
                                        _ = conn_shutdown.changed() => {
                                            debug!("proxy client task cancelled by shutdown");
                                        }
                                    }
                                });
                            }
                            Err(err) => {
                                warn!(error = %err, "transient egress proxy accept error; backing off");
                                tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            addr,
            ca_cert_pem,
            shutdown_tx,
            accept_task,
        })
    }

    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    #[must_use]
    pub fn proxy_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    #[must_use]
    pub fn ca_cert_pem(&self) -> Option<&str> {
        self.ca_cert_pem.as_deref()
    }

    /// Gracefully signals the accept loop and all active client handlers to terminate.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = timeout(Duration::from_secs(2), self.accept_task).await;
    }
}

async fn handle_client(mut client: TcpStream, state: &ProxyState) -> Result<(), String> {
    let Some((head, body_prefix)) = (match read_http_head(&mut client).await {
        Ok(res) => res,
        Err(err) => {
            write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
            return Ok(());
        }
    }) else {
        return Ok(());
    };

    if head.method.eq_ignore_ascii_case("CONNECT") {
        if !body_prefix.is_empty() {
            write_http_error(
                &mut client,
                "400 Bad Request",
                "unexpected request body on CONNECT",
            )
            .await?;
            return Ok(());
        }
        handle_connect(client, &head, state).await
    } else {
        handle_http_forward(client, &head, body_prefix, state).await
    }
}

async fn handle_http_forward(
    mut client: TcpStream,
    head: &HttpRequestHead,
    body_prefix: Vec<u8>,
    state: &ProxyState,
) -> Result<(), String> {
    let (host, port, origin_path) = match parse_http_proxy_target(head) {
        Ok(parsed) => parsed,
        Err(err) => {
            write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
            return Ok(());
        }
    };

    if !is_egress_allowed(&state.egress, &host) {
        write_http_error(
            &mut client,
            "403 Forbidden",
            &format!("egress to host '{host}' is denied by sandbox policy"),
        )
        .await?;
        return Ok(());
    }

    let websocket = is_websocket_upgrade(head);
    if websocket && !state.secrets.is_empty() {
        write_http_error(
            &mut client,
            "403 Forbidden",
            "WebSocket upgrades are not available to sandboxes with secret bindings",
        )
        .await?;
        return Ok(());
    }

    let framing = match determine_body_framing(head) {
        Ok(f) => f,
        Err(err) => {
            write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
            return Ok(());
        }
    };

    let body = match read_request_body(&mut client, framing, body_prefix).await {
        Ok(b) => b,
        Err(err) => {
            write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
            return Ok(());
        }
    };
    if websocket && !body.is_empty() {
        write_http_error(
            &mut client,
            "400 Bad Request",
            "WebSocket upgrade requests must not carry a body",
        )
        .await?;
        return Ok(());
    }

    // Plaintext HTTP MUST NEVER carry or substitute secret placeholders (ADR 0006).
    let (outbound_bytes, _) =
        match build_outbound_request(head, &origin_path, &host, port, 80, &body, state, false) {
            Ok(req) => req,
            Err(err) => {
                write_http_error(&mut client, "403 Forbidden", &err.to_string()).await?;
                return Ok(());
            }
        };

    let mut upstream = match connect_upstream(&host, port, state).await {
        Ok(stream) => stream,
        Err(err) => {
            let (status, msg) = connect_error_to_http(&err);
            write_http_error(&mut client, status, &msg).await?;
            return Ok(());
        }
    };

    let outbound_bytes = if websocket {
        with_upgrade_headers(outbound_bytes)
    } else {
        outbound_bytes
    };

    timeout(WRITE_TIMEOUT, upstream.write_all(&outbound_bytes))
        .await
        .map_err(|_| "timed out writing upstream HTTP request".to_string())?
        .map_err(|e| e.to_string())?;
    timeout(WRITE_TIMEOUT, upstream.flush())
        .await
        .map_err(|_| "timed out flushing upstream HTTP request".to_string())?
        .map_err(|e| e.to_string())?;

    if websocket {
        // The upstream's 101 (or error) response flows through the relay untouched; plaintext
        // traffic here can never contain substituted secrets because none are bound.
        relay_with_idle_timeout(&mut client, &mut upstream, state.tunnel_idle_timeout).await;
        return Ok(());
    }

    copy_upstream_response(&mut upstream, &mut client, None).await?;
    Ok(())
}

fn is_websocket_upgrade(head: &HttpRequestHead) -> bool {
    let header_has = |name: &str, token: &str| {
        head.headers.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case(name)
                && v.split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    };
    header_has("upgrade", "websocket") && header_has("connection", "upgrade")
}

/// `build_outbound_request` always closes the head with `Connection: close`; a WebSocket handshake
/// needs the upgrade headers instead.
fn with_upgrade_headers(mut outbound: Vec<u8>) -> Vec<u8> {
    const CLOSE_TAIL: &[u8] = b"Connection: close\r\n\r\n";
    if outbound.ends_with(CLOSE_TAIL) {
        outbound.truncate(outbound.len() - CLOSE_TAIL.len());
        outbound.extend_from_slice(b"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n");
    }
    outbound
}

async fn handle_connect(
    mut client: TcpStream,
    head: &HttpRequestHead,
    state: &ProxyState,
) -> Result<(), String> {
    let (host, port) = match parse_host_port(&head.target, DEFAULT_ALLOWED_CONNECT_PORT) {
        Ok(parsed) => parsed,
        Err(err) => {
            write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
            return Ok(());
        }
    };

    if !is_connect_port_allowed(port, state) {
        write_http_error(
            &mut client,
            "403 Forbidden",
            &format!("CONNECT port {port} is not permitted for this sandbox"),
        )
        .await?;
        return Ok(());
    }

    // Verify CONNECT Host header (if present) agrees with CONNECT authority.
    if let Err(err) = crate::http::verify_host_header_matches(head, &host, port, 443) {
        write_http_error(&mut client, err.status_line(), &err.to_string()).await?;
        return Ok(());
    }

    if !is_egress_allowed(&state.egress, &host) {
        write_http_error(
            &mut client,
            "403 Forbidden",
            &format!("egress to host '{host}' is denied by sandbox policy"),
        )
        .await?;
        return Ok(());
    }

    let upstream_tcp = match connect_upstream(&host, port, state).await {
        Ok(stream) => stream,
        Err(err) => {
            let (status, msg) = connect_error_to_http(&err);
            write_http_error(&mut client, status, &msg).await?;
            return Ok(());
        }
    };

    timeout(
        WRITE_TIMEOUT,
        client.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n"),
    )
    .await
    .map_err(|_| "timed out sending CONNECT 200".to_string())?
    .map_err(|e| e.to_string())?;
    timeout(WRITE_TIMEOUT, client.flush())
        .await
        .map_err(|_| "timed out flushing CONNECT 200".to_string())?
        .map_err(|e| e.to_string())?;

    if let (Some(ca), Some(upstream_tls)) = (&state.ca, &state.upstream_tls) {
        let server_cfg = ca
            .server_config_for_host_async(&host)
            .await
            .map_err(|e| e.to_string())?;
        let acceptor = TlsAcceptor::from(server_cfg);
        let mut client_tls = timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(client))
            .await
            .map_err(|_| "client TLS handshake timed out".to_string())?
            .map_err(|e| format!("client TLS handshake failed: {e}"))?;

        let server_name = ServerName::try_from(host.clone())
            .map_err(|e| format!("invalid TLS server name '{host}': {e}"))?;
        let mut upstream_stream = timeout(
            TLS_HANDSHAKE_TIMEOUT,
            upstream_tls.connect(server_name, upstream_tcp),
        )
        .await
        .map_err(|_| "upstream TLS handshake timed out".to_string())?
        .map_err(|e| format!("upstream TLS handshake failed for '{host}': {e}"))?;

        let Some((inner_head, body_prefix)) = (match read_http_head(&mut client_tls).await {
            Ok(res) => res,
            Err(err) => {
                write_http_error(&mut client_tls, err.status_line(), &err.to_string()).await?;
                return Ok(());
            }
        }) else {
            return Ok(());
        };

        let origin_path = match validate_mitm_inner_target(&inner_head, &host, port) {
            Ok(path) => path,
            Err(err) => {
                write_http_error(&mut client_tls, err.status_line(), &err.to_string()).await?;
                return Ok(());
            }
        };

        let framing = match determine_body_framing(&inner_head) {
            Ok(f) => f,
            Err(err) => {
                write_http_error(&mut client_tls, err.status_line(), &err.to_string()).await?;
                return Ok(());
            }
        };

        let body = match read_request_body(&mut client_tls, framing, body_prefix).await {
            Ok(b) => b,
            Err(err) => {
                write_http_error(&mut client_tls, err.status_line(), &err.to_string()).await?;
                return Ok(());
            }
        };

        let (outbound_bytes, injected_secret) = match build_outbound_request(
            &inner_head,
            &origin_path,
            &host,
            port,
            443,
            &body,
            state,
            true,
        ) {
            Ok(req) => req,
            Err(err) => {
                write_http_error(&mut client_tls, "403 Forbidden", &err.to_string()).await?;
                return Ok(());
            }
        };

        timeout(WRITE_TIMEOUT, upstream_stream.write_all(&outbound_bytes))
            .await
            .map_err(|_| "timed out writing upstream HTTPS request".to_string())?
            .map_err(|e| e.to_string())?;
        timeout(WRITE_TIMEOUT, upstream_stream.flush())
            .await
            .map_err(|_| "timed out flushing upstream HTTPS request".to_string())?
            .map_err(|e| e.to_string())?;

        let scrubber = if injected_secret {
            let patterns = state
                .vault
                .scrub_patterns_for_bindings(&state.secrets)
                .map_err(|e| e.to_string())?;
            Some(ResponseScrubber::new(patterns))
        } else {
            None
        };

        copy_upstream_response(&mut upstream_stream, &mut client_tls, scrubber).await?;
    } else {
        let mut upstream_tcp = upstream_tcp;
        relay_with_idle_timeout(&mut client, &mut upstream_tcp, state.tunnel_idle_timeout).await;
    }
    Ok(())
}

/// Constructs a canonical HTTP/1.1 outbound request:
/// - Strips `Transfer-Encoding`, `Proxy-Connection`, `Connection`, `Host`, and client `Content-Length`
/// - Emits a single canonical `Host` header, `Connection: close`, and single `Content-Length`
/// - Rejects ANY secret placeholder in plaintext HTTP, URL targets, or request bodies
/// - On HTTPS (`is_https = true`), substitutes secret placeholders strictly in headers for
///   allowlisted hosts, and strips `Accept-Encoding` when any secret was substituted so
///   compressed responses cannot hide reflected secrets from `ResponseScrubber`.
#[allow(clippy::too_many_arguments)]
fn build_outbound_request(
    head: &HttpRequestHead,
    origin_path: &str,
    host: &str,
    port: u16,
    default_port: u16,
    body: &[u8],
    state: &ProxyState,
    is_https: bool,
) -> Result<(Vec<u8>, bool), SecretPolicyError> {
    if !is_https {
        state.vault.reject_placeholders_in_str(
            origin_path,
            &state.secrets,
            "plaintext HTTP URL",
        )?;
        for (_, val) in &head.headers {
            state
                .vault
                .reject_placeholders_in_str(val, &state.secrets, "plaintext HTTP header")?;
        }
        state
            .vault
            .reject_placeholders_in_bytes(body, &state.secrets, "plaintext HTTP body")?;
    } else {
        // Even over HTTPS, secrets are NEVER substituted into URL paths/queries or bodies (ADR 0006).
        state
            .vault
            .reject_placeholders_in_str(origin_path, &state.secrets, "URL path/query")?;
        state
            .vault
            .reject_placeholders_in_bytes(body, &state.secrets, "request body")?;
    }

    let mut processed_headers: Vec<(String, String)> = Vec::with_capacity(head.headers.len());
    let mut injected_any_secret = false;

    for (name, value) in &head.headers {
        if is_hop_by_hop_or_managed_header(name) {
            if is_https {
                state.vault.reject_placeholders_in_str(
                    value,
                    &state.secrets,
                    "hop-by-hop HTTP header",
                )?;
            }
            continue;
        }
        if is_https {
            let (checked_val, substituted) =
                state
                    .vault
                    .inspect_and_substitute_header(host, value, &state.secrets)?;
            if substituted {
                injected_any_secret = true;
            }
            processed_headers.push((name.clone(), checked_val));
        } else {
            processed_headers.push((name.clone(), value.clone()));
        }
    }

    let mut out = Vec::with_capacity(512 + body.len());
    out.extend_from_slice(
        format!("{} {} {}\r\n", head.method, origin_path, head.version).as_bytes(),
    );
    let canonical_host = format_host_header(host, port, default_port);
    out.extend_from_slice(format!("Host: {canonical_host}\r\n").as_bytes());

    for (name, value) in processed_headers {
        // Strip client Accept-Encoding on secret-bearing requests so upstream responses stay
        // uncompressed and fully inspectable by ResponseScrubber.
        if injected_any_secret && name.eq_ignore_ascii_case("accept-encoding") {
            continue;
        }
        out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }
    if injected_any_secret {
        out.extend_from_slice(b"Accept-Encoding: identity\r\n");
    }
    if !body.is_empty()
        || head.headers.iter().any(|(k, _)| {
            k.eq_ignore_ascii_case("content-length") || k.eq_ignore_ascii_case("transfer-encoding")
        })
    {
        out.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    }
    out.extend_from_slice(b"Connection: close\r\n\r\n");
    out.extend_from_slice(body);

    Ok((out, injected_any_secret))
}

fn is_hop_by_hop_or_managed_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("connection")
        || name.eq_ignore_ascii_case("keep-alive")
        || name.eq_ignore_ascii_case("proxy-authenticate")
        || name.eq_ignore_ascii_case("proxy-authorization")
        || name.eq_ignore_ascii_case("proxy-connection")
        || name.eq_ignore_ascii_case("te")
        || name.eq_ignore_ascii_case("trailer")
        || name.eq_ignore_ascii_case("transfer-encoding")
        || name.eq_ignore_ascii_case("upgrade")
        || name.eq_ignore_ascii_case("content-length")
        || name.eq_ignore_ascii_case("host")
}

async fn copy_upstream_response<R, W>(
    upstream: &mut R,
    client: &mut W,
    mut scrubber: Option<ResponseScrubber>,
) -> Result<(), String>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buf = [0u8; 8192];
    loop {
        let n = timeout(RESPONSE_IO_TIMEOUT, upstream.read(&mut buf))
            .await
            .map_err(|_| "timed out reading upstream response".to_string())?
            .map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        let to_send = match &mut scrubber {
            Some(s) => s.push_chunk(&buf[..n]),
            None => buf[..n].to_vec(),
        };
        if !to_send.is_empty() {
            timeout(WRITE_TIMEOUT, client.write_all(&to_send))
                .await
                .map_err(|_| "timed out writing response chunk to client".to_string())?
                .map_err(|e| e.to_string())?;
        }
    }
    if let Some(mut s) = scrubber {
        let tail = s.finish();
        if !tail.is_empty() {
            timeout(WRITE_TIMEOUT, client.write_all(&tail))
                .await
                .map_err(|_| "timed out writing final response chunk".to_string())?
                .map_err(|e| e.to_string())?;
        }
    }
    let _ = timeout(WRITE_TIMEOUT, client.flush()).await;
    let _ = timeout(WRITE_TIMEOUT, client.shutdown()).await;
    Ok(())
}

async fn connect_upstream(
    host: &str,
    port: u16,
    state: &ProxyState,
) -> Result<TcpStream, ConnectError> {
    #[cfg(test)]
    {
        crate::ssrf::resolve_and_connect_for_tests(
            host,
            port,
            state.allow_private_upstreams_for_tests,
            &state.operator,
        )
        .await
    }
    #[cfg(not(test))]
    {
        crate::ssrf::resolve_and_connect(host, port, &state.operator).await
    }
}

/// `CONNECT` is limited to 443 unless the sandbox opted into `Unrestricted` egress or the operator
/// listed extra ports. A sandbox with secret bindings stays on 443 because only that path is
/// TLS-terminated for placeholder substitution.
fn is_connect_port_allowed(port: u16, state: &ProxyState) -> bool {
    #[cfg(test)]
    {
        if state.allow_any_connect_port_for_tests {
            return port != 0;
        }
    }
    if port == DEFAULT_ALLOWED_CONNECT_PORT {
        return true;
    }
    if port == 0 || state.ca.is_some() {
        return false;
    }
    matches!(state.egress, EgressPolicy::Unrestricted)
        || state.operator.extra_connect_ports.contains(&port)
}

/// Writes and flushes `data`, giving up after `limit` so a peer that stopped reading cannot pin a
/// tunnel (and its connection permit) forever. Returns `false` on error or timeout.
async fn write_within<W: AsyncWrite + Unpin>(writer: &mut W, data: &[u8], limit: Duration) -> bool {
    timeout(limit, async {
        writer.write_all(data).await?;
        writer.flush().await
    })
    .await
    .is_ok_and(|result| result.is_ok())
}

/// Copies bytes both ways until both directions finish, an I/O error occurs, or neither side has
/// sent anything for `idle`. Activity in either direction resets the timer, so a WebSocket that
/// pings stays up indefinitely while a dead peer is reaped. Once one side closes, the remaining
/// direction uses `idle.min(HALF_CLOSE_IDLE_TIMEOUT)` so half-closed keep-alive tunnels release
/// their connection permits promptly.
async fn relay_with_idle_timeout<A, B>(a: &mut A, b: &mut B, idle: Duration)
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    relay_with_timeouts(a, b, idle, idle.min(HALF_CLOSE_IDLE_TIMEOUT)).await;
}

async fn relay_with_timeouts<A, B>(a: &mut A, b: &mut B, idle: Duration, half_close_idle: Duration)
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut buf_a = vec![0u8; 16 * 1024];
    let mut buf_b = vec![0u8; 16 * 1024];
    let (mut a_open, mut b_open) = (true, true);
    while a_open || b_open {
        let step_idle = if a_open && b_open {
            idle
        } else {
            half_close_idle
        };
        let deadline = tokio::time::sleep(step_idle);
        tokio::pin!(deadline);
        tokio::select! {
            read = a.read(&mut buf_a), if a_open => match read {
                Ok(0) => {
                    a_open = false;
                    let _ = timeout(WRITE_TIMEOUT, b.shutdown()).await;
                }
                Err(_) => return,
                Ok(n) => {
                    if !write_within(b, &buf_a[..n], step_idle).await {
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
                    if !write_within(a, &buf_b[..n], step_idle).await {
                        return;
                    }
                }
            },
            () = &mut deadline => return,
        }
    }
}

fn connect_error_to_http(err: &ConnectError) -> (&'static str, String) {
    match err {
        ConnectError::Blocked(msg) => ("403 Forbidden", msg.clone()),
        ConnectError::Timeout(msg) => ("504 Gateway Timeout", msg.clone()),
        ConnectError::Resolve(msg) | ConnectError::Io(msg) => ("502 Bad Gateway", msg.clone()),
    }
}

async fn write_http_error<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: &str,
    message: &str,
) -> Result<(), String> {
    let body = format!("{message}\n");
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = timeout(WRITE_TIMEOUT, stream.write_all(response.as_bytes())).await;
    let _ = timeout(WRITE_TIMEOUT, stream.flush()).await;
    let _ = timeout(WRITE_TIMEOUT, stream.shutdown()).await;
    Ok(())
}

#[allow(dead_code)]
const fn _assert_http_error_status_used(_: &HttpError) {}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::{ClientConfig, RootCertStore, ServerConfig};

    use super::*;

    async fn spawn_echo_http_server() -> Result<(SocketAddr, JoinHandle<()>), std::io::Error> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut req = vec![0u8; 8192];
                    let n = sock.read(&mut req).await.unwrap_or(0);
                    let echoed = String::from_utf8_lossy(&req[..n]).into_owned();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{echoed}",
                        echoed.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                });
            }
        });
        Ok((addr, task))
    }

    #[tokio::test]
    async fn enforces_egress_allowlist_blocks_plaintext_secrets_and_blocks_domain_fronting()
    -> Result<(), Box<dyn std::error::Error>> {
        let (upstream_addr, upstream_task) = spawn_echo_http_server().await?;
        let vault = SecretVault::new();
        let secret_binding = vault.register(
            "TEST_API_KEY",
            "sk-live-secret-9999",
            vec!["127.0.0.1".into()],
        )?;

        let mut cfg = ProxyConfig::new(
            EgressPolicy::Allowlist {
                hosts: vec!["127.0.0.1".into()],
            },
            vec![secret_binding.clone()],
            vault,
        );
        cfg.allow_private_upstreams_for_tests = true;
        let proxy = EgressProxy::start(cfg).await?;

        // 1. Plaintext HTTP without secrets to allowlisted host succeeds.
        let mut s1 = TcpStream::connect(proxy.addr()).await?;
        let req1 = format!(
            "GET http://127.0.0.1:{}/v1/ping HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n\r\n",
            upstream_addr.port(),
            upstream_addr.port()
        );
        s1.write_all(req1.as_bytes()).await?;
        let mut resp1 = String::new();
        s1.read_to_string(&mut resp1).await?;
        assert!(resp1.starts_with("HTTP/1.1 200 OK"));

        // 2. Plaintext HTTP containing a secret placeholder MUST be rejected (403) — never cleartext!
        let mut s2 = TcpStream::connect(proxy.addr()).await?;
        let req2 = format!(
            "GET http://127.0.0.1:{}/v1/data HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nAuthorization: Bearer {}\r\n\r\n",
            upstream_addr.port(),
            upstream_addr.port(),
            secret_binding.placeholder
        );
        s2.write_all(req2.as_bytes()).await?;
        let mut resp2 = String::new();
        s2.read_to_string(&mut resp2).await?;
        assert!(resp2.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(!resp2.contains("sk-live-secret-9999"));

        // 3. Domain fronting (Host != URI authority) MUST be rejected with 403.
        let mut s3 = TcpStream::connect(proxy.addr()).await?;
        let req3 = format!(
            "GET http://127.0.0.1:{}/v1/data HTTP/1.1\r\nHost: evil.attacker.test\r\n\r\n",
            upstream_addr.port()
        );
        s3.write_all(req3.as_bytes()).await?;
        let mut resp3 = String::new();
        s3.read_to_string(&mut resp3).await?;
        assert!(resp3.starts_with("HTTP/1.1 403 Forbidden"));

        // 4. CL + TE smuggling request MUST be rejected with 400.
        let mut s4 = TcpStream::connect(proxy.addr()).await?;
        let req4 = format!(
            "POST http://127.0.0.1:{}/v1 HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            upstream_addr.port(),
            upstream_addr.port()
        );
        s4.write_all(req4.as_bytes()).await?;
        let mut resp4 = String::new();
        s4.read_to_string(&mut resp4).await?;
        assert!(resp4.starts_with("HTTP/1.1 400 Bad Request"));

        // 5. Disallowed host MUST be rejected with 403.
        let mut s5 = TcpStream::connect(proxy.addr()).await?;
        s5.write_all(
            b"GET http://evil.example.com/steal HTTP/1.1\r\nHost: evil.example.com\r\n\r\n",
        )
        .await?;
        let mut resp5 = String::new();
        s5.read_to_string(&mut resp5).await?;
        assert!(resp5.starts_with("HTTP/1.1 403 Forbidden"));

        proxy.shutdown().await;
        upstream_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn blocks_ssrf_and_non_443_connect_ports_in_production_mode()
    -> Result<(), Box<dyn std::error::Error>> {
        let proxy = EgressProxy::start(ProxyConfig::new(
            EgressPolicy::Allowlist {
                hosts: vec!["127.0.0.1".into(), "example.com".into()],
            },
            Vec::new(),
            SecretVault::new(),
        ))
        .await?;

        // SSRF to loopback blocked even when allowlisted.
        let mut s1 = TcpStream::connect(proxy.addr()).await?;
        s1.write_all(b"GET http://127.0.0.1:80/admin HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await?;
        let mut resp1 = String::new();
        s1.read_to_string(&mut resp1).await?;
        assert!(resp1.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(resp1.contains("SSRF"));

        // Non-443 CONNECT port (e.g. SSH port 22) blocked.
        let mut s2 = TcpStream::connect(proxy.addr()).await?;
        s2.write_all(b"CONNECT example.com:22 HTTP/1.1\r\nHost: example.com:22\r\n\r\n")
            .await?;
        let mut resp2 = String::new();
        s2.read_to_string(&mut resp2).await?;
        assert!(resp2.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(resp2.contains("not permitted"));

        proxy.shutdown().await;
        Ok(())
    }

    async fn spawn_tcp_echo() -> Result<SocketAddr, std::io::Error> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 || sock.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Ok(addr)
    }

    fn loopback_operator() -> Result<OperatorNetPolicy, Box<dyn std::error::Error>> {
        Ok(OperatorNetPolicy {
            allowed_cidrs: vec!["127.0.0.1".parse()?],
            extra_connect_ports: vec![],
        })
    }

    async fn open_tunnel(
        proxy: &EgressProxy,
        target: SocketAddr,
    ) -> Result<(TcpStream, String), Box<dyn std::error::Error>> {
        let mut client = TcpStream::connect(proxy.addr()).await?;
        client
            .write_all(format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n").as_bytes())
            .await?;
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if client.read(&mut byte).await? == 0 {
                break;
            }
            head.push(byte[0]);
        }
        Ok((client, String::from_utf8_lossy(&head).into_owned()))
    }

    #[tokio::test]
    async fn unrestricted_egress_tunnels_arbitrary_ports_only_to_operator_allowed_internal_hosts()
    -> Result<(), Box<dyn std::error::Error>> {
        let echo = spawn_tcp_echo().await?;

        // Operator allows loopback: an Unrestricted sandbox may tunnel to a non-443 port.
        let mut cfg = ProxyConfig::new(EgressPolicy::Unrestricted, Vec::new(), SecretVault::new());
        cfg.operator = loopback_operator()?;
        let proxy = EgressProxy::start(cfg).await?;
        let (mut tunnel, head) = open_tunnel(&proxy, echo).await?;
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        tunnel.write_all(b"ping").await?;
        let mut got = [0u8; 4];
        tunnel.read_exact(&mut got).await?;
        assert_eq!(&got, b"ping");
        proxy.shutdown().await;

        // Without the operator exception, loopback stays blocked even when Unrestricted.
        let proxy = EgressProxy::start(ProxyConfig::new(
            EgressPolicy::Unrestricted,
            Vec::new(),
            SecretVault::new(),
        ))
        .await?;
        let (_c, head) = open_tunnel(&proxy, echo).await?;
        assert!(head.starts_with("HTTP/1.1 403"), "{head}");
        proxy.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn allowlist_mode_needs_operator_port_for_non_443_connect()
    -> Result<(), Box<dyn std::error::Error>> {
        let echo = spawn_tcp_echo().await?;
        let policy = || EgressPolicy::Allowlist {
            hosts: vec!["127.0.0.1".into()],
        };

        let mut cfg = ProxyConfig::new(policy(), Vec::new(), SecretVault::new());
        cfg.operator = loopback_operator()?;
        let proxy = EgressProxy::start(cfg).await?;
        let (_c, head) = open_tunnel(&proxy, echo).await?;
        assert!(head.starts_with("HTTP/1.1 403"), "port not listed: {head}");
        proxy.shutdown().await;

        let mut cfg = ProxyConfig::new(policy(), Vec::new(), SecretVault::new());
        cfg.operator = OperatorNetPolicy {
            allowed_cidrs: vec!["127.0.0.1".parse()?],
            extra_connect_ports: vec![echo.port()],
        };
        let proxy = EgressProxy::start(cfg).await?;
        let (_c, head) = open_tunnel(&proxy, echo).await?;
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        proxy.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn tunnels_outlive_a_fixed_deadline_while_active_and_close_when_idle()
    -> Result<(), Box<dyn std::error::Error>> {
        let echo = spawn_tcp_echo().await?;
        let mut cfg = ProxyConfig::new(EgressPolicy::Unrestricted, Vec::new(), SecretVault::new());
        cfg.operator = loopback_operator()?;
        cfg.tunnel_idle_timeout = Duration::from_millis(400);
        let proxy = EgressProxy::start(cfg).await?;
        let (mut tunnel, head) = open_tunnel(&proxy, echo).await?;
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");

        // 1.2s of traffic every 150ms is three idle timeouts long: activity keeps it open.
        for _ in 0..8 {
            tokio::time::sleep(Duration::from_millis(150)).await;
            tunnel.write_all(b"x").await?;
            let mut got = [0u8; 1];
            tunnel.read_exact(&mut got).await?;
        }

        // Silence beyond the idle timeout closes the tunnel.
        let mut rest = Vec::new();
        let closed = timeout(Duration::from_secs(3), tunnel.read_to_end(&mut rest)).await;
        assert!(closed.is_ok(), "idle tunnel was not closed");
        proxy.shutdown().await;
        Ok(())
    }

    async fn spawn_websocket_upstream() -> Result<SocketAddr, std::io::Error> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut byte = [0u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if !matches!(sock.read(&mut byte).await, Ok(1)) {
                            return;
                        }
                        head.push(byte[0]);
                    }
                    let text = String::from_utf8_lossy(&head).to_ascii_lowercase();
                    if !(text.contains("upgrade: websocket")
                        && text.contains("connection: upgrade"))
                    {
                        let _ = sock.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
                        return;
                    }
                    let _ = sock
                        .write_all(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
                        .await;
                    let mut buf = [0u8; 256];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 || sock.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Ok(addr)
    }

    #[tokio::test]
    async fn plaintext_websocket_upgrade_is_relayed_when_no_secrets_are_bound()
    -> Result<(), Box<dyn std::error::Error>> {
        let upstream = spawn_websocket_upstream().await?;
        let mut cfg = ProxyConfig::new(
            EgressPolicy::Allowlist {
                hosts: vec!["127.0.0.1".into()],
            },
            Vec::new(),
            SecretVault::new(),
        );
        cfg.operator = loopback_operator()?;
        let proxy = EgressProxy::start(cfg).await?;

        let mut client = TcpStream::connect(proxy.addr()).await?;
        client
            .write_all(
                format!(
                    "GET http://{upstream}/socket HTTP/1.1\r\nHost: {upstream}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
                )
                .as_bytes(),
            )
            .await?;
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            client.read_exact(&mut byte).await?;
            head.push(byte[0]);
        }
        assert!(String::from_utf8_lossy(&head).starts_with("HTTP/1.1 101"));
        client.write_all(b"frame").await?;
        let mut echoed = [0u8; 5];
        client.read_exact(&mut echoed).await?;
        assert_eq!(&echoed, b"frame");
        proxy.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn websocket_upgrade_is_refused_when_secrets_are_bound()
    -> Result<(), Box<dyn std::error::Error>> {
        let vault = SecretVault::new();
        let binding = SecretBinding {
            env_var: "TOKEN".into(),
            placeholder: "__FLEET_SECRET_ws__".into(),
            allowed_hosts: vec!["api.example.com".into()],
        };
        let proxy = EgressProxy::start(ProxyConfig::new(
            EgressPolicy::Allowlist {
                hosts: vec!["127.0.0.1".into()],
            },
            vec![binding],
            vault,
        ))
        .await?;
        let mut client = TcpStream::connect(proxy.addr()).await?;
        client
            .write_all(
                b"GET http://127.0.0.1:9/s HTTP/1.1\r\nHost: 127.0.0.1:9\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
            )
            .await?;
        let mut resp = String::new();
        client.read_to_string(&mut resp).await?;
        assert!(resp.starts_with("HTTP/1.1 403"), "{resp}");
        assert!(resp.contains("secret bindings"));
        proxy.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn https_mitm_substitutes_header_redacts_response_and_blocks_body_and_fronting()
    -> Result<(), Box<dyn std::error::Error>> {
        // 1. Create a local TLS upstream server for `localhost` that records what it receives
        //    AND attempts to echo it back in the response body (simulating reflection/error echo).
        let upstream_key = KeyPair::generate()?;
        let upstream_params = CertificateParams::new(vec!["localhost".into()])?;
        let upstream_cert = upstream_params.self_signed(&upstream_key)?;
        let upstream_cert_der = CertificateDer::from(upstream_cert.der().to_vec());
        let upstream_server_cfg =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(
                    vec![upstream_cert_der.clone()],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(upstream_key.serialize_der())),
                )?;
        let upstream_acceptor = TlsAcceptor::from(Arc::new(upstream_server_cfg));
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await?;
        let upstream_port = upstream_listener.local_addr()?.port();

        let captured_upstream_req = Arc::new(tokio::sync::Mutex::new(String::new()));
        let captured_clone = Arc::clone(&captured_upstream_req);

        let upstream_task = tokio::spawn(async move {
            while let Ok((tcp, _)) = upstream_listener.accept().await {
                let acceptor = upstream_acceptor.clone();
                let captured = Arc::clone(&captured_clone);
                tokio::spawn(async move {
                    if let Ok(mut tls) = acceptor.accept(tcp).await {
                        let mut buf = vec![0u8; 4096];
                        let n = tls.read(&mut buf).await.unwrap_or(0);
                        let req_text = String::from_utf8_lossy(&buf[..n]).into_owned();
                        *captured.lock().await = req_text.clone();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{req_text}",
                            req_text.len()
                        );
                        let _ = tls.write_all(resp.as_bytes()).await;
                        let _ = tls.flush().await;
                        let _ = tls.shutdown().await;
                    }
                });
            }
        });

        // 2. Start EgressProxy with secret bound to `localhost`.
        let vault = SecretVault::new();
        let binding = vault.register(
            "OPENAI_API_KEY",
            "sk-https-mitm-secret-777",
            vec!["localhost".into()],
        )?;
        let mut cfg = ProxyConfig::new(
            EgressPolicy::Allowlist {
                hosts: vec!["localhost".into()],
            },
            vec![binding.clone()],
            vault,
        );
        cfg.allow_private_upstreams_for_tests = true;
        cfg.allow_any_connect_port_for_tests = true;
        cfg.extra_upstream_roots = vec![upstream_cert_der];
        let proxy = EgressProxy::start(cfg).await?;

        let ca_pem = proxy.ca_cert_pem().ok_or("expected ephemeral CA PEM")?;
        let ca_der = {
            use rustls::pki_types::pem::PemObject;
            CertificateDer::from_pem_slice(ca_pem.as_bytes())?
        };
        let mut client_roots = RootCertStore::empty();
        client_roots.add(ca_der)?;
        let client_tls_cfg =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_root_certificates(client_roots)
                .with_no_client_auth();
        let client_connector = TlsConnector::from(Arc::new(client_tls_cfg));

        let open_mitm_tunnel = || async {
            let mut tcp = TcpStream::connect(proxy.addr()).await?;
            let connect_req = format!(
                "CONNECT localhost:{upstream_port} HTTP/1.1\r\nHost: localhost:{upstream_port}\r\n\r\n"
            );
            tcp.write_all(connect_req.as_bytes()).await?;
            let mut connect_resp = [0u8; 64];
            let n = tcp.read(&mut connect_resp).await?;
            assert!(
                String::from_utf8_lossy(&connect_resp[..n]).starts_with("HTTP/1.1 200"),
                "CONNECT failed"
            );
            let tls = client_connector
                .connect(ServerName::try_from("localhost".to_string())?, tcp)
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(tls)
        };

        // 3a. Valid HTTPS request with secret placeholder in Authorization header:
        //     - Upstream receives the REAL secret + Accept-Encoding: identity
        //     - Even when upstream echoes the secret back, ResponseScrubber REDACTS it!
        let mut tls = open_mitm_tunnel().await?;
        let inner_req = format!(
            "GET /v1/models HTTP/1.1\r\nHost: localhost:{upstream_port}\r\nAccept-Encoding: gzip\r\nAuthorization: Bearer {}\r\n\r\n",
            binding.placeholder
        );
        tls.write_all(inner_req.as_bytes()).await?;
        let mut body_resp = String::new();
        tls.read_to_string(&mut body_resp).await?;

        let upstream_seen = captured_upstream_req.lock().await.clone();
        assert!(upstream_seen.contains("Authorization: Bearer sk-https-mitm-secret-777"));
        assert!(upstream_seen.contains("Accept-Encoding: identity"));
        assert!(!upstream_seen.contains(&binding.placeholder));

        assert!(body_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(
            !body_resp.contains("sk-https-mitm-secret-777"),
            "reflected raw secret must be redacted from upstream response"
        );
        assert!(body_resp.contains("[REDACTED"));

        // 3b. Secret placeholder placed inside request BODY must be blocked with 403!
        let mut tls_body = open_mitm_tunnel().await?;
        let body_payload = format!("{{\"prompt\":\"{}\"}}", binding.placeholder);
        let bad_body_req = format!(
            "POST /v1/chat HTTP/1.1\r\nHost: localhost:{upstream_port}\r\nContent-Length: {}\r\n\r\n{body_payload}",
            body_payload.len()
        );
        tls_body.write_all(bad_body_req.as_bytes()).await?;
        let mut bad_body_resp = String::new();
        tls_body.read_to_string(&mut bad_body_resp).await?;
        assert!(bad_body_resp.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(!bad_body_resp.contains("sk-https-mitm-secret-777"));

        // 3c. HTTPS MITM domain fronting (inner Host != CONNECT authority) must be blocked with 403!
        let mut tls_front = open_mitm_tunnel().await?;
        let fronted_req = format!(
            "GET /v1/models HTTP/1.1\r\nHost: attacker.cdn.test:{upstream_port}\r\nAuthorization: Bearer {}\r\n\r\n",
            binding.placeholder
        );
        tls_front.write_all(fronted_req.as_bytes()).await?;
        let mut fronted_resp = String::new();
        tls_front.read_to_string(&mut fronted_resp).await?;
        assert!(fronted_resp.starts_with("HTTP/1.1 403 Forbidden"));

        proxy.shutdown().await;
        upstream_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn relay_half_close_timeout_reaps_silent_upstream_before_full_idle()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut client_side, mut relay_client) = tokio::io::duplex(1024);
        let (mut relay_upstream, _silent_upstream) = tokio::io::duplex(1024);

        client_side.write_all(b"hello").await?;
        drop(client_side);

        timeout(
            Duration::from_secs(1),
            relay_with_timeouts(
                &mut relay_client,
                &mut relay_upstream,
                Duration::from_secs(30),
                Duration::from_millis(50),
            ),
        )
        .await
        .map_err(|_| "relay waited for full idle timeout instead of half-close timeout")?;

        Ok(())
    }
}
