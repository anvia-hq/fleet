use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use fleet_agent::proxy_bridge::GUEST_PROXY_LISTEN_PORT;
use fleet_agent::{AgentState, SessionOutcome, init, serve_stream};
use tokio::net::UnixListener;
use tokio::sync::{Semaphore, watch};
use tracing::{error, info, warn};

const MAX_CONCURRENT_SESSIONS: usize = 64;
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

#[derive(Debug, Parser)]
#[command(name = "fleet-agent", about = "Guest PID 1 control plane agent")]
struct Args {
    /// Unix socket path to serve fleet-proto RPC on (host/dev transport).
    #[arg(long, conflicts_with = "vsock_port")]
    unix_socket: Option<PathBuf>,

    /// Linux `AF_VSOCK` port to listen on inside a guest microVM (default control port: 5000).
    #[arg(long, conflicts_with = "unix_socket")]
    vsock_port: Option<u32>,

    /// Optional `virtiofs` tag to mount at `/workspace` on boot.
    #[arg(long)]
    workspace_tag: Option<String>,

    /// Optional host `AF_VSOCK` port to forward guest `127.0.0.1:18080` egress proxy traffic to.
    #[arg(long)]
    proxy_vsock_port: Option<u32>,

    /// Guest loopback TCP port for the local proxy bridge (default: 18080).
    #[arg(long, default_value_t = GUEST_PROXY_LISTEN_PORT)]
    proxy_listen_port: u16,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let mounted_workspace = init::bootstrap_pid1(args.workspace_tag.as_deref())?;
    init::spawn_zombie_reaper();

    let mut state = AgentState::new();
    if let Some(ws) = mounted_workspace {
        state = state.with_default_cwd(ws);
    }
    let state = Arc::new(state);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    #[cfg(target_os = "linux")]
    let _proxy_task = if let Some(proxy_port) = args.proxy_vsock_port {
        let (_, task) = fleet_agent::proxy_bridge::spawn_tcp_to_vsock_proxy_bridge(
            args.proxy_listen_port,
            proxy_port,
            shutdown_rx.clone(),
        )
        .await?;
        Some(task)
    } else {
        None
    };

    #[cfg(not(target_os = "linux"))]
    if args.proxy_vsock_port.is_some() {
        return Err("--proxy-vsock-port is only supported on Linux microVM guests".into());
    }

    let result = match (args.unix_socket, args.vsock_port) {
        (Some(unix_socket), None) => serve_unix(unix_socket, state, shutdown_tx, shutdown_rx).await,
        (None, Some(vsock_port)) => serve_vsock(vsock_port, state, shutdown_tx, shutdown_rx).await,
        _ => Err("provide either --unix-socket <path> or --vsock-port <port>".into()),
    };

    init::poweroff_if_pid1();
    result
}

async fn serve_unix(
    unix_socket: PathBuf,
    state: Arc<AgentState>,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = unix_socket.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    match tokio::fs::remove_file(&unix_socket).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    let listener = UnixListener::bind(&unix_socket)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&unix_socket, std::fs::Permissions::from_mode(0o600)).await?;
    }
    info!(socket = %unix_socket.display(), "fleet-agent listening on unix socket");

    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_SESSIONS));

    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        #[cfg(unix)]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT, shutting down");
                break;
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down");
                break;
            }
        };

        #[cfg(not(unix))]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                break;
            }
        };

        match accept_res {
            Ok((stream, _)) => {
                let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                    warn!("agent session concurrency limit reached; dropping unix connection");
                    continue;
                };
                spawn_session(stream, Arc::clone(&state), shutdown_tx.clone(), permit);
            }
            Err(err) => {
                warn!(error = %err, "transient unix accept error; backing off");
                tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
            }
        }
    }

    let _ = tokio::fs::remove_file(&unix_socket).await;
    Ok(())
}

#[cfg(target_os = "linux")]
async fn serve_vsock(
    vsock_port: u32,
    state: Arc<AgentState>,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    use tokio_vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockAddr, VsockListener};

    let listener = VsockListener::bind(VsockAddr::new(VMADDR_CID_ANY, vsock_port))?;
    info!(vsock_port, "fleet-agent listening on AF_VSOCK");

    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_SESSIONS));
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT, shutting down");
                break;
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down");
                break;
            }
        };

        match accept_res {
            Ok((stream, peer)) => {
                // SECURITY: Only accept control plane RPC connections originating from the host
                // hypervisor (CID 2), rejecting guest-local vsock loopback spoofing.
                if peer.cid() != VMADDR_CID_HOST {
                    warn!(
                        peer_cid = peer.cid(),
                        "rejected non-host AF_VSOCK connection"
                    );
                    continue;
                }
                let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                    warn!("agent session concurrency limit reached; dropping vsock connection");
                    continue;
                };
                spawn_session(stream, Arc::clone(&state), shutdown_tx.clone(), permit);
            }
            Err(err) => {
                warn!(error = %err, "transient vsock accept error; backing off");
                tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
            }
        }
    }

    Ok(())
}

#[cfg(not(target_os = "linux"))]
async fn serve_vsock(
    _vsock_port: u32,
    _state: Arc<AgentState>,
    _shutdown_tx: watch::Sender<bool>,
    _shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    Err("--vsock-port is only supported on Linux microVM guests".into())
}

fn spawn_session<S>(
    stream: S,
    state: Arc<AgentState>,
    shutdown_tx: watch::Sender<bool>,
    permit: tokio::sync::OwnedSemaphorePermit,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let _permit = permit;
        match serve_stream(stream, state).await {
            Ok(SessionOutcome::ShutdownRequested) => {
                info!("shutdown requested by host");
                let _ = shutdown_tx.send(true);
            }
            Ok(SessionOutcome::Closed) => {}
            Err(err) => {
                error!(error = %err, "agent session error");
            }
        }
    });
}
