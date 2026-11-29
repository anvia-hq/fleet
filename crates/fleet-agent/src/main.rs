use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use fleet_agent::{AgentState, SessionOutcome, init, serve_stream};
use tokio::net::UnixListener;
use tokio::sync::watch;
use tracing::{error, info};

#[derive(Debug, Parser)]
#[command(name = "fleet-agent", about = "Guest PID 1 control plane agent")]
struct Args {
    /// Unix socket path to serve fleet-proto RPC on (host/dev transport).
    #[arg(long)]
    unix_socket: PathBuf,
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
    init::bootstrap_pid1();

    if let Some(parent) = args.unix_socket.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    match tokio::fs::remove_file(&args.unix_socket).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    let listener = UnixListener::bind(&args.unix_socket)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&args.unix_socket, std::fs::Permissions::from_mode(0o600))
            .await?;
    }

    let state = Arc::new(AgentState::new());
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    info!(socket = %args.unix_socket.display(), "fleet-agent listening");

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
                info!("received interrupt signal, shutting down");
                break;
            }
        };

        match accept_res {
            Ok((stream, _)) => {
                let state = Arc::clone(&state);
                let shutdown_tx = shutdown_tx.clone();
                tokio::spawn(async move {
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
            Err(err) => {
                error!(error = %err, "accept error");
                break;
            }
        }
    }

    let _ = tokio::fs::remove_file(&args.unix_socket).await;
    Ok(())
}
