use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use fleet_server::bootstrap::{DriverKind, RuntimeOptions, build_runtime, spawn_reaper};
use fleet_server::{ServerConfig, ServerState, build_router};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "fleet-server",
    version,
    about = "Thin Axum HTTP/SSE API server over fleet-engine"
)]
struct Args {
    /// Address and port to listen on (non-loopback requires `--api-token`).
    #[arg(long, default_value = "127.0.0.1:7777", env = "FLEET_BIND")]
    bind: SocketAddr,

    /// VMM driver backend (`shim`, `libkrun`, `firecracker`, or `mock`).
    #[arg(long, value_enum, default_value_t = DriverKind::Shim, env = "FLEET_DRIVER")]
    driver: DriverKind,

    /// Data directory for SQLite WAL metadata, content-addressed storage, and ephemeral CAs.
    #[arg(long, env = "FLEET_HOME")]
    data_dir: Option<PathBuf>,

    /// Path to `fleet-shim` binary (used when `--driver shim`, `libkrun`, or `firecracker`).
    #[arg(long, env = "FLEET_SHIM_BIN")]
    shim_bin: Option<PathBuf>,

    /// Path to static Linux `fleet-agent` binary staged into guest rootfs (`--driver libkrun`).
    #[arg(long, env = "FLEET_AGENT_BIN")]
    agent_bin: Option<PathBuf>,

    /// Path to Firecracker binary (`--driver firecracker`, defaults to `firecracker` in PATH).
    #[arg(long, env = "FLEET_FIRECRACKER_BIN")]
    firecracker_bin: Option<PathBuf>,

    /// Path to uncompressed Linux kernel (`vmlinux`) for `--driver firecracker`.
    #[arg(long, env = "FLEET_FIRECRACKER_KERNEL")]
    firecracker_kernel: Option<PathBuf>,

    /// Optional initrd image for `--driver firecracker`.
    #[arg(long, env = "FLEET_FIRECRACKER_INITRD")]
    firecracker_initrd: Option<PathBuf>,

    /// Optional ext4 rootfs image for `--driver firecracker`.
    #[arg(long, env = "FLEET_FIRECRACKER_ROOTFS")]
    firecracker_rootfs: Option<PathBuf>,

    /// Runtime directory for per-VM shim Unix sockets.
    #[arg(long, env = "FLEET_RUN_DIR")]
    run_dir: Option<PathBuf>,

    /// Host directory root that HTTP `workspace_path` and `export` destinations must stay inside.
    #[arg(long, env = "FLEET_WORKSPACE_ROOT")]
    workspace_root: Option<PathBuf>,

    /// Bearer token required on all `/v1/*` routes (MANDATORY when binding non-loopback; prefer `FLEET_API_TOKEN` env var over CLI arg to avoid exposure in `ps`).
    #[arg(long, env = "FLEET_API_TOKEN")]
    api_token: Option<String>,

    /// Host environment variable names explicitly allowlisted for secret binding (repeatable).
    #[arg(long = "allow-secret-env")]
    allow_secret_envs: Vec<String>,

    /// Permit opt-in direct read-write workspace mounts over HTTP (disabled by default).
    #[arg(long)]
    allow_explicit_rw_mounts: bool,

    /// Explicitly enable or disable interactive Scalar API docs at `/docs` and `/openapi.json`
    /// (defaults to enabled on loopback binds and disabled on non-loopback binds).
    #[arg(
        long,
        env = "FLEET_ENABLE_DOCS",
        num_args = 0..=1,
        default_missing_value = "true",
        conflicts_with = "no_docs"
    )]
    enable_docs: Option<bool>,

    /// Disable `/docs` and `/openapi.json` even on loopback binds.
    #[arg(long, conflicts_with = "enable_docs")]
    no_docs: bool,

    /// Image used when `sandbox_create`/create requests omit `image`.
    #[arg(long, env = "FLEET_DEFAULT_IMAGE", default_value = "alpine:3.20")]
    default_image: String,

    /// Pull a missing image when a sandbox is created instead of failing with `image_not_found`.
    #[arg(long, env = "FLEET_AUTO_PULL_IMAGES")]
    auto_pull_images: bool,

    #[command(flatten)]
    network: fleet_server::bootstrap::NetworkArgs,

    /// Owner assumed for authenticated requests that omit `X-Fleet-Owner`, so single-owner API
    /// clients need no header. Requires `--api-token`; an explicit header always wins.
    #[arg(long, env = "FLEET_DEFAULT_OWNER")]
    default_owner: Option<String>,

    /// Interval in seconds for background TTL/idle reaping and crash reconciliation (0 disables).
    #[arg(long, default_value_t = 30)]
    reap_interval_secs: u64,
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

    let api_token = args.api_token.filter(|t| !t.trim().is_empty());
    if !args.bind.ip().is_loopback() && api_token.is_none() {
        return Err(
            "refusing to bind non-loopback address without --api-token / FLEET_API_TOKEN".into(),
        );
    }

    let default_owner = match args.default_owner.filter(|raw| !raw.trim().is_empty()) {
        Some(raw) => {
            if api_token.is_none() {
                return Err("--default-owner requires --api-token / FLEET_API_TOKEN".into());
            }
            Some(fleet_proto::OwnerId::new(raw)?)
        }
        None => None,
    };

    let workspace_root = match args.workspace_root {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };

    let runtime = build_runtime(RuntimeOptions {
        driver: args.driver,
        data_dir: args.data_dir,
        shim_bin: args.shim_bin,
        agent_bin: args.agent_bin,
        firecracker_bin: args.firecracker_bin,
        firecracker_kernel: args.firecracker_kernel,
        firecracker_initrd: args.firecracker_initrd,
        firecracker_rootfs: args.firecracker_rootfs,
        run_dir: args.run_dir,
        operator_net: args.network.operator_policy()?,
        auto_pull_images: args.auto_pull_images,
    })
    .await?;
    let engine = runtime.engine;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let enable_docs = resolve_enable_docs(args.bind, args.enable_docs, args.no_docs);

    let state = Arc::new(
        ServerState::new(ServerConfig {
            engine: Arc::clone(&engine),
            vault: runtime.vault,
            api_token,
            allowed_secret_envs: args.allow_secret_envs,
            workspace_root,
            allow_explicit_rw_mounts: args.allow_explicit_rw_mounts,
            allow_unrestricted_egress: args.network.allow_unrestricted_egress,
            default_image: args.default_image,
            default_owner,
            enable_docs,
        })?
        .with_shutdown(shutdown_rx.clone()),
    );

    let reaper_handle = spawn_reaper(Arc::clone(&engine), args.reap_interval_secs, shutdown_rx);

    let app = build_router(state);
    let listener = TcpListener::bind(args.bind).await?;
    let local_addr = listener.local_addr()?;
    info!(
        bind = %local_addr,
        driver = engine.driver_name(),
        docs = enable_docs,
        "fleet-server listening"
    );
    if enable_docs {
        info!(
            docs_url = format!("http://{local_addr}/docs"),
            openapi_url = format!("http://{local_addr}/openapi.json"),
            "Scalar API reference enabled"
        );
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_tx))
        .await?;

    if let Some(handle) = reaper_handle {
        let _ = handle.await;
    }
    Ok(())
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    #[cfg(unix)]
    {
        let sigint = tokio::signal::ctrl_c();
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {
                _ = sigint => {}
                _ = sigterm.recv() => {}
            }
        } else {
            let _ = sigint.await;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    info!("fleet-server shutting down");
    let _ = shutdown_tx.send(true);
}

fn resolve_enable_docs(bind: SocketAddr, enable_docs: Option<bool>, no_docs: bool) -> bool {
    if no_docs {
        false
    } else {
        enable_docs.unwrap_or_else(|| bind.ip().is_loopback())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_enable_docs_respects_loopback_default_and_explicit_overrides()
    -> Result<(), Box<dyn std::error::Error>> {
        let loopback: SocketAddr = "127.0.0.1:7777".parse()?;
        let remote: SocketAddr = "0.0.0.0:7777".parse()?;

        assert!(resolve_enable_docs(loopback, None, false));
        assert!(!resolve_enable_docs(loopback, Some(false), false));
        assert!(!resolve_enable_docs(loopback, None, true));
        assert!(resolve_enable_docs(loopback, Some(true), false));

        assert!(!resolve_enable_docs(remote, None, false));
        assert!(resolve_enable_docs(remote, Some(true), false));
        assert!(!resolve_enable_docs(remote, Some(false), false));
        assert!(!resolve_enable_docs(remote, None, true));
        Ok(())
    }

    #[test]
    fn cli_parses_enable_docs_bare_flag_explicit_false_and_no_docs()
    -> Result<(), Box<dyn std::error::Error>> {
        let bare = Args::try_parse_from(["fleet-server", "--enable-docs"])?;
        assert_eq!(bare.enable_docs, Some(true));
        assert!(!bare.no_docs);

        let explicit_false = Args::try_parse_from(["fleet-server", "--enable-docs=false"])?;
        assert_eq!(explicit_false.enable_docs, Some(false));
        assert!(!resolve_enable_docs(
            explicit_false.bind,
            explicit_false.enable_docs,
            explicit_false.no_docs
        ));

        let no_docs = Args::try_parse_from(["fleet-server", "--no-docs"])?;
        assert!(no_docs.no_docs);
        assert!(!resolve_enable_docs(
            no_docs.bind,
            no_docs.enable_docs,
            no_docs.no_docs
        ));

        let conflict = Args::try_parse_from(["fleet-server", "--enable-docs", "--no-docs"]);
        assert!(conflict.is_err());
        Ok(())
    }
}
