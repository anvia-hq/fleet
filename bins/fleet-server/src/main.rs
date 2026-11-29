use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use fleet_core::{CoreError, VmDriver};
use fleet_engine::{FleetEngine, SqliteSandboxStore, SystemClock};
use fleet_net::{HostNetworkDriver, SecretVault};
use fleet_server::{ServerConfig, ServerState, build_router};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::{MockVmDriver, ShimDriverConfig, ShimVmDriver, resolve_agent_binary};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ServerDriver {
    Shim,
    Libkrun,
    Firecracker,
    Mock,
}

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
    #[arg(long, value_enum, default_value_t = ServerDriver::Shim, env = "FLEET_DRIVER")]
    driver: ServerDriver,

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

    let data_dir = args.data_dir.unwrap_or_else(default_data_dir);
    let workspace_root = match args.workspace_root {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };

    let vm_driver: Arc<dyn VmDriver> = match args.driver {
        ServerDriver::Mock => Arc::new(MockVmDriver::new()),
        ServerDriver::Shim => {
            let binary = resolve_shim_binary(args.shim_bin)?;
            let run_dir = args.run_dir.unwrap_or_else(default_run_dir);
            Arc::new(ShimVmDriver::new(ShimDriverConfig::new(
                binary, run_dir, "mock",
            )))
        }
        ServerDriver::Libkrun => {
            let binary = resolve_shim_binary(args.shim_bin)?;
            let run_dir = args.run_dir.unwrap_or_else(default_run_dir);
            let mut cfg = ShimDriverConfig::new(binary, run_dir, "libkrun");
            if let Some(agent) = resolve_agent_binary(args.agent_bin) {
                cfg = cfg.with_agent_binary(agent);
            }
            Arc::new(ShimVmDriver::new(cfg))
        }
        ServerDriver::Firecracker => {
            let binary = resolve_shim_binary(args.shim_bin)?;
            let run_dir = args.run_dir.unwrap_or_else(default_run_dir);
            let cfg = ShimDriverConfig::new(binary, run_dir, "firecracker").with_firecracker(
                args.firecracker_bin,
                args.firecracker_kernel,
                args.firecracker_initrd,
                args.firecracker_rootfs,
            );
            Arc::new(ShimVmDriver::new(cfg))
        }
    };

    let vault = SecretVault::new();
    let store = Arc::new(SqliteSandboxStore::open(data_dir.join("state.db"))?);
    let storage = Arc::new(LocalStorageDriver::open(data_dir.join("store"))?);
    let network = Arc::new(HostNetworkDriver::new(
        vault.clone(),
        data_dir.join("certs"),
    ));
    let engine = Arc::new(
        FleetEngine::with_storage(vm_driver, store, storage, Arc::new(SystemClock))
            .with_network(network),
    );

    // Run immediate startup crash-recovery reconciliation (ADR 0005).
    match engine.reconcile(None).await {
        Ok(report) => {
            if !report.marked_failed.is_empty() || !report.reaped_expired.is_empty() {
                info!(
                    marked_failed = report.marked_failed.len(),
                    reaped_expired = report.reaped_expired.len(),
                    "startup reconciliation completed"
                );
            }
        }
        Err(err) => warn!(error = %err, "startup reconciliation failed"),
    }

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let state = Arc::new(
        ServerState::new(ServerConfig {
            engine: Arc::clone(&engine),
            vault,
            api_token,
            allowed_secret_envs: args.allow_secret_envs,
            workspace_root,
            allow_explicit_rw_mounts: args.allow_explicit_rw_mounts,
        })?
        .with_shutdown(shutdown_rx.clone()),
    );

    let reaper_handle = if args.reap_interval_secs > 0 {
        let engine_reap = Arc::clone(&engine);
        let interval = Duration::from_secs(args.reap_interval_secs);
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        match engine_reap.reconcile(None).await {
                            Ok(report) if !report.marked_failed.is_empty() || !report.reaped_expired.is_empty() => {
                                info!(
                                    marked_failed = report.marked_failed.len(),
                                    reaped_expired = report.reaped_expired.len(),
                                    "background reaper reconciled sandboxes"
                                );
                            }
                            Ok(_) => {}
                            Err(err) => warn!(error = %err, "background reaper error"),
                        }
                    }
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }))
    } else {
        None
    };

    let app = build_router(state);
    let listener = TcpListener::bind(args.bind).await?;
    info!(
        bind = %listener.local_addr()?,
        driver = engine.driver_name(),
        "fleet-server listening"
    );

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

fn default_data_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_DATA_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("fleet");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        if !home.trim().is_empty() {
            return PathBuf::from(home).join(".local/share/fleet");
        }
    }
    PathBuf::from(format!("/tmp/fleet-server-data-{}", user_slug()))
}

fn default_run_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        if !xdg.trim().is_empty() {
            let candidate = PathBuf::from(xdg).join("fleet");
            if candidate.as_os_str().len() <= 64 {
                return candidate;
            }
        }
    }
    PathBuf::from(format!("/tmp/fleet-server-{}", user_slug()))
}

fn user_slug() -> String {
    let raw = std::env::var("USER").unwrap_or_default();
    let mapped: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = mapped.trim_start_matches(|c: char| !c.is_ascii_alphanumeric());
    let slug: String = trimmed.chars().take(24).collect();
    if slug.is_empty() {
        "local".to_string()
    } else {
        slug
    }
}

fn resolve_shim_binary(explicit: Option<PathBuf>) -> Result<PathBuf, CoreError> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    let current = std::env::current_exe()
        .map_err(|err| CoreError::Driver(format!("unable to locate current executable: {err}")))?;
    let sibling = current
        .parent()
        .map(|dir| dir.join("fleet-shim"))
        .unwrap_or_else(|| PathBuf::from("fleet-shim"));
    Ok(sibling)
}
