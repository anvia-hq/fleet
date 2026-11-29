use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use fleet_mcp::{McpServer, serve};
use fleet_proto::OwnerId;
use fleet_server::bootstrap::{DriverKind, RuntimeOptions, build_runtime, spawn_reaper, user_slug};
use fleet_server::{ServerConfig, ServerState, build_router};
use tokio::io::BufReader;
use tokio::sync::watch;
use tracing::info;

#[derive(Debug, Parser)]
#[command(
    name = "fleet-mcp",
    version,
    about = "Model Context Protocol (stdio) server exposing fleet sandboxes to coding agents"
)]
struct Args {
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

    /// Host directory that `workspace_path` and `sandbox_export` destinations must stay inside
    /// (defaults to the current directory).
    #[arg(long, env = "FLEET_WORKSPACE_ROOT")]
    workspace_root: Option<PathBuf>,

    /// Owner identity for every sandbox created in this session (defaults to sanitized `$USER`).
    #[arg(long, env = "FLEET_OWNER")]
    owner: Option<String>,

    /// Host environment variable names the agent may bind as secrets (repeatable; default none).
    #[arg(long = "allow-secret-env")]
    allow_secret_envs: Vec<String>,

    /// Permit `explicit_read_write` host workspace mounts (disabled by default).
    #[arg(long)]
    allow_explicit_rw_mounts: bool,

    /// Image used when `sandbox_create`/create requests omit `image`.
    #[arg(long, env = "FLEET_DEFAULT_IMAGE", default_value = "alpine:3.20")]
    default_image: String,

    /// Pull a missing image when a sandbox is created instead of failing with `image_not_found`.
    #[arg(long, env = "FLEET_AUTO_PULL_IMAGES")]
    auto_pull_images: bool,

    #[command(flatten)]
    network: fleet_server::bootstrap::NetworkArgs,

    /// Interval in seconds for background TTL/idle reaping (0 disables).
    #[arg(long, default_value_t = 30)]
    reap_interval_secs: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // stdout carries the protocol; all diagnostics must go to stderr.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();

    let owner = OwnerId::new(args.owner.unwrap_or_else(user_slug))?;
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
    let state = Arc::new(
        ServerState::new(ServerConfig {
            engine: Arc::clone(&engine),
            vault: runtime.vault,
            api_token: None,
            allowed_secret_envs: args.allow_secret_envs,
            workspace_root,
            allow_explicit_rw_mounts: args.allow_explicit_rw_mounts,
            allow_unrestricted_egress: args.network.allow_unrestricted_egress,
            default_image: args.default_image,
            default_owner: None,
            enable_docs: false,
        })?
        .with_shutdown(shutdown_rx.clone()),
    );

    let reaper = spawn_reaper(Arc::clone(&engine), args.reap_interval_secs, shutdown_rx);

    info!(
        driver = engine.driver_name(),
        owner = owner.as_str(),
        "fleet-mcp serving on stdio"
    );

    let server = Arc::new(McpServer::new(build_router(state), owner.as_str()));
    let stdin = BufReader::new(tokio::io::stdin());
    let outcome = tokio::select! {
        result = serve(server, stdin, tokio::io::stdout()) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };

    // Always stop the reaper cleanly, even when stdio failed.
    let _ = shutdown_tx.send(true);
    if let Some(handle) = reaper {
        let _ = handle.await;
    }
    outcome?;
    Ok(())
}
