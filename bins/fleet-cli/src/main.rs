mod terminal;
mod top;

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use fleet_core::{
    BackendAbiVersion, CoreError, DiffKind, EgressPolicy, ForkOptions, IpCidr, OperatorNetPolicy,
    PtyOutputEvent, ResourceLimits, SandboxConfig, SandboxSource, SnapshotOptions, VmDriver,
    WorkspaceMountMode,
};
use fleet_engine::{FleetEngine, SqliteSandboxStore, SystemClock};
use fleet_net::{HostNetworkDriver, SecretVault};
use fleet_proto::{
    DEFAULT_PTY_COLS, DEFAULT_PTY_ROWS, ExecEvent, ExecRequest, FsEntryKind, MAX_FS_PAYLOAD_BYTES,
    OwnerId, PtyOpenRequest, SandboxId, SnapshotId, WorkspaceId,
};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::{MockVmDriver, ShimDriverConfig, ShimVmDriver, resolve_agent_binary};
use serde::Serialize;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliDriver {
    Shim,
    Libkrun,
    Firecracker,
    Mock,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliMountMode {
    Cow,
    Ro,
    Rw,
}

impl From<CliMountMode> for WorkspaceMountMode {
    fn from(mode: CliMountMode) -> Self {
        match mode {
            CliMountMode::Cow => Self::CowFork,
            CliMountMode::Ro => Self::ReadOnly,
            CliMountMode::Rw => Self::ExplicitReadWrite,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "fleet",
    version,
    about = "Fast microVM sandbox runtime for local and cloud coding agents"
)]
struct Cli {
    /// Emit structured JSON output for agent and script consumption.
    #[arg(long, global = true)]
    json: bool,

    /// VMM driver backend to use (`shim` supports persistent multi-command workflows).
    #[arg(long, global = true, value_enum, default_value_t = CliDriver::Shim, env = "FLEET_DRIVER")]
    driver: CliDriver,

    /// Data directory for SQLite WAL metadata and content-addressed storage.
    #[arg(long, global = true, env = "FLEET_HOME")]
    data_dir: Option<PathBuf>,

    /// CIDR or IP that sandboxes may reach although it is normally blocked, such as loopback or a
    /// LAN control plane (repeatable or comma separated). Everything else stays blocked.
    #[arg(
        long = "allow-egress-cidr",
        global = true,
        env = "FLEET_ALLOW_EGRESS_CIDRS",
        value_delimiter = ','
    )]
    allow_egress_cidrs: Vec<String>,

    /// Extra `CONNECT` port sandboxes may tunnel to besides 443 (repeatable or comma separated).
    #[arg(
        long = "allow-connect-port",
        global = true,
        env = "FLEET_ALLOW_CONNECT_PORTS",
        value_delimiter = ','
    )]
    allow_connect_ports: Vec<u16>,

    /// Pull a missing image when a sandbox is created instead of failing.
    #[arg(long, global = true, env = "FLEET_AUTO_PULL_IMAGES")]
    auto_pull: bool,

    /// Path to the `fleet-shim` binary (used when `--driver shim` or `--driver libkrun`).
    #[arg(long, global = true, env = "FLEET_SHIM_BIN")]
    shim_bin: Option<PathBuf>,

    /// Path to static Linux `fleet-agent` binary staged into guest rootfs (`--driver libkrun`).
    #[arg(long, global = true, env = "FLEET_AGENT_BIN")]
    agent_bin: Option<PathBuf>,

    /// Path to Firecracker binary (`--driver firecracker`, defaults to `firecracker` in PATH).
    #[arg(long, global = true, env = "FLEET_FIRECRACKER_BIN")]
    firecracker_bin: Option<PathBuf>,

    /// Path to uncompressed Linux kernel (`vmlinux`) for `--driver firecracker`.
    #[arg(long, global = true, env = "FLEET_FIRECRACKER_KERNEL")]
    firecracker_kernel: Option<PathBuf>,

    /// Optional initrd image for `--driver firecracker`.
    #[arg(long, global = true, env = "FLEET_FIRECRACKER_INITRD")]
    firecracker_initrd: Option<PathBuf>,

    /// Optional ext4 rootfs image for `--driver firecracker`.
    #[arg(long, global = true, env = "FLEET_FIRECRACKER_ROOTFS")]
    firecracker_rootfs: Option<PathBuf>,

    /// Runtime directory for per-VM shim Unix control sockets.
    #[arg(long, global = true, env = "FLEET_RUN_DIR")]
    run_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show runtime and active VMM driver capabilities.
    Info,

    /// Manage cached OCI container images.
    Image {
        #[command(subcommand)]
        action: ImageCommand,
    },

    /// Manage instant copy-on-write disk snapshots and lineage.
    Snapshot {
        #[command(subcommand)]
        action: SnapshotCommand,
    },

    /// Fork a new sandbox from an existing immutable snapshot via CoW cloning.
    Fork {
        snapshot_id: SnapshotId,

        #[arg(long)]
        id: Option<SandboxId>,

        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long, default_value_t = 2)]
        cpu: u8,

        #[arg(long, default_value_t = 512)]
        mem: u32,

        #[arg(long)]
        ttl_ms: Option<u64>,

        #[arg(long)]
        idle_timeout_ms: Option<u64>,

        /// Fail closed if the snapshot's Tier 3 live memory state cannot be restored on this driver/ABI.
        #[arg(long)]
        require_memory: bool,
    },

    /// Read, write, or list files inside a sandbox's isolated CoW workspace.
    Fs {
        #[command(subcommand)]
        action: FsCommand,
    },

    /// Create and start a persistent sandbox tracked in SQLite WAL state.
    Create {
        #[arg(long, env = "FLEET_DEFAULT_IMAGE", default_value = "alpine:3.20")]
        image: String,

        #[arg(long)]
        id: Option<SandboxId>,

        #[arg(long, default_value = "default")]
        workspace: WorkspaceId,

        /// Host workspace directory to fork via copy-on-write.
        #[arg(long)]
        workspace_dir: Option<PathBuf>,

        #[arg(long, value_enum, default_value_t = CliMountMode::Cow)]
        mount_mode: CliMountMode,

        /// Sandbox owner identifier (defaults to sanitized `$USER` or `local`).
        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long, default_value_t = 2)]
        cpu: u8,

        #[arg(long, default_value_t = 512)]
        mem: u32,

        #[arg(long)]
        ttl_ms: Option<u64>,

        #[arg(long)]
        idle_timeout_ms: Option<u64>,
    },

    /// Execute a command inside an existing running sandbox.
    Exec {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        cwd: Option<String>,

        /// Environment variables in KEY=VALUE format (repeatable).
        #[arg(long = "env", value_parser = parse_env_pair)]
        env_vars: Vec<(String, String)>,

        #[arg(long)]
        timeout_ms: Option<u64>,

        /// Stream output chunks and final exit status as newline-delimited JSON events.
        #[arg(long)]
        ndjson: bool,

        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },

    /// Open an interactive PTY shell inside an existing running sandbox.
    Shell {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        cwd: Option<String>,

        /// Environment variables in KEY=VALUE format (repeatable).
        #[arg(long = "env", value_parser = parse_env_pair)]
        env_vars: Vec<(String, String)>,

        /// Initial terminal columns (defaults to host TTY width or 80).
        #[arg(long)]
        cols: Option<u16>,

        /// Initial terminal rows (defaults to host TTY height or 24).
        #[arg(long)]
        rows: Option<u16>,

        /// TERM environment value inside the PTY (defaults to host $TERM or xterm-256color).
        #[arg(long)]
        term: Option<String>,

        /// Optional shell/command to launch instead of `/bin/sh`.
        #[arg(last = true)]
        cmd: Vec<String>,
    },

    /// List tracked sandboxes (defaults to current owner unless `--all` is passed).
    Ls {
        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        all: bool,
    },

    /// Show recent activity: creates, stops, lease changes, reaps, failures, and snapshots.
    Events {
        #[arg(long)]
        owner: Option<OwnerId>,

        /// Show every owner's events instead of only the current owner's.
        #[arg(long)]
        all: bool,

        /// How many of the most recent events to show.
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },

    /// Live read-only dashboard of sandboxes, snapshots, and per-VM CPU/memory (like btop).
    Top {
        #[arg(long)]
        owner: Option<OwnerId>,

        /// Show every owner's sandboxes instead of only the current owner's.
        #[arg(long)]
        all: bool,

        /// Refresh interval in milliseconds (minimum 250).
        #[arg(long, default_value_t = 2000)]
        interval_ms: u64,
    },

    /// Show file changes made inside a sandbox's CoW workspace fork.
    Diff {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Export reviewed changes from a sandbox's CoW workspace fork to a target directory.
    Export {
        sandbox_id: SandboxId,

        #[arg(long)]
        out: PathBuf,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Start a stopped sandbox from its preserved disk and workspace.
    Start {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Extend a sandbox lease: new TTL from now, a new idle timeout, and/or a heartbeat.
    Extend {
        sandbox_id: SandboxId,

        /// New TTL in milliseconds, measured from now.
        #[arg(long)]
        ttl_ms: Option<u64>,

        /// New idle timeout in milliseconds.
        #[arg(long, conflicts_with = "no_idle_timeout")]
        idle_timeout_ms: Option<u64>,

        /// Disable idle reaping (the TTL still applies).
        #[arg(long)]
        no_idle_timeout: bool,

        /// Record activity now (heartbeat).
        #[arg(long)]
        touch: bool,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Stop a running sandbox.
    Stop {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Destroy a sandbox and clean up its isolated storage.
    Rm {
        sandbox_id: SandboxId,

        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        force: bool,
    },

    /// Reconcile dead shims, recover stuck transitions, and reap TTL/idle-expired sandboxes.
    Reap {
        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        all: bool,
    },

    /// Create an ephemeral sandbox, run one command, and tear the sandbox down cleanly.
    Run {
        #[arg(long, env = "FLEET_DEFAULT_IMAGE", default_value = "alpine:3.20")]
        image: String,

        #[arg(long)]
        id: Option<SandboxId>,

        #[arg(long, default_value = "default")]
        workspace: WorkspaceId,

        #[arg(long)]
        workspace_dir: Option<PathBuf>,

        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long, default_value_t = 2)]
        cpu: u8,

        #[arg(long, default_value_t = 512)]
        mem: u32,

        #[arg(long)]
        cwd: Option<String>,

        /// Environment variables in KEY=VALUE format (repeatable).
        #[arg(long = "env", value_parser = parse_env_pair)]
        env_vars: Vec<(String, String)>,

        /// Hostnames or wildcard patterns (`*.example.com`) permitted for outbound egress (repeatable).
        #[arg(long = "allow-host")]
        allow_hosts: Vec<String>,

        /// Allow any public host on any port through the host proxy (SSRF blocking stays on).
        /// Cannot be combined with --secret or --allow-host.
        #[arg(long = "allow-all-egress", conflicts_with_all = ["allow_hosts", "secrets"])]
        allow_all_egress: bool,

        /// Host secret binding in ENV_VAR=host1,host2 format; reads value from host env and injects only a placeholder into the sandbox (repeatable).
        #[arg(long = "secret", value_parser = parse_secret_spec)]
        secrets: Vec<(String, Vec<String>)>,

        #[arg(long)]
        timeout_ms: Option<u64>,

        /// Command and arguments to execute inside the sandbox.
        #[arg(required = true, last = true)]
        cmd: Vec<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ImageCommand {
    /// Pull an OCI image into the local content-addressed cache.
    Pull { reference: String },
}

#[derive(Debug, Subcommand)]
enum SnapshotCommand {
    /// Capture an instant CoW disk snapshot (or Tier 3 live memory-state snapshot with `--include-memory`).
    Create {
        sandbox_id: SandboxId,

        #[arg(long)]
        id: Option<SnapshotId>,

        #[arg(long)]
        owner: Option<OwnerId>,

        /// Also capture live vCPU/RAM memory state (requires a memory-snapshot-capable VMM such as Firecracker).
        #[arg(long)]
        include_memory: bool,
    },

    /// List snapshots (defaults to current owner unless `--all` is passed).
    Ls {
        #[arg(long)]
        owner: Option<OwnerId>,

        #[arg(long)]
        all: bool,
    },

    /// Remove an immutable snapshot (fails if child snapshots depend on it).
    Rm {
        snapshot_id: SnapshotId,

        #[arg(long)]
        owner: Option<OwnerId>,
    },
}

#[derive(Debug, Subcommand)]
enum FsCommand {
    /// Read a file inside a sandbox's workspace fork.
    Read {
        sandbox_id: SandboxId,

        path: String,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// Write data into a file inside a sandbox's workspace fork.
    Write {
        sandbox_id: SandboxId,

        path: String,

        /// Inline UTF-8 content to write.
        #[arg(long, conflicts_with = "from")]
        data: Option<String>,

        /// Host file to read bytes from.
        #[arg(long, conflicts_with = "data")]
        from: Option<PathBuf>,

        #[arg(long)]
        owner: Option<OwnerId>,
    },

    /// List entries in a directory inside a sandbox's workspace fork.
    Ls {
        sandbox_id: SandboxId,

        #[arg(default_value = ".")]
        path: String,

        #[arg(long)]
        owner: Option<OwnerId>,
    },
}

#[derive(Debug, Serialize)]
struct InfoOutput {
    version: &'static str,
    driver: &'static str,
    backend_abi: BackendAbiVersion,
    data_dir: String,
    capabilities: fleet_core::VmCapabilities,
}

#[derive(Debug, Serialize)]
struct RunOutput {
    sandbox_id: SandboxId,
    driver: String,
    exit_code: i32,
    duration_ms: u64,
    timed_out: bool,
    stdout: String,
    stderr: String,
}

#[derive(Debug, Serialize)]
struct DestroyOutput {
    sandbox_id: SandboxId,
    destroyed: bool,
}

#[derive(Debug, Serialize)]
struct SnapshotDeletedOutput {
    snapshot_id: SnapshotId,
    deleted: bool,
}

#[derive(Debug, Serialize)]
struct FsReadOutput {
    sandbox_id: SandboxId,
    path: String,
    content: String,
    bytes: usize,
}

#[derive(Debug, Serialize)]
struct FsWriteOutput {
    sandbox_id: SandboxId,
    path: String,
    bytes_written: usize,
}

#[derive(Debug, Serialize)]
struct ErrorOutput {
    error: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let json_mode = cli.json;

    match run_cli(cli).await {
        Ok(code) => code,
        Err(err) => {
            if json_mode {
                let payload = ErrorOutput {
                    error: err.to_string(),
                };
                if let Ok(text) = serde_json::to_string(&payload) {
                    eprintln!("{text}");
                } else {
                    eprintln!("{{\"error\":\"internal serialization failure\"}}");
                }
            } else {
                eprintln!("error: {err}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run_cli(cli: Cli) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let data_dir = cli.data_dir.unwrap_or_else(default_data_dir);

    let fc_opts = FirecrackerCliOpts {
        bin: cli.firecracker_bin,
        kernel: cli.firecracker_kernel,
        initrd: cli.firecracker_initrd,
        rootfs: cli.firecracker_rootfs,
    };

    // Handle read-only `info` without creating `data_dir`, `state.db`, or store directories.
    if matches!(cli.command, Command::Info) {
        let vm_driver = build_vm_driver(
            cli.driver,
            cli.shim_bin,
            cli.agent_bin,
            cli.run_dir,
            fc_opts,
        )?;
        let info = InfoOutput {
            version: env!("CARGO_PKG_VERSION"),
            driver: vm_driver.name(),
            backend_abi: vm_driver.backend_abi(),
            data_dir: data_dir.to_string_lossy().into_owned(),
            capabilities: vm_driver.capabilities(),
        };
        if cli.json {
            println!("{}", serde_json::to_string(&info)?);
        } else {
            println!(
                "fleet {} (driver: {}, abi: {}, data_dir: {})",
                info.version, info.driver, info.backend_abi.abi, info.data_dir
            );
            println!(
                "capabilities: disk_snapshot={} live_memory_snapshot={} warm_pool={}",
                info.capabilities.disk_snapshot,
                info.capabilities.live_memory_snapshot,
                info.capabilities.warm_pool
            );
        }
        return Ok(ExitCode::SUCCESS);
    }

    let vault = SecretVault::new();
    let operator_net = parse_operator_net(&cli.allow_egress_cidrs, &cli.allow_connect_ports)?;
    let engine = build_engine(
        cli.driver,
        &data_dir,
        cli.shim_bin,
        cli.agent_bin,
        cli.run_dir,
        fc_opts,
        vault.clone(),
        operator_net,
        cli.auto_pull,
    )?;

    match cli.command {
        Command::Info => unreachable!("handled above"),
        Command::Image {
            action: ImageCommand::Pull { reference },
        } => {
            let summary = engine.pull_image(&reference).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&summary)?);
            } else {
                println!(
                    "pulled {} ({}, {} layers, {} bytes)",
                    summary.reference, summary.digest, summary.layer_count, summary.total_bytes
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Snapshot { action } => match action {
            SnapshotCommand::Create {
                sandbox_id,
                id,
                owner,
                include_memory,
            } => {
                let owner = resolve_owner(owner)?;
                let snapshot_id = match id {
                    Some(id) => id,
                    None => generate_snapshot_id()?,
                };
                let snap = engine
                    .snapshot_with_options(
                        &sandbox_id,
                        snapshot_id,
                        Some(&owner),
                        SnapshotOptions { include_memory },
                    )
                    .await?;
                if cli.json {
                    println!("{}", serde_json::to_string(&snap)?);
                } else {
                    let mem_note = snap
                        .memory
                        .as_ref()
                        .map_or_else(String::new, |m| format!(", memory={}B", m.size_bytes));
                    println!(
                        "{} (parent={}, disk={}B{mem_note})",
                        snap.id,
                        snap.parent.as_ref().map_or("none", SnapshotId::as_str),
                        snap.disk.size_bytes
                    );
                }
                Ok(ExitCode::SUCCESS)
            }
            SnapshotCommand::Ls { owner, all } => {
                let filter = if all {
                    None
                } else {
                    Some(resolve_owner(owner)?)
                };
                let snaps = engine.list_snapshots(filter.as_ref()).await?;
                if cli.json {
                    println!("{}", serde_json::to_string(&snaps)?);
                } else if snaps.is_empty() {
                    println!("no snapshots");
                } else {
                    for s in snaps {
                        let mem_col = s.memory.as_ref().map_or_else(
                            || "mem=-".to_string(),
                            |m| format!("mem={}B", m.size_bytes),
                        );
                        println!(
                            "{}\t{}\tparent={}\tdisk={}B\t{mem_col}",
                            s.id,
                            s.owner_id,
                            s.parent.as_ref().map_or("-", SnapshotId::as_str),
                            s.disk.size_bytes
                        );
                    }
                }
                Ok(ExitCode::SUCCESS)
            }
            SnapshotCommand::Rm { snapshot_id, owner } => {
                let owner = resolve_owner(owner)?;
                engine.delete_snapshot(&snapshot_id, Some(&owner)).await?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::to_string(&SnapshotDeletedOutput {
                            snapshot_id,
                            deleted: true,
                        })?
                    );
                } else {
                    println!("deleted snapshot {snapshot_id}");
                }
                Ok(ExitCode::SUCCESS)
            }
        },
        Command::Fork {
            snapshot_id,
            id,
            owner,
            cpu,
            mem,
            ttl_ms,
            idle_timeout_ms,
            require_memory,
        } => {
            let owner = resolve_owner(owner)?;
            let sandbox_id = match id {
                Some(id) => id,
                None => generate_sandbox_id()?,
            };
            let mut config = SandboxConfig::new(
                sandbox_id,
                WorkspaceId::new("default")?,
                owner.clone(),
                SandboxSource::Snapshot {
                    snapshot_id: snapshot_id.clone(),
                },
            );
            config.limits = ResourceLimits {
                vcpus: cpu,
                memory_mib: mem,
                ..ResourceLimits::default()
            };
            if let Some(ttl) = ttl_ms {
                config.ttl_ms = ttl;
            }
            if let Some(idle) = idle_timeout_ms {
                config.idle_timeout_ms = idle;
            }
            let record = engine
                .fork_with_options(
                    &snapshot_id,
                    Some(&owner),
                    config,
                    ForkOptions { require_memory },
                )
                .await?;
            if cli.json {
                println!("{}", serde_json::to_string(&record)?);
            } else {
                println!(
                    "{} (forked from {}, state={})",
                    record.id, snapshot_id, record.state
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Fs { action } => match action {
            FsCommand::Read {
                sandbox_id,
                path,
                owner,
            } => {
                let owner = resolve_owner(owner)?;
                let data = engine.fs_read(&sandbox_id, Some(&owner), &path).await?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::to_string(&FsReadOutput {
                            sandbox_id,
                            path,
                            bytes: data.len(),
                            content: String::from_utf8_lossy(&data).into_owned(),
                        })?
                    );
                } else {
                    std::io::stdout().lock().write_all(&data)?;
                }
                Ok(ExitCode::SUCCESS)
            }
            FsCommand::Write {
                sandbox_id,
                path,
                data,
                from,
                owner,
            } => {
                let owner = resolve_owner(owner)?;
                let bytes = match (data, from) {
                    (Some(text), None) => text.into_bytes(),
                    (None, Some(file_path)) => {
                        use tokio::io::AsyncReadExt;

                        let file = tokio::fs::File::open(&file_path).await?;
                        let mut buf = Vec::new();
                        file.take((MAX_FS_PAYLOAD_BYTES + 1) as u64)
                            .read_to_end(&mut buf)
                            .await?;
                        if buf.len() > MAX_FS_PAYLOAD_BYTES {
                            return Err(format!(
                                "source file '{}' exceeds maximum fs write size ({MAX_FS_PAYLOAD_BYTES} bytes)",
                                file_path.display()
                            )
                            .into());
                        }
                        buf
                    }
                    _ => return Err("provide either --data <text> or --from <file>".into()),
                };
                let bytes_written = engine
                    .fs_write(&sandbox_id, Some(&owner), &path, &bytes)
                    .await?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::to_string(&FsWriteOutput {
                            sandbox_id,
                            path,
                            bytes_written,
                        })?
                    );
                } else {
                    println!("wrote {bytes_written} bytes to {path}");
                }
                Ok(ExitCode::SUCCESS)
            }
            FsCommand::Ls {
                sandbox_id,
                path,
                owner,
            } => {
                let owner = resolve_owner(owner)?;
                let entries = engine.fs_list(&sandbox_id, Some(&owner), &path).await?;
                if cli.json {
                    println!("{}", serde_json::to_string(&entries)?);
                } else if entries.is_empty() {
                    println!("(empty)");
                } else {
                    for e in entries {
                        let kind = match e.kind {
                            FsEntryKind::File => "file",
                            FsEntryKind::Directory => "dir",
                            FsEntryKind::Symlink => "symlink",
                        };
                        println!("{kind}\t{}\t{}", e.size_bytes, e.name);
                    }
                }
                Ok(ExitCode::SUCCESS)
            }
        },
        Command::Create {
            image,
            id,
            workspace,
            workspace_dir,
            mount_mode,
            owner,
            cpu,
            mem,
            ttl_ms,
            idle_timeout_ms,
        } => {
            let owner = resolve_owner(owner)?;
            let sandbox_id = match id {
                Some(id) => id,
                None => generate_sandbox_id()?,
            };
            let mut config = SandboxConfig::new(
                sandbox_id,
                workspace,
                owner,
                SandboxSource::Image { reference: image },
            );
            config.workspace_path = workspace_dir.map(|p| p.to_string_lossy().into_owned());
            config.workspace_mount = mount_mode.into();
            config.limits = ResourceLimits {
                vcpus: cpu,
                memory_mib: mem,
                ..ResourceLimits::default()
            };
            if let Some(ttl) = ttl_ms {
                config.ttl_ms = ttl;
            }
            if let Some(idle) = idle_timeout_ms {
                config.idle_timeout_ms = idle;
            }

            let record = engine.create(config).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&record)?);
            } else {
                println!("{} ({}, driver={})", record.id, record.state, record.driver);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Exec {
            sandbox_id,
            owner,
            cwd,
            env_vars,
            timeout_ms,
            ndjson,
            cmd,
        } => {
            let owner = resolve_owner(owner)?;
            let exec_req = build_exec_request(cmd, cwd, env_vars, timeout_ms);
            if ndjson {
                let res = engine
                    .exec_stream(
                        &sandbox_id,
                        Some(&owner),
                        exec_req,
                        Arc::new(|chunk| {
                            let event = ExecEvent::Chunk {
                                stream: chunk.stream,
                                data: String::from_utf8_lossy(&chunk.data).into_owned(),
                            };
                            if let Ok(line) = serde_json::to_string(&event) {
                                let mut out = std::io::stdout().lock();
                                let _ = writeln!(out, "{line}");
                                let _ = out.flush();
                            }
                        }),
                    )
                    .await?;
                let done = ExecEvent::Done(res.clone());
                println!("{}", serde_json::to_string(&done)?);
                return Ok(exit_code_from_i32(res.exit_code));
            }
            let outcome = engine.exec(&sandbox_id, Some(&owner), exec_req).await?;
            render_run_outcome(
                cli.json,
                sandbox_id,
                engine.driver_name().to_string(),
                &outcome,
            )?;
            Ok(exit_code_from_i32(outcome.exit_code))
        }
        Command::Shell {
            sandbox_id,
            owner,
            cwd,
            env_vars,
            cols,
            rows,
            term,
            cmd,
        } => {
            let owner = resolve_owner(owner)?;
            let detected = terminal::detect_terminal_size();
            let initial_cols = cols
                .or_else(|| detected.map(|(c, _)| c))
                .unwrap_or(DEFAULT_PTY_COLS);
            let initial_rows = rows
                .or_else(|| detected.map(|(_, r)| r))
                .unwrap_or(DEFAULT_PTY_ROWS);

            let mut pty_req = PtyOpenRequest::new_shell(initial_cols, initial_rows);
            if !cmd.is_empty() {
                pty_req.command = cmd;
            }
            pty_req.cwd = cwd;
            pty_req.env = env_vars.into_iter().collect();
            pty_req.term = term
                .or_else(|| std::env::var("TERM").ok().filter(|v| !v.is_empty()))
                .or_else(|| Some("xterm-256color".into()));

            let mut pty = engine.open_pty(&sandbox_id, Some(&owner), pty_req).await?;
            let is_tty = terminal::is_stdin_tty();
            let raw_guard = terminal::RawTerminalGuard::enter_if_tty()?;
            let (mut stdin_poller, mut stdin_rx) = terminal::StdinPoller::spawn()?;

            let writer_for_stdin = Arc::clone(&pty.writer);
            let stdin_task = tokio::spawn(async move {
                while let Some(chunk) = stdin_rx.recv().await {
                    if writer_for_stdin.write_input(chunk).await.is_err() {
                        break;
                    }
                }
            });

            #[cfg(unix)]
            let resize_task = if is_tty {
                let writer_for_resize = Arc::clone(&pty.writer);
                Some(tokio::spawn(async move {
                    if let Ok(mut sigwinch) = tokio::signal::unix::signal(
                        tokio::signal::unix::SignalKind::window_change(),
                    ) {
                        while sigwinch.recv().await.is_some() {
                            if let Some((c, r)) = terminal::detect_terminal_size() {
                                if writer_for_resize.resize(c, r).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                }))
            } else {
                None
            };
            #[cfg(not(unix))]
            let resize_task: Option<tokio::task::JoinHandle<()>> = {
                let _ = is_tty;
                None
            };

            #[cfg(unix)]
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

            let mut loop_result: Result<i32, Box<dyn std::error::Error>> = Ok(0);
            loop {
                #[cfg(unix)]
                let next_ev = tokio::select! {
                    _ = sigterm.recv() => {
                        let _ = pty.writer.close().await;
                        loop_result = Ok(143);
                        break;
                    }
                    ev = pty.reader.next_event() => ev,
                };
                #[cfg(not(unix))]
                let next_ev = pty.reader.next_event().await;

                match next_ev {
                    Ok(Some(PtyOutputEvent::Data(bytes))) => {
                        let mut out = std::io::stdout().lock();
                        if let Err(err) = out.write_all(&bytes).and_then(|()| out.flush()) {
                            loop_result = Err(err.into());
                            break;
                        }
                    }
                    Ok(Some(PtyOutputEvent::Exit { exit_code })) => {
                        loop_result = Ok(exit_code);
                        break;
                    }
                    Ok(None) => break,
                    Err(err) => {
                        loop_result = Err(err.into());
                        break;
                    }
                }
            }

            let _ = pty.writer.close().await;
            stdin_poller.stop();
            stdin_task.abort();
            if let Some(task) = resize_task {
                task.abort();
            }
            drop(raw_guard);
            let exit_code = loop_result?;
            Ok(exit_code_from_i32(exit_code))
        }
        Command::Ls { owner, all } => {
            let filter = if all {
                None
            } else {
                Some(resolve_owner(owner)?)
            };
            let records = engine.list(filter.as_ref()).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&records)?);
            } else if records.is_empty() {
                println!("no sandboxes");
            } else {
                for r in records {
                    println!("{}\t{}\t{}\t{}", r.id, r.owner_id, r.state, r.driver);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Events { owner, all, limit } => {
            let filter = if all {
                None
            } else {
                Some(resolve_owner(owner)?)
            };
            let events = engine.list_events(filter.as_ref(), None, limit).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&events)?);
            } else if events.is_empty() {
                println!("no activity");
            } else {
                for e in events {
                    println!(
                        "{}\t{}\t{}\t{}\t{}",
                        format_utc(e.at_ms),
                        e.kind,
                        e.subject,
                        e.owner_id,
                        e.message
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Top {
            owner,
            all,
            interval_ms,
        } => {
            let filter = if all {
                None
            } else {
                Some(resolve_owner(owner)?)
            };
            let interval = std::time::Duration::from_millis(interval_ms.max(top::MIN_INTERVAL_MS));
            top::run(&engine, filter, interval).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Diff { sandbox_id, owner } => {
            let owner = resolve_owner(owner)?;
            let diff = engine.diff(&sandbox_id, Some(&owner)).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&diff)?);
            } else if diff.entries.is_empty() {
                println!("no changes");
            } else {
                for entry in diff.entries {
                    let prefix = match entry.kind {
                        DiffKind::Added => "A",
                        DiffKind::Modified => "M",
                        DiffKind::Deleted => "D",
                    };
                    println!("{prefix}\t{}", entry.path);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Export {
            sandbox_id,
            out,
            owner,
        } => {
            let owner = resolve_owner(owner)?;
            let out_str = out.to_string_lossy();
            let diff = engine.export(&sandbox_id, Some(&owner), &out_str).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&diff)?);
            } else {
                println!(
                    "exported {} change(s) to {}",
                    diff.entries.len(),
                    out.display()
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Start { sandbox_id, owner } => {
            let owner = resolve_owner(owner)?;
            let record = engine.start(&sandbox_id, Some(&owner)).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&record)?);
            } else {
                println!("{} ({})", record.id, record.state);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Extend {
            sandbox_id,
            ttl_ms,
            idle_timeout_ms,
            no_idle_timeout,
            touch,
            owner,
        } => {
            let owner = resolve_owner(owner)?;
            let idle = if no_idle_timeout {
                Some(None)
            } else {
                idle_timeout_ms.map(Some)
            };
            let record = engine
                .update_lease(
                    &sandbox_id,
                    Some(&owner),
                    fleet_engine::LeaseUpdate {
                        ttl_ms,
                        idle_timeout_ms: idle,
                        touch,
                    },
                )
                .await?;
            if cli.json {
                println!("{}", serde_json::to_string(&record)?);
            } else {
                println!("{} ({})", record.id, record.state);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Stop { sandbox_id, owner } => {
            let owner = resolve_owner(owner)?;
            let record = engine.stop(&sandbox_id, Some(&owner)).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&record)?);
            } else {
                println!("{} ({})", record.id, record.state);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Rm {
            sandbox_id,
            owner,
            force,
        } => {
            let owner = resolve_owner(owner)?;
            engine.destroy(&sandbox_id, Some(&owner), force).await?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string(&DestroyOutput {
                        sandbox_id,
                        destroyed: true,
                    })?
                );
            } else {
                println!("removed {sandbox_id}");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Reap { owner, all } => {
            let filter = if all {
                None
            } else {
                Some(resolve_owner(owner)?)
            };
            let report = engine.reconcile(filter.as_ref()).await?;
            if cli.json {
                println!("{}", serde_json::to_string(&report)?);
            } else {
                println!(
                    "reconciled: marked_failed={} reaped_expired={}",
                    report.marked_failed.len(),
                    report.reaped_expired.len()
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Run {
            image,
            id,
            workspace,
            workspace_dir,
            owner,
            cpu,
            mem,
            cwd,
            env_vars,
            allow_hosts,
            allow_all_egress,
            secrets,
            timeout_ms,
            cmd,
        } => {
            let owner = resolve_owner(owner)?;
            let sandbox_id = match id {
                Some(id) => id,
                None => generate_sandbox_id()?,
            };
            let mut config = SandboxConfig::new(
                sandbox_id,
                workspace,
                owner.clone(),
                SandboxSource::Image { reference: image },
            );
            config.workspace_path = workspace_dir.map(|p| p.to_string_lossy().into_owned());
            config.limits = ResourceLimits {
                vcpus: cpu,
                memory_mib: mem,
                ..ResourceLimits::default()
            };
            if !secrets.is_empty() && allow_hosts.is_empty() {
                return Err(
                    "--secret requires at least one --allow-host to enable mediated egress".into(),
                );
            }
            if allow_all_egress {
                config.egress = EgressPolicy::Unrestricted;
                validate_exec_env_against_network(&env_vars, &secrets)?;
            } else if !allow_hosts.is_empty() {
                config.egress = EgressPolicy::Allowlist { hosts: allow_hosts };
                validate_exec_env_against_network(&env_vars, &secrets)?;
            }
            for (env_var, hosts) in secrets {
                let raw_value = std::env::var(&env_var).map_err(|_| {
                    format!("host environment variable '{env_var}' is not set for --secret")
                })?;
                if raw_value.is_empty() {
                    return Err(format!(
                        "host environment variable '{env_var}' must not be empty for --secret"
                    )
                    .into());
                }
                let binding = vault.register(env_var, raw_value, hosts)?;
                config.secrets.push(binding);
            }

            let record = engine.create(config).await?;
            let exec_req = build_exec_request(cmd, cwd, env_vars, timeout_ms);

            let exec_outcome = tokio::select! {
                res = engine.exec(&record.id, Some(&owner), exec_req) => Some(res),
                _ = tokio::signal::ctrl_c() => None,
            };

            if let Err(teardown_err) = engine.destroy(&record.id, Some(&owner), true).await {
                eprintln!(
                    "warning: failed to destroy ephemeral sandbox '{}': {teardown_err}",
                    record.id
                );
            }

            let Some(exec_result) = exec_outcome else {
                return Ok(ExitCode::from(130));
            };
            let outcome = exec_result?;
            render_run_outcome(cli.json, record.id, record.driver, &outcome)?;
            Ok(exit_code_from_i32(outcome.exit_code))
        }
    }
}

struct FirecrackerCliOpts {
    bin: Option<PathBuf>,
    kernel: Option<PathBuf>,
    initrd: Option<PathBuf>,
    rootfs: Option<PathBuf>,
}

fn build_vm_driver(
    driver: CliDriver,
    shim_bin: Option<PathBuf>,
    agent_bin: Option<PathBuf>,
    run_dir: Option<PathBuf>,
    fc: FirecrackerCliOpts,
) -> Result<Arc<dyn VmDriver>, CoreError> {
    Ok(match driver {
        CliDriver::Mock => Arc::new(MockVmDriver::new()),
        CliDriver::Shim => {
            let binary = resolve_shim_binary(shim_bin)?;
            let dir = run_dir.unwrap_or_else(default_run_dir);
            Arc::new(ShimVmDriver::new(ShimDriverConfig::new(
                binary, dir, "mock",
            )))
        }
        CliDriver::Libkrun => {
            let binary = resolve_shim_binary(shim_bin)?;
            let dir = run_dir.unwrap_or_else(default_run_dir);
            let mut cfg = ShimDriverConfig::new(binary, dir, "libkrun");
            if let Some(agent) = resolve_agent_binary(agent_bin) {
                cfg = cfg.with_agent_binary(agent);
            }
            Arc::new(ShimVmDriver::new(cfg))
        }
        CliDriver::Firecracker => {
            let binary = resolve_shim_binary(shim_bin)?;
            let dir = run_dir.unwrap_or_else(default_run_dir);
            let cfg = ShimDriverConfig::new(binary, dir, "firecracker")
                .with_firecracker(fc.bin, fc.kernel, fc.initrd, fc.rootfs);
            Arc::new(ShimVmDriver::new(cfg))
        }
    })
}

fn parse_operator_net(
    cidrs: &[String],
    ports: &[u16],
) -> Result<OperatorNetPolicy, Box<dyn std::error::Error>> {
    let mut allowed_cidrs = Vec::with_capacity(cidrs.len());
    for raw in cidrs {
        allowed_cidrs.push(
            raw.parse::<IpCidr>()
                .map_err(|err| format!("invalid --allow-egress-cidr '{raw}': {err}"))?,
        );
    }
    if ports.contains(&0) {
        return Err("--allow-connect-port must not be 0".into());
    }
    Ok(OperatorNetPolicy {
        allowed_cidrs,
        extra_connect_ports: ports.to_vec(),
    })
}

#[allow(clippy::too_many_arguments)]
fn build_engine(
    driver: CliDriver,
    data_dir: &std::path::Path,
    shim_bin: Option<PathBuf>,
    agent_bin: Option<PathBuf>,
    run_dir: Option<PathBuf>,
    fc: FirecrackerCliOpts,
    vault: SecretVault,
    operator_net: OperatorNetPolicy,
    auto_pull: bool,
) -> Result<FleetEngine, CoreError> {
    let vm_driver = build_vm_driver(driver, shim_bin, agent_bin, run_dir, fc)?;
    let store = Arc::new(SqliteSandboxStore::open(data_dir.join("state.db"))?);
    let storage = Arc::new(LocalStorageDriver::open(data_dir.join("store"))?);
    let network = Arc::new(
        HostNetworkDriver::new(vault, data_dir.join("certs")).with_operator_policy(operator_net),
    );
    Ok(
        FleetEngine::with_storage(vm_driver, store, storage, Arc::new(SystemClock))
            .with_network(network)
            .with_auto_pull_images(auto_pull),
    )
}

/// Formats epoch milliseconds as `YYYY-MM-DD HH:MM:SS` UTC (civil-from-days, no date dependency).
fn format_utc(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, rem) = (secs / 86_400, secs % 86_400);
    let z = i64::try_from(days).unwrap_or(0) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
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
    let user_slug = sanitize_id_fragment(&std::env::var("USER").unwrap_or_default());
    let suffix = if user_slug.is_empty() {
        "local".to_string()
    } else {
        user_slug
    };
    PathBuf::from(format!("/tmp/fleet-data-{suffix}"))
}

fn default_run_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        let candidate = PathBuf::from(xdg).join("fleet");
        if candidate.as_os_str().len() <= 64 {
            return candidate;
        }
    }
    let user_slug = sanitize_id_fragment(&std::env::var("USER").unwrap_or_default());
    let suffix = if user_slug.is_empty() {
        "local".to_string()
    } else {
        user_slug
    };
    PathBuf::from(format!("/tmp/fleet-{suffix}"))
}

fn resolve_owner(explicit: Option<OwnerId>) -> Result<OwnerId, CoreError> {
    if let Some(owner) = explicit {
        return Ok(owner);
    }
    let sanitized = sanitize_id_fragment(&std::env::var("USER").unwrap_or_default());
    let candidate = if sanitized.is_empty() {
        "local".to_string()
    } else {
        sanitized
    };
    Ok(OwnerId::new(candidate)?)
}

fn sanitize_id_fragment(raw: &str) -> String {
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
    trimmed.chars().take(32).collect()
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

fn generate_sandbox_id() -> Result<SandboxId, CoreError> {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    Ok(SandboxId::new(format!("sbx-{}", &raw[..12]))?)
}

fn generate_snapshot_id() -> Result<SnapshotId, CoreError> {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    Ok(SnapshotId::new(format!("snap-{}", &raw[..12]))?)
}

fn build_exec_request(
    cmd: Vec<String>,
    cwd: Option<String>,
    env_vars: Vec<(String, String)>,
    timeout_ms: Option<u64>,
) -> ExecRequest {
    let mut req = ExecRequest::new(cmd);
    req.cwd = cwd;
    req.env = env_vars.into_iter().collect::<BTreeMap<_, _>>();
    req.timeout_ms = timeout_ms;
    req
}

fn render_run_outcome(
    json: bool,
    sandbox_id: SandboxId,
    driver: String,
    outcome: &fleet_core::ExecOutcome,
) -> Result<(), Box<dyn std::error::Error>> {
    if json {
        let payload = RunOutput {
            sandbox_id,
            driver,
            exit_code: outcome.exit_code,
            duration_ms: outcome.duration_ms,
            timed_out: outcome.timed_out,
            stdout: String::from_utf8_lossy(&outcome.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&outcome.stderr).into_owned(),
        };
        println!("{}", serde_json::to_string(&payload)?);
    } else {
        let mut stdout = std::io::stdout().lock();
        stdout.write_all(&outcome.stdout)?;
        let mut stderr = std::io::stderr().lock();
        stderr.write_all(&outcome.stderr)?;
    }
    Ok(())
}

fn exit_code_from_i32(code: i32) -> ExitCode {
    u8::try_from(code).map_or(ExitCode::FAILURE, ExitCode::from)
}

fn parse_env_pair(raw: &str) -> Result<(String, String), String> {
    let Some((k, v)) = raw.split_once('=') else {
        return Err(format!("expected KEY=VALUE, got '{raw}'"));
    };
    if k.is_empty() {
        return Err("environment variable key must not be empty".into());
    }
    Ok((k.to_string(), v.to_string()))
}

fn validate_exec_env_against_network(
    env_vars: &[(String, String)],
    secrets: &[(String, Vec<String>)],
) -> Result<(), Box<dyn std::error::Error>> {
    const RESERVED_NET_ENV: &[&str] = &[
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "SSL_CERT_FILE",
        "NODE_EXTRA_CA_CERTS",
        "CARGO_HTTP_CAINFO",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    ];
    for (key, _) in env_vars {
        if secrets.iter().any(|(s, _)| s == key) {
            return Err(format!("--env '{key}' must not collide with --secret '{key}'").into());
        }
        if RESERVED_NET_ENV
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            return Err(format!(
                "--env '{key}' is managed by the host egress proxy when --allow-host is active"
            )
            .into());
        }
    }
    Ok(())
}

fn parse_secret_spec(raw: &str) -> Result<(String, Vec<String>), String> {
    let Some((env_var, hosts_raw)) = raw.split_once('=') else {
        return Err(format!("expected ENV_VAR=host1,host2, got '{raw}'"));
    };
    if env_var.is_empty() || env_var.contains('\0') {
        return Err("secret env var name must not be empty".into());
    }
    let hosts: Vec<String> = hosts_raw
        .split(',')
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .map(String::from)
        .collect();
    if hosts.is_empty() {
        return Err(format!(
            "secret '{env_var}' must specify at least one allowed host"
        ));
    }
    Ok((env_var.to_string(), hosts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_epoch_millis_as_utc_across_leap_years_and_month_ends() {
        assert_eq!(format_utc(0), "1970-01-01 00:00:00");
        assert_eq!(format_utc(951_782_400_000), "2000-02-29 00:00:00");
        assert_eq!(format_utc(1_709_251_199_000), "2024-02-29 23:59:59");
        assert_eq!(format_utc(1_798_761_599_999), "2026-12-31 23:59:59");
    }

    #[test]
    fn sanitizes_dotted_usernames_for_owner_id() -> Result<(), Box<dyn std::error::Error>> {
        let cleaned = sanitize_id_fragment("alice.smith");
        assert_eq!(cleaned, "alice-smith");
        let owner = OwnerId::new(cleaned)?;
        assert_eq!(owner.as_str(), "alice-smith");
        Ok(())
    }

    #[test]
    fn parses_secret_specs_strictly() -> Result<(), String> {
        let (var, hosts) = parse_secret_spec("OPENAI_API_KEY=api.openai.com,*.openai.com")?;
        assert_eq!(var, "OPENAI_API_KEY");
        assert_eq!(hosts, vec!["api.openai.com", "*.openai.com"]);

        assert!(parse_secret_spec("OPENAI_API_KEY").is_err());
        assert!(parse_secret_spec("=api.openai.com").is_err());
        assert!(parse_secret_spec("OPENAI_API_KEY=").is_err());
        Ok(())
    }
}
