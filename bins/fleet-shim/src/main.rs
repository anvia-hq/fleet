mod firecracker_supervisor;
mod proxy_bridge;
mod supervisor;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use fleet_core::{
    PtyOutputEvent, ResourceLimits, SandboxConfig, SandboxSource, VmDriver, VmHandle,
};
use fleet_proto::codec::{FrameReader, read_frame, write_frame};
use fleet_proto::{
    AgentRequest, AgentResponse, ExecOutputChunk, ExecResult, MAX_PTY_CHUNK_BYTES, OutputStream,
    OwnerId, PROTOCOL_VERSION, ProtoError, ProtoErrorCode, PtyOpenRequest, SandboxId, ShimRequest,
    ShimResponse, WorkspaceId,
};
use fleet_vmm::MockVmDriver;
use fleet_vmm::registration::{
    RegisterError, SHIM_EXIT_SANDBOX_LOCKED, ShimRegistration, make_inheritable, register,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixListener;
use tokio::sync::{Semaphore, watch};
use tokio::time::timeout;
use tracing::{error, info, warn};

use crate::firecracker_supervisor::{
    FirecrackerSupervisorConfig, capture_firecracker_memory_snapshot, start_firecracker_vm,
};
use crate::supervisor::{
    GuestVsockTransport, LibkrunSupervisorConfig, bind_private_unix_listener,
    connect_agent_session_over, prepare_socket_path, start_libkrun_vm,
    validate_unix_socket_path_len,
};

const MAX_GUEST_ENV_JSON_BYTES: u64 = 64 * 1024;
const MAX_CONCURRENT_CONTROL_CONNS: usize = 64;
const GUEST_SYNC_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_GUEST_EXEC_TIMEOUT: Duration = Duration::from_secs(65);
const EXEC_TIMEOUT_GRACE: Duration = Duration::from_secs(5);
const MAX_EXEC_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;
const DEFAULT_GUEST_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DriverKind {
    Mock,
    Libkrun,
    Firecracker,
}

impl DriverKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::Libkrun => "libkrun",
            Self::Firecracker => "firecracker",
        }
    }
}

#[derive(Debug, Parser)]
#[command(name = "fleet-shim", about = "Per-VM supervisor process for fleet")]
struct Args {
    #[arg(long)]
    sandbox_id: SandboxId,

    /// Host-side Unix control socket path for `ShimRequest`/`ShimResponse`.
    #[arg(long)]
    socket: PathBuf,

    #[arg(long, value_enum, default_value_t = DriverKind::Mock)]
    driver: DriverKind,

    #[arg(long, default_value_t = 2)]
    vcpus: u8,

    #[arg(long, default_value_t = 512)]
    memory_mib: u32,

    #[arg(long)]
    rootfs: Option<PathBuf>,

    /// Optional host directory exposed into the microVM via `virtiofs` tag `workspace`.
    #[arg(long)]
    workspace: Option<PathBuf>,

    /// Expose `workspace` `virtiofs` share as read-only inside the guest.
    #[arg(long)]
    workspace_ro: bool,

    /// Separate guest control vsock Unix socket path (internal/override for `--driver libkrun`).
    #[arg(long)]
    vsock_socket: Option<PathBuf>,

    #[arg(long, default_value_t = 5000)]
    vsock_port: u32,

    /// Host `fleet-net` loopback proxy address (`127.0.0.1:<port>`) bridged over vsock to the guest.
    #[arg(long)]
    proxy_target: Option<String>,

    /// Separate guest proxy vsock Unix socket path (internal for `--enter-krun`).
    #[arg(long)]
    proxy_vsock_socket: Option<PathBuf>,

    #[arg(long, default_value_t = 5001)]
    proxy_vsock_port: u32,

    /// Optional console log output file for the `libkrun` guest kernel/init.
    #[arg(long)]
    console_log: Option<PathBuf>,

    /// Firecracker executable path (`--driver firecracker`).
    #[arg(long, default_value = "firecracker")]
    firecracker_bin: PathBuf,

    /// Uncompressed Linux kernel (`vmlinux`) path for `--driver firecracker`.
    #[arg(long)]
    kernel: Option<PathBuf>,

    /// Optional initrd path for `--driver firecracker`.
    #[arg(long)]
    initrd: Option<PathBuf>,

    /// Firecracker Tier 3 memory snapshot vCPU/device state path (`--driver firecracker`).
    #[arg(long)]
    restore_state: Option<PathBuf>,

    /// Firecracker Tier 3 memory snapshot RAM backing file path (`--driver firecracker`).
    #[arg(long)]
    restore_mem: Option<PathBuf>,

    /// Firecracker Tier 3 memory snapshot CoW-cloned ext4 rootfs image (`--driver firecracker`).
    #[arg(long)]
    restore_rootfs: Option<PathBuf>,

    /// Per-sandbox writable ext4 image that outlives this VM (`--driver firecracker`, cold boot):
    /// reused when it exists, otherwise seeded from `--rootfs`.
    #[arg(long)]
    persistent_rootfs: Option<PathBuf>,

    /// Ephemeral host CA certificate PEM pushed to guest `/etc/fleet/ca.pem` (`--driver firecracker`).
    #[arg(long)]
    ca_cert: Option<PathBuf>,

    /// Read initial sandbox guest environment map (JSON `BTreeMap<String, String>`) from stdin.
    #[arg(long)]
    guest_env_stdin: bool,

    /// The sandbox's storage directory. The shim registers in it under an exclusive lock before
    /// booting and holds it for its whole life; it exits with status 75 without booting if
    /// another VM holds it (ADR 0014).
    #[arg(long)]
    sandbox_dir: Option<PathBuf>,

    /// Internal mode: immediately invoke `krun_start_enter` without starting a Tokio runtime.
    #[arg(long, hide = true)]
    enter_krun: bool,
}

enum ShimBackend {
    Mock {
        driver: MockVmDriver,
        handle: VmHandle,
    },
    Libkrun {
        transport: GuestVsockTransport,
    },
    Firecracker {
        api_socket: PathBuf,
        vm_workdir: PathBuf,
        transport: GuestVsockTransport,
        guest_env: BTreeMap<String, String>,
    },
}

struct ShimState {
    sandbox_id: SandboxId,
    driver_label: &'static str,
    backend: ShimBackend,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    let guest_env = if args.guest_env_stdin {
        read_guest_env_stdin()?
    } else {
        BTreeMap::new()
    };

    // Keep `--enter-krun` completely free of pre-spawned Tokio worker threads before `krun_start_enter`.
    if args.enter_krun {
        return run_libkrun_child(&args, guest_env);
    }

    // Held (by name, not `_`) until the process exits, so the lock lives exactly as long as the VM.
    let _registration = match &args.sandbox_dir {
        Some(dir) => Some(register_in_sandbox_dir(dir, &args.socket)?),
        None => None,
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    match args.driver {
        DriverKind::Mock => runtime.block_on(run_mock_shim(args, guest_env)),
        DriverKind::Libkrun => runtime.block_on(run_libkrun_shim(args, guest_env)),
        DriverKind::Firecracker => runtime.block_on(run_firecracker_shim(args, guest_env)),
    }
}

/// Registers this shim in its sandbox directory before anything boots (ADR 0014). Exits with
/// `SHIM_EXIT_SANDBOX_LOCKED` when another VM holds the directory, so `ShimVmDriver` can tell a
/// lost race from a failure.
fn register_in_sandbox_dir(
    dir: &std::path::Path,
    socket: &std::path::Path,
) -> Result<std::fs::File, Box<dyn std::error::Error>> {
    let registration = ShimRegistration {
        pid: std::process::id(),
        control_socket: Some(socket.to_string_lossy().into_owned()),
        started_at_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
    };
    match register(dir, &registration) {
        Ok(file) => {
            // The VM child (`--enter-krun`, firecracker) inherits the lock, so it stays held
            // while the VM runs even if this process is killed on its own.
            make_inheritable(&file)?;
            Ok(file)
        }
        Err(RegisterError::Held) => {
            eprintln!(
                "fleet-shim: sandbox directory '{}' is held by another running VM",
                dir.display()
            );
            std::process::exit(SHIM_EXIT_SANDBOX_LOCKED);
        }
        Err(err) => Err(err.into()),
    }
}

fn read_guest_env_stdin() -> Result<BTreeMap<String, String>, Box<dyn std::error::Error>> {
    use std::io::Read;

    let mut raw = Vec::new();
    std::io::stdin()
        .take(MAX_GUEST_ENV_JSON_BYTES + 1)
        .read_to_end(&mut raw)?;
    if raw.len() as u64 > MAX_GUEST_ENV_JSON_BYTES {
        return Err("guest env JSON on stdin exceeds 64 KiB limit".into());
    }
    if raw.is_empty() {
        return Ok(BTreeMap::new());
    }
    Ok(serde_json::from_slice(&raw)?)
}

async fn run_mock_shim(
    args: Args,
    guest_env: BTreeMap<String, String>,
) -> Result<(), Box<dyn std::error::Error>> {
    validate_unix_socket_path_len(&args.socket)?;
    prepare_socket_path(&args.socket).await?;

    let driver = MockVmDriver::new();
    let mut cfg = SandboxConfig::new(
        args.sandbox_id.clone(),
        WorkspaceId::new("shim")?,
        OwnerId::new("shim")?,
        SandboxSource::Image {
            reference: "mock".into(),
        },
    );
    cfg.limits = ResourceLimits {
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        ..ResourceLimits::default()
    };
    cfg.env = guest_env;
    let handle = driver.start(&cfg).await?;

    let listener = bind_private_unix_listener(&args.socket).await?;
    let state = Arc::new(ShimState {
        sandbox_id: args.sandbox_id.clone(),
        driver_label: args.driver.as_str(),
        backend: ShimBackend::Mock { driver, handle },
    });

    info!(
        sandbox_id = %args.sandbox_id,
        socket = %args.socket.display(),
        pid = std::process::id(),
        "fleet-shim ready (mock)"
    );

    let (vm_stopped_tx, vm_stopped_rx) = watch::channel(false);
    let (result, stop_ack_handles) =
        serve_control_loop(listener, Arc::clone(&state), None, vm_stopped_rx).await;

    if let ShimBackend::Mock { driver, handle } = &state.backend {
        let _ = driver.stop(handle).await;
    }
    let _ = tokio::fs::remove_file(&args.socket).await;

    // Notify waiting Stop RPC handlers AFTER backend stop & socket cleanup finished.
    let _ = vm_stopped_tx.send(true);
    for handle in stop_ack_handles {
        let _ = timeout(Duration::from_secs(1), handle).await;
    }

    result
}

async fn run_libkrun_shim(
    args: Args,
    guest_env: BTreeMap<String, String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let rootfs = args
        .rootfs
        .ok_or("--rootfs is required when --driver=libkrun")?;

    let (listener, mut vm) = start_libkrun_vm(LibkrunSupervisorConfig {
        sandbox_id: args.sandbox_id.clone(),
        socket: args.socket.clone(),
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        rootfs,
        workspace: args.workspace,
        workspace_ro: args.workspace_ro,
        vsock_socket: args.vsock_socket,
        vsock_port: args.vsock_port,
        proxy_target: args.proxy_target,
        proxy_vsock_port: args.proxy_vsock_port,
        console_log: args.console_log,
        guest_env,
    })
    .await?;

    let state = Arc::new(ShimState {
        sandbox_id: args.sandbox_id.clone(),
        driver_label: args.driver.as_str(),
        backend: ShimBackend::Libkrun {
            transport: GuestVsockTransport::DirectUnix(vm.vsock_socket.clone()),
        },
    });

    let (vm_stopped_tx, vm_stopped_rx) = watch::channel(false);
    let (result, stop_ack_handles) = serve_control_loop(
        listener,
        Arc::clone(&state),
        Some(&mut vm.child),
        vm_stopped_rx,
    )
    .await;

    // Stop microVM + kill fallback + clean up sockets/logs BEFORE sending StopAck!
    vm.shutdown_and_cleanup(&args.socket).await;
    let _ = vm_stopped_tx.send(true);
    for handle in stop_ack_handles {
        let _ = timeout(Duration::from_secs(1), handle).await;
    }

    result
}

async fn run_firecracker_shim(
    args: Args,
    mut guest_env: BTreeMap<String, String>,
) -> Result<(), Box<dyn std::error::Error>> {
    guest_env
        .entry("PATH".to_string())
        .or_insert_with(|| DEFAULT_GUEST_PATH.to_string());

    let (listener, mut vm) = start_firecracker_vm(FirecrackerSupervisorConfig {
        sandbox_id: args.sandbox_id.clone(),
        socket: args.socket.clone(),
        firecracker_bin: args.firecracker_bin,
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        kernel: args.kernel,
        initrd: args.initrd,
        rootfs: args.rootfs,
        vsock_socket: args.vsock_socket,
        vsock_port: args.vsock_port,
        proxy_target: args.proxy_target,
        proxy_vsock_port: args.proxy_vsock_port,
        ca_cert: args.ca_cert,
        restore_state: args.restore_state,
        restore_mem: args.restore_mem,
        restore_rootfs: args.restore_rootfs,
        persistent_rootfs: args.persistent_rootfs,
    })
    .await?;

    let state = Arc::new(ShimState {
        sandbox_id: args.sandbox_id.clone(),
        driver_label: args.driver.as_str(),
        backend: ShimBackend::Firecracker {
            api_socket: vm.api_socket.clone(),
            vm_workdir: vm.vm_workdir.clone(),
            transport: vm.transport(),
            guest_env,
        },
    });

    let (vm_stopped_tx, vm_stopped_rx) = watch::channel(false);
    let (result, stop_ack_handles) = serve_control_loop(
        listener,
        Arc::clone(&state),
        Some(&mut vm.child),
        vm_stopped_rx,
    )
    .await;

    vm.shutdown_and_cleanup(&args.socket).await;
    let _ = vm_stopped_tx.send(true);
    for handle in stop_ack_handles {
        let _ = timeout(Duration::from_secs(1), handle).await;
    }

    result
}

async fn serve_control_loop(
    listener: UnixListener,
    state: Arc<ShimState>,
    mut child: Option<&mut tokio::process::Child>,
    vm_stopped_rx: watch::Receiver<bool>,
) -> (
    Result<(), Box<dyn std::error::Error>>,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CONTROL_CONNS));
    let mut stop_ack_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    #[cfg(unix)]
    let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        Ok(s) => s,
        Err(err) => return (Err(err.into()), stop_ack_handles),
    };

    loop {
        let child_exit_fut = async {
            if let Some(c) = child.as_deref_mut() {
                let _ = c.wait().await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        #[cfg(unix)]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = child_exit_fut => {
                info!(
                    sandbox_id = %state.sandbox_id,
                    driver = state.driver_label,
                    "VM child exited; stopping shim"
                );
                let _ = shutdown_tx.send(true);
                return (Ok(()), stop_ack_handles);
            }
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return (Ok(()), stop_ack_handles);
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                info!(sandbox_id = %state.sandbox_id, "shim received SIGINT");
                let _ = shutdown_tx.send(true);
                return (Ok(()), stop_ack_handles);
            }
            _ = sigterm.recv() => {
                info!(sandbox_id = %state.sandbox_id, "shim received SIGTERM");
                let _ = shutdown_tx.send(true);
                return (Ok(()), stop_ack_handles);
            }
        };

        #[cfg(not(unix))]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = child_exit_fut => {
                let _ = shutdown_tx.send(true);
                return (Ok(()), stop_ack_handles);
            }
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return (Ok(()), stop_ack_handles);
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                let _ = shutdown_tx.send(true);
                return (Ok(()), stop_ack_handles);
            }
        };

        match accept_res {
            Ok((stream, _)) => {
                let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                    warn!(sandbox_id = %state.sandbox_id, "shim control connection limit reached");
                    continue;
                };
                let state = Arc::clone(&state);
                let shutdown_tx = shutdown_tx.clone();
                let conn_shut_rx = shutdown_rx.clone();
                let vm_stopped = vm_stopped_rx.clone();
                let handle = tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(err) = handle_control_connection(
                        stream,
                        &state,
                        shutdown_tx,
                        conn_shut_rx,
                        vm_stopped,
                    )
                    .await
                    {
                        error!(
                            sandbox_id = %state.sandbox_id,
                            error = %err,
                            "control connection error"
                        );
                    }
                });
                stop_ack_handles.retain(|h| !h.is_finished());
                stop_ack_handles.push(handle);
            }
            Err(err) => {
                warn!(error = %err, "transient shim control accept error");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn handle_control_connection<S>(
    stream: S,
    state: &ShimState,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
    mut vm_stopped_rx: watch::Receiver<bool>,
) -> Result<(), ProtoError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (stream_rd, mut stream_wr) = tokio::io::split(stream);
    let mut client_reader = FrameReader::new(stream_rd);

    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }
        let next_req = tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            frame = client_reader.read_frame::<ShimRequest>() => frame?,
        };
        let Some(request) = next_req else {
            break;
        };
        match request {
            ShimRequest::Status => {
                write_frame(
                    &mut stream_wr,
                    &ShimResponse::Status {
                        sandbox_id: state.sandbox_id.clone(),
                        pid: std::process::id(),
                        driver: state.driver_label.to_string(),
                        protocol_version: PROTOCOL_VERSION,
                    },
                )
                .await?;
            }
            ShimRequest::Exec(exec_req) => match &state.backend {
                ShimBackend::Mock { driver, handle } => {
                    match driver.exec(handle, &exec_req).await {
                        Ok(outcome) => {
                            if !outcome.stdout.is_empty() {
                                write_frame(
                                    &mut stream_wr,
                                    &ShimResponse::ExecStream(ExecOutputChunk {
                                        stream: OutputStream::Stdout,
                                        data: outcome.stdout,
                                    }),
                                )
                                .await?;
                            }
                            if !outcome.stderr.is_empty() {
                                write_frame(
                                    &mut stream_wr,
                                    &ShimResponse::ExecStream(ExecOutputChunk {
                                        stream: OutputStream::Stderr,
                                        data: outcome.stderr,
                                    }),
                                )
                                .await?;
                            }
                            write_frame(
                                &mut stream_wr,
                                &ShimResponse::ExecDone(ExecResult {
                                    exit_code: outcome.exit_code,
                                    duration_ms: outcome.duration_ms,
                                    timed_out: outcome.timed_out,
                                }),
                            )
                            .await?;
                        }
                        Err(err) => {
                            write_frame(
                                &mut stream_wr,
                                &ShimResponse::Error {
                                    code: ProtoErrorCode::ExecFailed,
                                    message: err.to_string(),
                                },
                            )
                            .await?;
                        }
                    }
                }
                ShimBackend::Libkrun { transport } => {
                    forward_exec_to_guest(&mut stream_wr, transport, exec_req, shutdown_rx.clone())
                        .await?;
                }
                ShimBackend::Firecracker {
                    transport,
                    guest_env,
                    ..
                } => {
                    let mut merged = exec_req;
                    merge_baseline_env(&mut merged.env, guest_env);
                    forward_exec_to_guest(&mut stream_wr, transport, merged, shutdown_rx.clone())
                        .await?;
                }
            },
            ShimRequest::PtyOpen(pty_req) => {
                match &state.backend {
                    ShimBackend::Mock { driver, handle } => {
                        handle_mock_pty(
                            &mut client_reader,
                            &mut stream_wr,
                            driver,
                            handle,
                            pty_req,
                            shutdown_rx.clone(),
                        )
                        .await?;
                    }
                    ShimBackend::Libkrun { transport } => {
                        forward_pty_to_guest(
                            &mut client_reader,
                            &mut stream_wr,
                            transport,
                            pty_req,
                            shutdown_rx.clone(),
                        )
                        .await?;
                    }
                    ShimBackend::Firecracker {
                        transport,
                        guest_env,
                        ..
                    } => {
                        let mut merged = pty_req;
                        merge_baseline_env(&mut merged.env, guest_env);
                        forward_pty_to_guest(
                            &mut client_reader,
                            &mut stream_wr,
                            transport,
                            merged,
                            shutdown_rx.clone(),
                        )
                        .await?;
                    }
                }
                return Ok(());
            }
            ShimRequest::PtyInput { .. }
            | ShimRequest::PtyResize { .. }
            | ShimRequest::PtyClose => {
                write_frame(
                    &mut stream_wr,
                    &ShimResponse::Error {
                        code: ProtoErrorCode::InvalidRequest,
                        message: "PTY control frames require an active PtyOpen session".into(),
                    },
                )
                .await?;
            }
            ShimRequest::SyncFs => match &state.backend {
                ShimBackend::Mock { driver, handle } => match driver.sync_fs(handle).await {
                    Ok(()) => write_frame(&mut stream_wr, &ShimResponse::SyncFsOk).await?,
                    Err(err) => {
                        write_frame(
                            &mut stream_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::Internal,
                                message: err.to_string(),
                            },
                        )
                        .await?;
                    }
                },
                ShimBackend::Libkrun { transport } | ShimBackend::Firecracker { transport, .. } => {
                    forward_sync_to_guest(&mut stream_wr, transport).await?;
                }
            },
            ShimRequest::MemorySnapshot {
                state_path,
                mem_path,
                disk_path,
            } => match &state.backend {
                ShimBackend::Firecracker {
                    api_socket,
                    vm_workdir,
                    ..
                } => {
                    match capture_firecracker_memory_snapshot(
                        api_socket,
                        vm_workdir,
                        &state_path,
                        &mem_path,
                        disk_path.as_deref(),
                    )
                    .await
                    {
                        Ok((state_bytes, mem_bytes)) => {
                            write_frame(
                                &mut stream_wr,
                                &ShimResponse::MemorySnapshotOk {
                                    state_bytes,
                                    mem_bytes,
                                },
                            )
                            .await?;
                        }
                        Err(message) => {
                            write_frame(
                                &mut stream_wr,
                                &ShimResponse::Error {
                                    code: ProtoErrorCode::Internal,
                                    message,
                                },
                            )
                            .await?;
                        }
                    }
                }
                ShimBackend::Mock { .. } | ShimBackend::Libkrun { .. } => {
                    write_frame(
                        &mut stream_wr,
                        &ShimResponse::Error {
                            code: ProtoErrorCode::InvalidRequest,
                            message: "live memory-state snapshots are only supported with --driver firecracker".into(),
                        },
                    )
                    .await?;
                }
            },
            ShimRequest::Stop => {
                // Trigger supervisor shutdown and wait until VM child + sockets are torn down
                // BEFORE returning `StopAck` so callers never race with live virtiofs/sockets.
                let _ = shutdown_tx.send(true);
                while !*vm_stopped_rx.borrow() {
                    if vm_stopped_rx.changed().await.is_err() {
                        break;
                    }
                }
                write_frame(&mut stream_wr, &ShimResponse::StopAck).await?;
                return Ok(());
            }
        }
    }

    Ok(())
}

fn merge_baseline_env(
    request_env: &mut BTreeMap<String, String>,
    baseline: &BTreeMap<String, String>,
) {
    const RESERVED_NET_ENV: &[&str] = &[
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "FTP_PROXY",
        "NO_PROXY",
        "SSL_CERT_FILE",
        "NODE_EXTRA_CA_CERTS",
        "CARGO_HTTP_CAINFO",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    ];
    for (key, value) in baseline {
        if RESERVED_NET_ENV
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            request_env.insert(key.clone(), value.clone());
        } else {
            request_env
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
    }
}

async fn forward_exec_to_guest<W>(
    client: &mut W,
    transport: &GuestVsockTransport,
    exec_req: fleet_proto::ExecRequest,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), ProtoError>
where
    W: AsyncWrite + Unpin,
{
    let exec_budget = match exec_req.timeout_ms {
        Some(ms) => {
            Duration::from_millis(ms.min(MAX_EXEC_TIMEOUT_MS)).saturating_add(EXEC_TIMEOUT_GRACE)
        }
        None => DEFAULT_GUEST_EXEC_TIMEOUT,
    };

    let mut guest = match connect_agent_session_over(transport).await {
        Ok(s) => s,
        Err(err) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("failed connecting to guest fleet-agent: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };

    match timeout(
        GUEST_SYNC_TIMEOUT,
        write_frame(&mut guest, &AgentRequest::Exec(exec_req)),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("failed sending exec to guest: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
        Err(_) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "timed out sending exec to guest".into(),
                },
            )
            .await?;
            return Ok(());
        }
    }

    let mut guest_reader = FrameReader::new(guest);
    let deadline = tokio::time::Instant::now() + exec_budget;
    loop {
        if *shutdown_rx.borrow() {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "sandbox is shutting down".into(),
                },
            )
            .await?;
            return Ok(());
        }

        let frame_res = tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    write_frame(
                        client,
                        &ShimResponse::Error {
                            code: ProtoErrorCode::Internal,
                            message: "sandbox is shutting down".into(),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                continue;
            }
            res = tokio::time::timeout_at(deadline, guest_reader.read_frame::<AgentResponse>()) => res,
        };

        match frame_res {
            Ok(Ok(Some(AgentResponse::ExecStream(chunk)))) => {
                write_frame(client, &ShimResponse::ExecStream(chunk)).await?;
            }
            Ok(Ok(Some(AgentResponse::ExecDone(res)))) => {
                write_frame(client, &ShimResponse::ExecDone(res)).await?;
                return Ok(());
            }
            Ok(Ok(Some(AgentResponse::Error { code, message }))) => {
                write_frame(client, &ShimResponse::Error { code, message }).await?;
                return Ok(());
            }
            Ok(Ok(other)) => {
                write_frame(
                    client,
                    &ShimResponse::Error {
                        code: ProtoErrorCode::Internal,
                        message: format!("unexpected guest exec frame: {other:?}"),
                    },
                )
                .await?;
                return Ok(());
            }
            Ok(Err(err)) => {
                write_frame(
                    client,
                    &ShimResponse::Error {
                        code: ProtoErrorCode::Internal,
                        message: format!("guest exec stream error: {err}"),
                    },
                )
                .await?;
                return Ok(());
            }
            Err(_) => {
                write_frame(
                    client,
                    &ShimResponse::Error {
                        code: ProtoErrorCode::ExecFailed,
                        message: "guest exec stream timed out".into(),
                    },
                )
                .await?;
                return Ok(());
            }
        }
    }
}

async fn handle_mock_pty<R, W>(
    client_reader: &mut FrameReader<R>,
    client_wr: &mut W,
    driver: &MockVmDriver,
    handle: &VmHandle,
    pty_req: PtyOpenRequest,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), ProtoError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut session = match driver.open_pty(handle, &pty_req).await {
        Ok(s) => s,
        Err(err) => {
            write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::ExecFailed,
                    message: err.to_string(),
                },
            )
            .await?;
            return Ok(());
        }
    };

    write_frame(client_wr, &ShimResponse::PtyOpened).await?;
    let mut input_closed = false;

    loop {
        if *shutdown_rx.borrow() {
            let _ = session.writer.close().await;
            let _ = write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "sandbox is shutting down".into(),
                },
            )
            .await;
            return Ok(());
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = session.writer.close().await;
                    let _ = write_frame(
                        client_wr,
                        &ShimResponse::Error {
                            code: ProtoErrorCode::Internal,
                            message: "sandbox is shutting down".into(),
                        },
                    )
                    .await;
                    return Ok(());
                }
            }
            ev = session.reader.next_event() => {
                match ev {
                    Ok(Some(PtyOutputEvent::Data(data))) => {
                        write_frame(client_wr, &ShimResponse::PtyOutput { data }).await?;
                    }
                    Ok(Some(PtyOutputEvent::Exit { exit_code })) => {
                        write_frame(client_wr, &ShimResponse::PtyExit { exit_code }).await?;
                        return Ok(());
                    }
                    Ok(None) => return Ok(()),
                    Err(err) => {
                        write_frame(
                            client_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::Internal,
                                message: err.to_string(),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                }
            }
            frame = client_reader.read_frame::<ShimRequest>(), if !input_closed => {
                match frame {
                    Ok(Some(ShimRequest::PtyInput { data })) => {
                        if data.len() > MAX_PTY_CHUNK_BYTES {
                            let _ = session.writer.close().await;
                            write_frame(
                                client_wr,
                                &ShimResponse::Error {
                                    code: ProtoErrorCode::InvalidRequest,
                                    message: format!(
                                        "pty input chunk exceeds maximum ({MAX_PTY_CHUNK_BYTES} bytes)"
                                    ),
                                },
                            )
                            .await?;
                            return Ok(());
                        }
                        if session.writer.write_input(data).await.is_err() {
                            input_closed = true;
                        }
                    }
                    Ok(Some(ShimRequest::PtyResize { cols, rows })) => {
                        if session.writer.resize(cols, rows).await.is_err() {
                            input_closed = true;
                        }
                    }
                    Ok(Some(ShimRequest::PtyClose)) | Ok(None) | Err(_) => {
                        let _ = session.writer.close().await;
                        return Ok(());
                    }
                    Ok(Some(_)) => {
                        let _ = session.writer.close().await;
                        write_frame(
                            client_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::InvalidRequest,
                                message: "unexpected request during active PTY session".into(),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn forward_pty_to_guest<R, W>(
    client_reader: &mut FrameReader<R>,
    client_wr: &mut W,
    transport: &GuestVsockTransport,
    pty_req: PtyOpenRequest,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), ProtoError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut guest = match connect_agent_session_over(transport).await {
        Ok(s) => s,
        Err(err) => {
            write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("failed connecting to guest fleet-agent: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };

    let open_resp = timeout(GUEST_SYNC_TIMEOUT, async {
        write_frame(&mut guest, &AgentRequest::PtyOpen(pty_req)).await?;
        read_frame::<_, AgentResponse>(&mut guest).await
    })
    .await;

    match open_resp {
        Ok(Ok(Some(AgentResponse::PtyOpened))) => {
            write_frame(client_wr, &ShimResponse::PtyOpened).await?;
        }
        Ok(Ok(Some(AgentResponse::Error { code, message }))) => {
            write_frame(client_wr, &ShimResponse::Error { code, message }).await?;
            return Ok(());
        }
        Ok(Ok(other)) => {
            write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("unexpected guest pty_open frame: {other:?}"),
                },
            )
            .await?;
            return Ok(());
        }
        Ok(Err(err)) => {
            write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("guest pty_open error: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
        Err(_) => {
            write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "guest pty_open timed out".into(),
                },
            )
            .await?;
            return Ok(());
        }
    }

    let (guest_rd, mut guest_wr) = tokio::io::split(guest);
    let mut guest_reader = FrameReader::new(guest_rd);
    let mut input_closed = false;

    loop {
        if *shutdown_rx.borrow() {
            let _ = timeout(
                Duration::from_millis(500),
                write_frame(&mut guest_wr, &AgentRequest::PtyClose),
            )
            .await;
            let _ = write_frame(
                client_wr,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "sandbox is shutting down".into(),
                },
            )
            .await;
            return Ok(());
        }

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = timeout(
                        Duration::from_millis(500),
                        write_frame(&mut guest_wr, &AgentRequest::PtyClose),
                    )
                    .await;
                    let _ = write_frame(
                        client_wr,
                        &ShimResponse::Error {
                            code: ProtoErrorCode::Internal,
                            message: "sandbox is shutting down".into(),
                        },
                    )
                    .await;
                    return Ok(());
                }
            }
            guest_frame = guest_reader.read_frame::<AgentResponse>() => {
                match guest_frame {
                    Ok(Some(AgentResponse::PtyOutput { data })) => {
                        write_frame(client_wr, &ShimResponse::PtyOutput { data }).await?;
                    }
                    Ok(Some(AgentResponse::PtyExit { exit_code })) => {
                        write_frame(client_wr, &ShimResponse::PtyExit { exit_code }).await?;
                        return Ok(());
                    }
                    Ok(Some(AgentResponse::Error { code, message })) => {
                        write_frame(client_wr, &ShimResponse::Error { code, message }).await?;
                        return Ok(());
                    }
                    Ok(None) => return Ok(()),
                    Ok(other) => {
                        write_frame(
                            client_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::Internal,
                                message: format!("unexpected guest PTY frame: {other:?}"),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                    Err(err) => {
                        write_frame(
                            client_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::Internal,
                                message: format!("guest PTY stream error: {err}"),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                }
            }
            client_frame = client_reader.read_frame::<ShimRequest>(), if !input_closed => {
                match client_frame {
                    Ok(Some(ShimRequest::PtyInput { data })) => {
                        if data.len() > MAX_PTY_CHUNK_BYTES {
                            let _ = timeout(
                                Duration::from_millis(500),
                                write_frame(&mut guest_wr, &AgentRequest::PtyClose),
                            )
                            .await;
                            write_frame(
                                client_wr,
                                &ShimResponse::Error {
                                    code: ProtoErrorCode::InvalidRequest,
                                    message: format!(
                                        "pty input chunk exceeds maximum ({MAX_PTY_CHUNK_BYTES} bytes)"
                                    ),
                                },
                            )
                            .await?;
                            return Ok(());
                        }
                        if write_frame(&mut guest_wr, &AgentRequest::PtyInput { data }).await.is_err() {
                            input_closed = true;
                        }
                    }
                    Ok(Some(ShimRequest::PtyResize { cols, rows })) => {
                        if write_frame(&mut guest_wr, &AgentRequest::PtyResize { cols, rows }).await.is_err() {
                            input_closed = true;
                        }
                    }
                    Ok(Some(ShimRequest::PtyClose)) | Ok(None) | Err(_) => {
                        let _ = timeout(
                            Duration::from_millis(500),
                            write_frame(&mut guest_wr, &AgentRequest::PtyClose),
                        )
                        .await;
                        return Ok(());
                    }
                    Ok(Some(_)) => {
                        let _ = timeout(
                            Duration::from_millis(500),
                            write_frame(&mut guest_wr, &AgentRequest::PtyClose),
                        )
                        .await;
                        write_frame(
                            client_wr,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::InvalidRequest,
                                message: "unexpected request during active PTY session".into(),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn forward_sync_to_guest<W>(
    client: &mut W,
    transport: &GuestVsockTransport,
) -> Result<(), ProtoError>
where
    W: AsyncWrite + Unpin,
{
    let mut guest = match connect_agent_session_over(transport).await {
        Ok(s) => s,
        Err(err) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("failed connecting to guest fleet-agent: {err}"),
                },
            )
            .await?;
            return Ok(());
        }
    };
    let resp = timeout(GUEST_SYNC_TIMEOUT, async {
        write_frame(&mut guest, &AgentRequest::SyncFs).await?;
        read_frame::<_, AgentResponse>(&mut guest).await
    })
    .await;

    match resp {
        Ok(Ok(Some(AgentResponse::SyncFsOk))) => {
            write_frame(client, &ShimResponse::SyncFsOk).await?
        }
        Ok(Ok(Some(AgentResponse::Error { code, message }))) => {
            write_frame(client, &ShimResponse::Error { code, message }).await?;
        }
        Ok(Ok(other)) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("unexpected guest sync_fs frame: {other:?}"),
                },
            )
            .await?;
        }
        Ok(Err(err)) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: format!("guest sync_fs error: {err}"),
                },
            )
            .await?;
        }
        Err(_) => {
            write_frame(
                client,
                &ShimResponse::Error {
                    code: ProtoErrorCode::Internal,
                    message: "guest sync_fs timed out".into(),
                },
            )
            .await?;
        }
    }
    Ok(())
}

#[cfg(feature = "libkrun")]
fn run_libkrun_child(
    args: &Args,
    mut guest_env: BTreeMap<String, String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let rootfs_path = args
        .rootfs
        .clone()
        .ok_or("--rootfs is required when --enter-krun")?;
    let vsock_socket = args
        .vsock_socket
        .clone()
        .ok_or("--vsock-socket is required when --enter-krun")?;
    if vsock_socket == args.socket {
        return Err("--vsock-socket must differ from --socket to avoid protocol collision".into());
    }

    guest_env
        .entry("PATH".to_string())
        .or_insert_with(|| DEFAULT_GUEST_PATH.to_string());
    let init_env: Vec<String> = guest_env
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect();

    let mut init_args = vec!["--vsock-port".to_string(), args.vsock_port.to_string()];
    if args.workspace.is_some() {
        init_args.push("--workspace-tag".to_string());
        init_args.push("workspace".to_string());
    }
    if args.proxy_vsock_socket.is_some() {
        init_args.push("--proxy-vsock-port".to_string());
        init_args.push(args.proxy_vsock_port.to_string());
    }

    let spec = fleet_vmm::libkrun::LibkrunVmSpec {
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        rootfs_path,
        workspace_path: args.workspace.clone(),
        workspace_read_only: args.workspace_ro,
        init_binary: "/sbin/fleet-agent".to_string(),
        init_args,
        init_env,
        vsock_port: args.vsock_port,
        vsock_unix_socket: vsock_socket,
        proxy_vsock_port: args
            .proxy_vsock_socket
            .as_ref()
            .map(|_| args.proxy_vsock_port),
        proxy_vsock_unix_socket: args.proxy_vsock_socket.clone(),
        console_log_path: args.console_log.clone(),
    };
    fleet_vmm::libkrun::enter_vm(&spec)?;
    Ok(())
}

#[cfg(not(feature = "libkrun"))]
fn run_libkrun_child(
    _args: &Args,
    _guest_env: BTreeMap<String, String>,
) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "fleet-shim was built without the 'libkrun' feature; rebuild with `--features libkrun`"
            .into(),
    )
}
