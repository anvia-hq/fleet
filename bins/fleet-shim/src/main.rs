use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use fleet_core::{ResourceLimits, SandboxConfig, SandboxSource, VmDriver, VmHandle};
use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{
    ExecOutputChunk, ExecResult, OutputStream, OwnerId, PROTOCOL_VERSION, ProtoError,
    ProtoErrorCode, SandboxId, ShimRequest, ShimResponse, WorkspaceId,
};
use fleet_vmm::MockVmDriver;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::UnixListener;
use tokio::sync::watch;
use tracing::{error, info};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DriverKind {
    Mock,
    Libkrun,
}

impl DriverKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::Libkrun => "libkrun",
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

    /// Separate guest vsock Unix socket path (required when `--driver libkrun`).
    #[arg(long)]
    vsock_socket: Option<PathBuf>,

    #[arg(long, default_value_t = 5000)]
    vsock_port: u32,

    /// Read initial sandbox guest environment map (JSON `BTreeMap<String, String>`) from stdin.
    #[arg(long)]
    guest_env_stdin: bool,
}

struct MockShimState {
    sandbox_id: SandboxId,
    driver_label: &'static str,
    driver: MockVmDriver,
    handle: VmHandle,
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

    // Keep `libkrun` free of pre-spawned Tokio worker threads before `krun_start_enter`.
    match args.driver {
        DriverKind::Mock => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            runtime.block_on(run_mock_shim(args))
        }
        DriverKind::Libkrun => run_libkrun_shim(&args),
    }
}

const MAX_GUEST_ENV_JSON_BYTES: u64 = 64 * 1024;

fn read_guest_env_stdin()
-> Result<std::collections::BTreeMap<String, String>, Box<dyn std::error::Error>> {
    use std::io::Read;

    let mut raw = Vec::new();
    std::io::stdin()
        .take(MAX_GUEST_ENV_JSON_BYTES + 1)
        .read_to_end(&mut raw)?;
    if raw.len() as u64 > MAX_GUEST_ENV_JSON_BYTES {
        return Err("guest env JSON on stdin exceeds 64 KiB limit".into());
    }
    if raw.is_empty() {
        return Ok(std::collections::BTreeMap::new());
    }
    Ok(serde_json::from_slice(&raw)?)
}

async fn run_mock_shim(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = args.socket.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    match tokio::fs::remove_file(&args.socket).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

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
    if args.guest_env_stdin {
        cfg.env = read_guest_env_stdin()?;
    }
    let handle = driver.start(&cfg).await?;

    let listener = UnixListener::bind(&args.socket)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&args.socket, std::fs::Permissions::from_mode(0o600)).await?;
    }

    let state = Arc::new(MockShimState {
        sandbox_id: args.sandbox_id.clone(),
        driver_label: args.driver.as_str(),
        driver,
        handle,
    });

    info!(
        sandbox_id = %args.sandbox_id,
        socket = %args.socket.display(),
        pid = std::process::id(),
        "fleet-shim ready"
    );

    let result = serve_control_loop(listener, Arc::clone(&state)).await;
    let _ = state.driver.stop(&state.handle).await;
    let _ = tokio::fs::remove_file(&args.socket).await;

    result
}

async fn serve_control_loop(
    listener: UnixListener,
    state: Arc<MockShimState>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        #[cfg(unix)]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                info!(sandbox_id = %state.sandbox_id, "shim received SIGINT");
                return Ok(());
            }
            _ = sigterm.recv() => {
                info!(sandbox_id = %state.sandbox_id, "shim received SIGTERM");
                return Ok(());
            }
        };

        #[cfg(not(unix))]
        let accept_res = tokio::select! {
            res = listener.accept() => res,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            _ = tokio::signal::ctrl_c() => {
                return Ok(());
            }
        };

        match accept_res {
            Ok((stream, _)) => {
                let state = Arc::clone(&state);
                let shutdown_tx = shutdown_tx.clone();
                tokio::spawn(async move {
                    match handle_control_connection(stream, &state).await {
                        Ok(true) => {
                            let _ = shutdown_tx.send(true);
                        }
                        Ok(false) => {}
                        Err(err) => {
                            error!(
                                sandbox_id = %state.sandbox_id,
                                error = %err,
                                "control connection error"
                            );
                        }
                    }
                });
            }
            Err(err) => return Err(err.into()),
        }
    }
}

/// Handles one control connection. Returns `Ok(true)` if `ShimRequest::Stop` was requested.
async fn handle_control_connection<S>(
    mut stream: S,
    state: &MockShimState,
) -> Result<bool, ProtoError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    while let Some(request) = read_frame::<_, ShimRequest>(&mut stream).await? {
        match request {
            ShimRequest::Status => {
                write_frame(
                    &mut stream,
                    &ShimResponse::Status {
                        sandbox_id: state.sandbox_id.clone(),
                        pid: std::process::id(),
                        driver: state.driver_label.to_string(),
                        protocol_version: PROTOCOL_VERSION,
                    },
                )
                .await?;
            }
            ShimRequest::Exec(exec_req) => {
                match state.driver.exec(&state.handle, &exec_req).await {
                    Ok(outcome) => {
                        if !outcome.stdout.is_empty() {
                            write_frame(
                                &mut stream,
                                &ShimResponse::ExecStream(ExecOutputChunk {
                                    stream: OutputStream::Stdout,
                                    data: outcome.stdout,
                                }),
                            )
                            .await?;
                        }
                        if !outcome.stderr.is_empty() {
                            write_frame(
                                &mut stream,
                                &ShimResponse::ExecStream(ExecOutputChunk {
                                    stream: OutputStream::Stderr,
                                    data: outcome.stderr,
                                }),
                            )
                            .await?;
                        }
                        write_frame(
                            &mut stream,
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
                            &mut stream,
                            &ShimResponse::Error {
                                code: ProtoErrorCode::ExecFailed,
                                message: err.to_string(),
                            },
                        )
                        .await?;
                    }
                }
            }
            ShimRequest::SyncFs => match state.driver.sync_fs(&state.handle).await {
                Ok(()) => write_frame(&mut stream, &ShimResponse::SyncFsOk).await?,
                Err(err) => {
                    write_frame(
                        &mut stream,
                        &ShimResponse::Error {
                            code: ProtoErrorCode::Internal,
                            message: err.to_string(),
                        },
                    )
                    .await?;
                }
            },
            ShimRequest::Stop => {
                write_frame(&mut stream, &ShimResponse::StopAck).await?;
                return Ok(true);
            }
        }
    }

    Ok(false)
}

#[cfg(feature = "libkrun")]
fn run_libkrun_shim(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    let rootfs_path = args
        .rootfs
        .clone()
        .ok_or("--rootfs is required when --driver=libkrun")?;
    let vsock_socket = args
        .vsock_socket
        .clone()
        .ok_or("--vsock-socket is required when --driver=libkrun")?;
    if vsock_socket == args.socket {
        return Err("--vsock-socket must differ from --socket to avoid protocol collision".into());
    }
    let spec = fleet_vmm::libkrun::LibkrunVmSpec {
        vcpus: args.vcpus,
        memory_mib: args.memory_mib,
        rootfs_path,
        init_binary: "/sbin/fleet-agent".to_string(),
        init_args: vec![],
        vsock_port: args.vsock_port,
        vsock_unix_socket: vsock_socket,
    };
    fleet_vmm::libkrun::enter_vm(&spec)?;
    Ok(())
}

#[cfg(not(feature = "libkrun"))]
fn run_libkrun_shim(_args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    Err(
        "fleet-shim was built without the 'libkrun' feature; rebuild with `--features libkrun`"
            .into(),
    )
}
