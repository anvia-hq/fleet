use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fleet_proto::codec::{read_frame, write_frame};
use fleet_proto::{AgentRequest, AgentResponse, SandboxId};
use fleet_vmm::FirecrackerApiClient;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};
use tracing::{info, warn};

use crate::proxy_bridge::{parse_loopback_proxy_target, spawn_host_proxy_bridge};
use crate::supervisor::{
    GuestVsockTransport, bind_private_unix_listener, connect_agent_session_over,
    derive_sibling_path, drain_child_stderr_forever, next_poll_delay, prepare_socket_path,
    probe_guest_agent_over, read_ring_snapshot, request_guest_shutdown_over,
    validate_unix_socket_path_len,
};

const FIRECRACKER_API_READY_TIMEOUT: Duration = Duration::from_secs(10);
const FIRECRACKER_AGENT_BOOT_TIMEOUT: Duration = Duration::from_secs(15);
const FIRECRACKER_GUEST_CID: u32 = 3;

fn debug_console_enabled() -> bool {
    std::env::var("FLEET_VM_CONSOLE").as_deref() == Ok("1")
}
/// Relative filenames inside each sandbox's private `0o700` Firecracker working directory (`<base>.d/`).
/// Using relative paths guarantees `vmstate.bin` restores cleanly into any forked sandbox's own
/// working directory with zero `EADDRINUSE`, zero shared RW ext4 corruption, and zero proxy hijacking.
const REL_VSOCK_SOCKET: &str = "vsock.sock";
const REL_ROOTFS_IMAGE: &str = "rootfs.ext4";
const GUEST_CA_CERT_PATH: &str = "/etc/fleet/ca.pem";

pub struct FirecrackerSupervisorConfig {
    pub sandbox_id: SandboxId,
    pub socket: PathBuf,
    pub firecracker_bin: PathBuf,
    pub vcpus: u8,
    pub memory_mib: u32,
    pub kernel: Option<PathBuf>,
    pub initrd: Option<PathBuf>,
    pub rootfs: Option<PathBuf>,
    pub vsock_socket: Option<PathBuf>,
    pub vsock_port: u32,
    pub proxy_target: Option<String>,
    pub proxy_vsock_port: u32,
    pub ca_cert: Option<PathBuf>,
    pub restore_state: Option<PathBuf>,
    pub restore_mem: Option<PathBuf>,
    pub restore_rootfs: Option<PathBuf>,
    pub persistent_rootfs: Option<PathBuf>,
}

pub struct RunningFirecrackerVm {
    pub api_socket: PathBuf,
    pub vm_workdir: PathBuf,
    pub vsock_socket: PathBuf,
    pub vsock_port: u32,
    pub proxy_vsock_socket: Option<PathBuf>,
    pub child: tokio::process::Child,
    bridge_shut_tx: watch::Sender<bool>,
    proxy_bridge_task: Option<tokio::task::JoinHandle<()>>,
}

impl RunningFirecrackerVm {
    pub fn transport(&self) -> GuestVsockTransport {
        GuestVsockTransport::FirecrackerHybrid {
            uds_path: self.vsock_socket.clone(),
            guest_port: self.vsock_port,
        }
    }

    pub async fn shutdown_and_cleanup(mut self, ctrl_sock: &Path) {
        let transport = self.transport();
        let _ = request_guest_shutdown_over(&transport).await;
        let api = FirecrackerApiClient::new(&self.api_socket);
        let _ = timeout(Duration::from_millis(500), api.send_ctrl_alt_del()).await;

        if timeout(Duration::from_secs(2), self.child.wait())
            .await
            .is_err()
        {
            let _ = self.child.kill().await;
            let _ = timeout(Duration::from_secs(1), self.child.wait()).await;
        }
        let _ = self.bridge_shut_tx.send(true);
        if let Some(task) = self.proxy_bridge_task.take() {
            let _ = timeout(Duration::from_secs(1), task).await;
        }
        cleanup_firecracker_paths(
            ctrl_sock,
            &self.api_socket,
            &self.vm_workdir,
            &self.vsock_socket,
            self.proxy_vsock_socket.as_deref(),
        )
        .await;
    }
}

/// Spawns `firecracker --api-sock <api_sock> --id <sandbox_id>` inside a private `0o700` per-sandbox
/// working directory (`<base>.d/`). Uses relative `vsock.sock` and CoW-cloned `rootfs.ext4` so
/// concurrent sandboxes and Tier 3 memory-snapshot forks never collide on sockets or block images.
pub async fn start_firecracker_vm(
    cfg: FirecrackerSupervisorConfig,
) -> Result<(UnixListener, RunningFirecrackerVm), Box<dyn std::error::Error>> {
    let validated_proxy_target = match &cfg.proxy_target {
        Some(raw) => Some(parse_loopback_proxy_target(raw)?),
        None => None,
    };

    let api_socket = derive_sibling_path(&cfg.socket, "fc");
    let vm_workdir = derive_sibling_path(&cfg.socket, "d");
    let vsock_socket = cfg
        .vsock_socket
        .clone()
        .unwrap_or_else(|| vm_workdir.join(REL_VSOCK_SOCKET));
    if vsock_socket == cfg.socket || vsock_socket == api_socket {
        return Err(
            "--vsock-socket must differ from --socket and the Firecracker API socket".into(),
        );
    }
    // Firecracker routes guest->host vsock connections on port P to `<uds_path>_<P>`.
    let proxy_vsock_socket = validated_proxy_target.as_ref().map(|_| {
        PathBuf::from(format!(
            "{}_{}",
            vsock_socket.display(),
            cfg.proxy_vsock_port
        ))
    });

    validate_unix_socket_path_len(&cfg.socket)?;
    validate_unix_socket_path_len(&api_socket)?;
    validate_unix_socket_path_len(&vsock_socket)?;
    if let Some(px) = &proxy_vsock_socket {
        validate_unix_socket_path_len(px)?;
    }

    let is_restore = match (&cfg.restore_state, &cfg.restore_mem) {
        (Some(state), Some(mem)) => {
            if !state.is_file() || !mem.is_file() {
                return Err(format!(
                    "firecracker restore files must exist as regular files: state='{}', mem='{}'",
                    state.display(),
                    mem.display()
                )
                .into());
            }
            let restore_disk = cfg.restore_rootfs.as_ref().ok_or(
                "--restore-rootfs is required for Firecracker Tier 3 memory restore so the restored VM uses its own CoW ext4 disk",
            )?;
            if !restore_disk.is_file() {
                return Err(format!(
                    "firecracker restore rootfs '{}' not found",
                    restore_disk.display()
                )
                .into());
            }
            true
        }
        (None, None) => {
            let kernel = cfg
                .kernel
                .as_ref()
                .ok_or("--kernel is required for firecracker cold boot")?;
            let rootfs = cfg
                .rootfs
                .as_ref()
                .ok_or("--rootfs is required for firecracker cold boot")?;
            if !kernel.is_file() {
                return Err(format!("firecracker kernel '{}' not found", kernel.display()).into());
            }
            if !rootfs.is_file() {
                return Err(
                    format!("firecracker rootfs image '{}' not found", rootfs.display()).into(),
                );
            }
            if let Some(initrd) = &cfg.initrd {
                if !initrd.is_file() {
                    return Err(
                        format!("firecracker initrd '{}' not found", initrd.display()).into(),
                    );
                }
                if initrd.to_str().is_none() {
                    return Err("firecracker --initrd path must be valid UTF-8".into());
                }
            }
            false
        }
        _ => {
            return Err("both --restore-state and --restore-mem must be supplied together".into());
        }
    };

    if let Some(ca) = &cfg.ca_cert {
        if !ca.is_file() {
            return Err(format!("ephemeral CA cert '{}' not found", ca.display()).into());
        }
    }

    prepare_socket_path(&cfg.socket).await?;
    prepare_socket_path(&api_socket).await?;
    prepare_private_workdir(&vm_workdir).await?;
    if vsock_socket.parent() != Some(vm_workdir.as_path()) {
        prepare_socket_path(&vsock_socket).await?;
    }

    // Stage the sandbox's writable ext4 rootfs at `<vm_workdir>/rootfs.ext4`:
    // - On Tier 3 memory restore, `cfg.restore_rootfs` is ALREADY a private per-sandbox CoW clone
    //   created by `fleet-storage`; symlink `<vm_workdir>/rootfs.ext4` directly to it (inside our
    //   private `0o700` `vm_workdir`) to eliminate a redundant 128 MiB+ copy across filesystems.
    // - On cold boot, copy the immutable base image via `copy_private_file` so we NEVER mount a
    //   shared host ext4 RW.
    let sandbox_rootfs = vm_workdir.join(REL_ROOTFS_IMAGE);
    let stage_res = if is_restore {
        let restore_rootfs = cfg
            .restore_rootfs
            .as_deref()
            .ok_or("missing --restore-rootfs")?;
        link_private_restore_rootfs(restore_rootfs, &sandbox_rootfs).await
    } else {
        let base_rootfs = cfg.rootfs.as_deref().ok_or("missing --rootfs")?;
        stage_cold_boot_rootfs(
            base_rootfs,
            cfg.persistent_rootfs.as_deref(),
            &sandbox_rootfs,
        )
        .await
    };
    if let Err(err) = stage_res {
        cleanup_firecracker_paths(
            &cfg.socket,
            &api_socket,
            &vm_workdir,
            &vsock_socket,
            proxy_vsock_socket.as_deref(),
        )
        .await;
        return Err(err);
    }

    let (bridge_shut_tx, bridge_shut_rx) = watch::channel(false);
    let proxy_bridge_task = match (&proxy_vsock_socket, validated_proxy_target) {
        (Some(px_sock), Some(target)) => match bind_private_unix_listener(px_sock).await {
            Ok(px_listener) => Some(spawn_host_proxy_bridge(px_listener, target, bridge_shut_rx)),
            Err(err) => {
                cleanup_firecracker_paths(
                    &cfg.socket,
                    &api_socket,
                    &vm_workdir,
                    &vsock_socket,
                    proxy_vsock_socket.as_deref(),
                )
                .await;
                return Err(err);
            }
        },
        _ => None,
    };

    let debug_console = debug_console_enabled();
    let mut cmd = tokio::process::Command::new(&cfg.firecracker_bin);
    cmd.env_clear();
    for key in ["PATH", "RUST_LOG", "TMPDIR", "HOME"] {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    cmd.current_dir(&vm_workdir)
        .arg("--api-sock")
        .arg(&api_socket)
        .arg("--id")
        .arg(cfg.sandbox_id.as_str())
        .stdin(Stdio::null())
        .stdout(if debug_console {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            let _ = bridge_shut_tx.send(true);
            cleanup_firecracker_paths(
                &cfg.socket,
                &api_socket,
                &vm_workdir,
                &vsock_socket,
                proxy_vsock_socket.as_deref(),
            )
            .await;
            return Err(format!(
                "failed spawning firecracker '{}': {err}",
                cfg.firecracker_bin.display()
            )
            .into());
        }
    };

    let stderr_ring = Arc::new(Mutex::new(Vec::<u8>::new()));
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(drain_child_stderr_forever(stderr, Arc::clone(&stderr_ring)));
    }
    if debug_console {
        if let Some(stdout) = child.stdout.take() {
            tokio::spawn(drain_child_stderr_forever(stdout, Arc::clone(&stderr_ring)));
        }
    }

    let fail_and_cleanup = |mut child: tokio::process::Child,
                            bridge_shut_tx: watch::Sender<bool>,
                            ctrl: PathBuf,
                            api_s: PathBuf,
                            workdir: PathBuf,
                            vs_s: PathBuf,
                            px_s: Option<PathBuf>,
                            msg: String| async move {
        let _ = child.kill().await;
        let _ = timeout(Duration::from_secs(1), child.wait()).await;
        let _ = bridge_shut_tx.send(true);
        cleanup_firecracker_paths(&ctrl, &api_s, &workdir, &vs_s, px_s.as_deref()).await;
        Err::<(UnixListener, RunningFirecrackerVm), Box<dyn std::error::Error>>(msg.into())
    };

    // Wait for Firecracker's API Unix socket to come up and enforce `0o600` permissions.
    let api_deadline = Instant::now() + FIRECRACKER_API_READY_TIMEOUT;
    let mut api_attempt: u32 = 0;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                sleep(Duration::from_millis(20)).await;
                let err_tail = read_ring_snapshot(&stderr_ring);
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!(
                        "firecracker exited before API socket was ready ({status}); stderr: {err_tail}"
                    ),
                )
                .await;
            }
            Ok(None) => {}
            Err(err) => {
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!("failed polling firecracker exit status: {err}"),
                )
                .await;
            }
        }
        if UnixStream::connect(&api_socket).await.is_ok() {
            if let Err(err) = enforce_private_file_mode(&api_socket).await {
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!("failed setting 0600 on firecracker API socket: {err}"),
                )
                .await;
            }
            break;
        }
        if Instant::now() >= api_deadline {
            let err_tail = read_ring_snapshot(&stderr_ring);
            let msg = format!(
                "timed out waiting for firecracker API socket '{}'; stderr: {err_tail}",
                api_socket.display()
            );
            return fail_and_cleanup(
                child,
                bridge_shut_tx,
                cfg.socket,
                api_socket,
                vm_workdir,
                vsock_socket,
                proxy_vsock_socket,
                msg,
            )
            .await;
        }
        sleep(next_poll_delay(api_attempt)).await;
        api_attempt = api_attempt.saturating_add(1);
    }

    let api = FirecrackerApiClient::new(&api_socket);
    let vsock_cfg_path = if cfg.vsock_socket.is_some() {
        vsock_socket.to_string_lossy().into_owned()
    } else {
        REL_VSOCK_SOCKET.to_string()
    };

    let boot_res: Result<(), Box<dyn std::error::Error>> = async {
        if is_restore {
            let state_path = cfg
                .restore_state
                .as_deref()
                .ok_or("missing --restore-state")?;
            let mem_path = cfg.restore_mem.as_deref().ok_or("missing --restore-mem")?;
            api.load_snapshot(&state_path.to_string_lossy(), &mem_path.to_string_lossy())
                .await?;
        } else {
            let kernel = cfg.kernel.as_deref().ok_or("missing --kernel")?;
            let mut boot_args = default_firecracker_boot_args(cfg.vsock_port);
            if proxy_vsock_socket.is_some() {
                boot_args.push_str(&format!(" --proxy-vsock-port {}", cfg.proxy_vsock_port));
            }
            let initrd_str = match &cfg.initrd {
                Some(p) => Some(p.to_str().ok_or("non-UTF-8 --initrd path")?),
                None => None,
            };
            api.configure_machine(cfg.vcpus, cfg.memory_mib).await?;
            api.configure_boot_source(&kernel.to_string_lossy(), &boot_args, initrd_str)
                .await?;
            // Relative `rootfs.ext4` and `vsock.sock` resolve inside `vm_workdir`, enabling
            // collision-free Tier 3 memory snapshot restores across concurrent forks.
            api.configure_rootfs(REL_ROOTFS_IMAGE, false).await?;
            api.configure_vsock(FIRECRACKER_GUEST_CID, &vsock_cfg_path)
                .await?;
            api.start_instance().await?;
        }
        Ok(())
    }
    .await;

    if let Err(err) = boot_res {
        let err_tail = read_ring_snapshot(&stderr_ring);
        return fail_and_cleanup(
            child,
            bridge_shut_tx,
            cfg.socket,
            api_socket,
            vm_workdir,
            vsock_socket,
            proxy_vsock_socket,
            format!("firecracker boot/restore failed: {err}; stderr: {err_tail}"),
        )
        .await;
    }

    let transport = GuestVsockTransport::FirecrackerHybrid {
        uds_path: vsock_socket.clone(),
        guest_port: cfg.vsock_port,
    };

    let agent_deadline = Instant::now() + FIRECRACKER_AGENT_BOOT_TIMEOUT;
    let mut agent_attempt: u32 = 0;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                sleep(Duration::from_millis(20)).await;
                let err_tail = read_ring_snapshot(&stderr_ring);
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!(
                        "firecracker exited before fleet-agent became ready ({status}); stderr: {err_tail}"
                    ),
                )
                .await;
            }
            Ok(None) => {}
            Err(err) => {
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!("failed polling firecracker exit status: {err}"),
                )
                .await;
            }
        }
        if probe_guest_agent_over(&transport).await.is_ok() {
            if let Err(err) = enforce_private_file_mode(&vsock_socket).await {
                return fail_and_cleanup(
                    child,
                    bridge_shut_tx,
                    cfg.socket,
                    api_socket,
                    vm_workdir,
                    vsock_socket,
                    proxy_vsock_socket,
                    format!("failed setting 0600 on firecracker vsock socket: {err}"),
                )
                .await;
            }
            break;
        }
        if Instant::now() >= agent_deadline {
            let err_tail = read_ring_snapshot(&stderr_ring);
            let msg = format!(
                "timed out waiting for guest fleet-agent via firecracker vsock '{}'; stderr: {err_tail}",
                vsock_socket.display()
            );
            return fail_and_cleanup(
                child,
                bridge_shut_tx,
                cfg.socket,
                api_socket,
                vm_workdir,
                vsock_socket,
                proxy_vsock_socket,
                msg,
            )
            .await;
        }
        sleep(next_poll_delay(agent_attempt)).await;
        agent_attempt = agent_attempt.saturating_add(1);
    }

    // Push the sandbox's fresh ephemeral MITM CA cert into guest `/etc/fleet/ca.pem` over vsock
    // so TLS MITM secret substitution works identically on both cold boot and Tier 3 memory restore.
    if let Some(ca_host_path) = &cfg.ca_cert {
        if let Err(err) = push_ca_cert_to_guest(&transport, ca_host_path).await {
            return fail_and_cleanup(
                child,
                bridge_shut_tx,
                cfg.socket,
                api_socket,
                vm_workdir,
                vsock_socket,
                proxy_vsock_socket,
                format!("failed staging ephemeral CA cert into Firecracker guest: {err}"),
            )
            .await;
        }
    }

    let listener = match bind_private_unix_listener(&cfg.socket).await {
        Ok(l) => l,
        Err(err) => {
            return fail_and_cleanup(
                child,
                bridge_shut_tx,
                cfg.socket,
                api_socket,
                vm_workdir,
                vsock_socket,
                proxy_vsock_socket,
                format!("failed binding shim control socket: {err}"),
            )
            .await;
        }
    };

    info!(
        sandbox_id = %cfg.sandbox_id,
        socket = %cfg.socket.display(),
        api = %api_socket.display(),
        vsock = %vsock_socket.display(),
        restored = is_restore,
        pid = std::process::id(),
        "fleet-shim ready (firecracker)"
    );

    Ok((
        listener,
        RunningFirecrackerVm {
            api_socket,
            vm_workdir,
            vsock_socket,
            vsock_port: cfg.vsock_port,
            proxy_vsock_socket,
            child,
            bridge_shut_tx,
            proxy_bridge_task,
        },
    ))
}

/// Pauses the Firecracker VM, writes full vCPU/device state + RAM (`PUT /snapshot/create`),
/// copies the CoW ext4 block image (`<vm_workdir>/rootfs.ext4 -> disk_path`) **while still paused**
/// so RAM and disk capture the exact same point in time, and unconditionally resumes the VM.
pub async fn capture_firecracker_memory_snapshot(
    api_socket: &Path,
    vm_workdir: &Path,
    state_path: &str,
    mem_path: &str,
    disk_path: Option<&str>,
) -> Result<(u64, u64), String> {
    if state_path.is_empty()
        || mem_path.is_empty()
        || state_path.contains('\0')
        || mem_path.contains('\0')
        || !Path::new(state_path).is_absolute()
        || !Path::new(mem_path).is_absolute()
    {
        return Err(
            "memory snapshot state_path and mem_path must be absolute paths without NUL".into(),
        );
    }
    if let Some(dp) = disk_path {
        if dp.is_empty() || dp.contains('\0') || !Path::new(dp).is_absolute() {
            return Err("memory snapshot disk_path must be an absolute path without NUL".into());
        }
    }

    let api = FirecrackerApiClient::new(api_socket);
    api.pause_vm()
        .await
        .map_err(|err| format!("failed pausing firecracker VM: {err}"))?;

    let capture_res: Result<(), String> = async {
        api.create_snapshot(state_path, mem_path)
            .await
            .map_err(|err| format!("firecracker snapshot/create failed: {err}"))?;

        if let Some(dp) = disk_path {
            let live_rootfs = vm_workdir.join(REL_ROOTFS_IMAGE);
            if live_rootfs.is_file() {
                copy_private_file(&live_rootfs, Path::new(dp), true)
                    .await
                    .map_err(|err| format!("failed capturing paused Firecracker rootfs: {err}"))?;
            }
        }
        Ok(())
    }
    .await;

    let resume_res = api.resume_vm().await;

    if let Err(capture_err) = capture_res {
        if let Err(resume_err) = resume_res {
            warn!(error = %resume_err, "failed resuming firecracker VM after snapshot error");
        }
        return Err(capture_err);
    }
    if let Err(resume_err) = resume_res {
        return Err(format!(
            "firecracker snapshot succeeded but resuming VM failed: {resume_err}"
        ));
    }

    let state_bytes = tokio::fs::metadata(state_path)
        .await
        .map_err(|err| format!("snapshot state file '{state_path}' missing after capture: {err}"))?
        .len();
    let mem_bytes = tokio::fs::metadata(mem_path)
        .await
        .map_err(|err| format!("snapshot memory file '{mem_path}' missing after capture: {err}"))?
        .len();

    Ok((state_bytes, mem_bytes))
}

fn default_firecracker_boot_args(vsock_port: u32) -> String {
    let debug_console = debug_console_enabled();
    #[cfg(target_arch = "aarch64")]
    let console_prefix = if debug_console {
        "console=ttyAMA0 keep_bootcon panic=1 pci=off"
    } else {
        "quiet loglevel=0 panic=1 pci=off"
    };
    #[cfg(not(target_arch = "aarch64"))]
    let console_prefix = if debug_console {
        "console=ttyS0 reboot=k panic=1 pci=off"
    } else {
        "quiet loglevel=0 8250.nr_uarts=0 reboot=k panic=1 pci=off"
    };

    format!("{console_prefix} init=/sbin/fleet-agent -- --vsock-port {vsock_port}")
}

async fn push_ca_cert_to_guest(
    transport: &GuestVsockTransport,
    ca_host_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let pem_bytes = tokio::fs::read(ca_host_path).await?;
    let mut stream = connect_agent_session_over(transport).await?;
    timeout(Duration::from_secs(5), async {
        write_frame(
            &mut stream,
            &AgentRequest::FsWrite {
                path: GUEST_CA_CERT_PATH.to_string(),
                data: pem_bytes,
            },
        )
        .await?;
        match read_frame::<_, AgentResponse>(&mut stream).await? {
            Some(AgentResponse::FsWriteOk { .. }) => Ok::<_, Box<dyn std::error::Error>>(()),
            Some(AgentResponse::Error { message, .. }) => Err(message.into()),
            other => Err(format!("unexpected guest FsWrite response: {other:?}").into()),
        }
    })
    .await
    .map_err(|_| "timed out pushing ephemeral CA cert to Firecracker guest")??;
    Ok(())
}

async fn prepare_private_workdir(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tokio::fs::remove_dir_all(dir).await;
    tokio::fs::create_dir_all(dir).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).await?;
    }
    Ok(())
}

/// Stages the disk for a cold boot at `dst` inside the private `vm_workdir`.
///
/// Without a persistent image the base image is copied (the VM disk is discarded on stop). With
/// one, the base image only seeds it the first time; afterwards `dst` links to it, so writes
/// survive `cleanup_firecracker_paths` and a later `start` boots the same disk.
async fn stage_cold_boot_rootfs(
    base: &Path,
    persistent: Option<&Path>,
    dst: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(persistent) = persistent else {
        return copy_private_file(base, dst, false).await;
    };
    if tokio::fs::symlink_metadata(persistent).await.is_err() {
        // Seed through a temp file and rename so a crash or full disk mid-copy can never leave a
        // truncated image that every later start would boot.
        let mut tmp_name = persistent.as_os_str().to_os_string();
        tmp_name.push(".seeding");
        let tmp = PathBuf::from(tmp_name);
        let _ = tokio::fs::remove_file(&tmp).await;
        if let Err(err) = copy_private_file(base, &tmp, false).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(err);
        }
        if let Err(err) = tokio::fs::rename(&tmp, persistent).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(err.into());
        }
    }
    link_private_restore_rootfs(persistent, dst).await
}

async fn link_private_restore_rootfs(
    src: &Path,
    dst: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let src_buf = src.to_path_buf();
    let dst_buf = dst.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<(), std::io::Error> {
        let meta = std::fs::symlink_metadata(&src_buf)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "restore rootfs image must be a regular non-symlink file",
            ));
        }
        // Canonicalize to an absolute path so relative `--restore-rootfs` inputs resolve
        // unambiguously from inside `<vm_workdir>`.
        let canonical_src = std::fs::canonicalize(&src_buf)?;
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&canonical_src, &dst_buf)?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            std::fs::copy(&canonical_src, &dst_buf)?;
            Ok(())
        }
    })
    .await??;
    Ok(())
}

async fn copy_private_file(
    src: &Path,
    dst: &Path,
    allow_host_symlink: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let src_buf = src.to_path_buf();
    let dst_buf = dst.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<(), std::io::Error> {
        let resolved = if allow_host_symlink {
            let canonical = std::fs::canonicalize(&src_buf)?;
            let meta = std::fs::symlink_metadata(&canonical)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "resolved rootfs image must be a regular file",
                ));
            }
            canonical
        } else {
            let meta = std::fs::symlink_metadata(&src_buf)?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "source rootfs image must be a regular non-symlink file",
                ));
            }
            src_buf
        };
        if let Ok(dst_meta) = std::fs::symlink_metadata(&dst_buf) {
            if dst_meta.file_type().is_symlink() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "destination rootfs path must not be a symlink",
                ));
            }
        }
        std::fs::copy(&resolved, &dst_buf)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dst_buf, std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    })
    .await??;
    Ok(())
}

async fn enforce_private_file_mode(path: &Path) -> Result<(), std::io::Error> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

async fn cleanup_firecracker_paths(
    ctrl_sock: &Path,
    api_sock: &Path,
    vm_workdir: &Path,
    vsock_sock: &Path,
    proxy_sock: Option<&Path>,
) {
    let _ = tokio::fs::remove_file(ctrl_sock).await;
    let _ = tokio::fs::remove_file(api_sock).await;
    let _ = tokio::fs::remove_file(vsock_sock).await;
    if let Some(px) = proxy_sock {
        let _ = tokio::fs::remove_file(px).await;
    }
    let _ = tokio::fs::remove_dir_all(vm_workdir).await;
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    use super::*;

    #[tokio::test]
    async fn capture_memory_snapshot_pauses_captures_ram_and_disk_and_always_resumes_on_error()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = std::env::temp_dir().join(format!("fleet-fc-snap-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp)?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(tmp.clone());

        let workdir = tmp.join("vm.d");
        std::fs::create_dir_all(&workdir)?;
        std::fs::write(workdir.join(REL_ROOTFS_IMAGE), b"live-ext4-image-bytes")?;

        let api_sock = tmp.join("fc.sock");
        let listener = UnixListener::bind(&api_sock)?;
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let calls_srv = Arc::clone(&calls);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = listener.accept().await else {
                    break;
                };
                let calls_srv = Arc::clone(&calls_srv);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 512];
                    let hdr_end = loop {
                        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break p;
                        }
                        let Ok(n) = s.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    };
                    let head = String::from_utf8_lossy(&buf[..hdr_end]).into_owned();
                    let req_line = head.lines().next().unwrap_or("").to_string();
                    let cl = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    let mut body = buf[hdr_end + 4..].to_vec();
                    while body.len() < cl {
                        let Ok(n) = s.read(&mut chunk).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        body.extend_from_slice(&chunk[..n]);
                    }
                    let json: serde_json::Value =
                        serde_json::from_slice(&body[..cl]).unwrap_or(serde_json::Value::Null);
                    let tag = if req_line.starts_with("PATCH /vm") {
                        format!(
                            "PATCH /vm {}",
                            json.get("state").and_then(|v| v.as_str()).unwrap_or("")
                        )
                    } else {
                        req_line.clone()
                    };
                    if let Ok(mut g) = calls_srv.lock() {
                        g.push(tag);
                    }

                    if req_line.starts_with("PUT /snapshot/create") {
                        let sp = json
                            .get("snapshot_path")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let mp = json
                            .get("mem_file_path")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        if sp.contains("fail") {
                            let err = r#"{"fault_message":"disk full"}"#;
                            let resp = format!(
                                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n{err}",
                                err.len()
                            );
                            let _ = s.write_all(resp.as_bytes()).await;
                            return;
                        }
                        let _ = std::fs::write(sp, b"fc-vmstate-bytes");
                        let _ = std::fs::write(mp, b"fc-guest-ram-bytes");
                    }
                    let _ = s
                        .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                        .await;
                });
            }
        });

        let ok_state = tmp.join("ok_vmstate.bin");
        let ok_mem = tmp.join("ok_mem.bin");
        let ok_disk = tmp.join("ok_rootfs.ext4");
        let (sb, mb) = capture_firecracker_memory_snapshot(
            &api_sock,
            &workdir,
            &ok_state.to_string_lossy(),
            &ok_mem.to_string_lossy(),
            Some(&ok_disk.to_string_lossy()),
        )
        .await
        .map_err(std::io::Error::other)?;
        assert_eq!(sb, "fc-vmstate-bytes".len() as u64);
        assert_eq!(mb, "fc-guest-ram-bytes".len() as u64);
        assert_eq!(std::fs::read(&ok_disk)?, b"live-ext4-image-bytes");

        // Even when PUT /snapshot/create fails, PATCH /vm Resumed MUST still be sent!
        let fail_state = tmp.join("fail_vmstate.bin");
        let fail_mem = tmp.join("fail_mem.bin");
        let fail_res = capture_firecracker_memory_snapshot(
            &api_sock,
            &workdir,
            &fail_state.to_string_lossy(),
            &fail_mem.to_string_lossy(),
            None,
        )
        .await;
        assert!(fail_res.is_err());

        srv.abort();
        let recorded = calls.lock().map(|g| g.clone()).unwrap_or_default();
        assert_eq!(
            recorded,
            vec![
                "PATCH /vm Paused",
                "PUT /snapshot/create HTTP/1.1",
                "PATCH /vm Resumed",
                "PATCH /vm Paused",
                "PUT /snapshot/create HTTP/1.1",
                "PATCH /vm Resumed",
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn persistent_rootfs_is_seeded_once_survives_cleanup_and_is_reused()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = std::env::temp_dir().join(format!(
            "fleet-fc-persist-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        std::fs::create_dir_all(&tmp)?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = Cleanup(tmp.clone());

        let base = tmp.join("base.ext4");
        std::fs::write(&base, b"base-image")?;
        let persistent = tmp.join("persistent.ext4");

        // First boot seeds the persistent image from the base image and links the workdir to it.
        let workdir_1 = tmp.join("vm1");
        std::fs::create_dir_all(&workdir_1)?;
        let dst_1 = workdir_1.join("rootfs.ext4");
        stage_cold_boot_rootfs(&base, Some(&persistent), &dst_1).await?;
        assert_eq!(std::fs::read(&persistent)?, b"base-image");

        // The guest writes through the link, then the VM stops and its workdir is removed.
        std::fs::write(&dst_1, b"guest-wrote-this")?;
        std::fs::remove_dir_all(&workdir_1)?;
        assert_eq!(std::fs::read(&persistent)?, b"guest-wrote-this");

        // The next boot reuses the same disk instead of re-seeding it from the base image.
        let workdir_2 = tmp.join("vm2");
        std::fs::create_dir_all(&workdir_2)?;
        let dst_2 = workdir_2.join("rootfs.ext4");
        stage_cold_boot_rootfs(&base, Some(&persistent), &dst_2).await?;
        assert_eq!(std::fs::read(&dst_2)?, b"guest-wrote-this");

        // A failed seeding (missing base image) leaves neither a truncated image nor a temp file
        // behind, so a later start cannot boot garbage.
        let bad_persistent = tmp.join("never-seeded.ext4");
        let dst_bad = tmp.join("bad.ext4");
        assert!(
            stage_cold_boot_rootfs(
                &tmp.join("missing-base.ext4"),
                Some(&bad_persistent),
                &dst_bad
            )
            .await
            .is_err()
        );
        assert!(!bad_persistent.exists());
        assert!(!tmp.join("never-seeded.ext4.seeding").exists());

        // Without a persistent image the base image is copied, never linked.
        let dst_3 = tmp.join("plain.ext4");
        stage_cold_boot_rootfs(&base, None, &dst_3).await?;
        assert!(!std::fs::symlink_metadata(&dst_3)?.file_type().is_symlink());
        assert_eq!(std::fs::read(&dst_3)?, b"base-image");
        Ok(())
    }

    #[tokio::test]
    async fn restore_rootfs_link_fork_of_fork_snapshot_and_cleanup_preserve_target()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = std::env::temp_dir().join(format!(
            "fleet-fc-link-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp)?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(tmp.clone());

        let store_dir = tmp.join("sandbox-store");
        let workdir = tmp.join("vm.d");
        std::fs::create_dir_all(&store_dir)?;
        prepare_private_workdir(&workdir).await?;

        let restore_rootfs = store_dir.join("restore_rootfs.ext4");
        std::fs::write(&restore_rootfs, b"forked-ext4-contents")?;

        // Leaf symlink as `--restore-rootfs` must be rejected.
        #[cfg(unix)]
        {
            let bad_link = store_dir.join("evil.ext4");
            std::os::unix::fs::symlink(&restore_rootfs, &bad_link)?;
            assert!(
                link_private_restore_rootfs(&bad_link, &workdir.join("bad.ext4"))
                    .await
                    .is_err()
            );
        }

        // Linking a regular restore rootfs (including via relative path) produces a valid
        // absolute symlink inside `workdir` that `copy_private_file(..., true)` can snapshot.
        let linked_rootfs = workdir.join(REL_ROOTFS_IMAGE);
        link_private_restore_rootfs(&restore_rootfs, &linked_rootfs).await?;
        assert!(linked_rootfs.is_file());
        #[cfg(unix)]
        {
            let target = std::fs::read_link(&linked_rootfs)?;
            assert!(
                target.is_absolute(),
                "restore rootfs link target must be canonical absolute path"
            );
        }

        // Simulate fork-of-a-fork snapshot capture through the host-only workdir symlink.
        let captured_disk = tmp.join("fork_of_fork.ext4");
        copy_private_file(&linked_rootfs, &captured_disk, true).await?;
        assert_eq!(std::fs::read(&captured_disk)?, b"forked-ext4-contents");

        // Destination symlink must be rejected by `copy_private_file`.
        #[cfg(unix)]
        {
            let dst_victim = tmp.join("victim.txt");
            std::fs::write(&dst_victim, b"keep-me")?;
            let dst_link = tmp.join("dst_link.ext4");
            std::os::unix::fs::symlink(&dst_victim, &dst_link)?;
            assert!(
                copy_private_file(&linked_rootfs, &dst_link, true)
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&dst_victim)?, b"keep-me");
        }

        // Cleaning up `vm_workdir` removes the symlink without deleting `restore_rootfs.ext4`.
        cleanup_firecracker_paths(
            &tmp.join("ctrl.sock"),
            &tmp.join("api.sock"),
            &workdir,
            &workdir.join(REL_VSOCK_SOCKET),
            None,
        )
        .await;
        assert!(!workdir.exists());
        assert!(restore_rootfs.is_file());
        assert_eq!(std::fs::read(&restore_rootfs)?, b"forked-ext4-contents");
        Ok(())
    }
}
