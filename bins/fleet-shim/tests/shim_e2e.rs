use std::path::PathBuf;
use std::sync::Arc;

use fleet_core::{PtyOutputEvent, SandboxConfig, SandboxSource, SandboxState};
use fleet_engine::FleetEngine;
use fleet_proto::{ExecRequest, OwnerId, PtyOpenRequest, SandboxId, WorkspaceId};
use fleet_vmm::{ShimClient, ShimDriverConfig, ShimVmDriver};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn shim_driver_runs_full_sandbox_lifecycle_over_unix_socket()
-> Result<(), Box<dyn std::error::Error>> {
    let shim_bin = PathBuf::from(env!("CARGO_BIN_EXE_fleet-shim"));
    let run_dir = PathBuf::from(format!("/tmp/fleet-shim-e2e-{}", std::process::id()));
    let _cleanup = TempDirGuard(run_dir.clone());

    let driver = Arc::new(ShimVmDriver::new(ShimDriverConfig::new(
        shim_bin, &run_dir, "mock",
    )));
    let engine = FleetEngine::new(driver);

    let owner = OwnerId::new("test-agent")?;
    let config = SandboxConfig::new(
        SandboxId::new("sbx_shim_e2e")?,
        WorkspaceId::new("ws_e2e")?,
        owner.clone(),
        SandboxSource::Image {
            reference: "ghcr.io/fleet/dev:latest".into(),
        },
    );

    let record = engine.create(config).await?;
    assert_eq!(record.state, SandboxState::Running);
    assert!(record.shim_pid.is_some());
    let socket_path = record
        .control_socket
        .as_deref()
        .map(PathBuf::from)
        .ok_or("expected control_socket")?;
    assert!(socket_path.exists());

    // Open an idle connection to prove concurrent accept loop never blocks subsequent RPCs.
    let _idle_conn = tokio::net::UnixStream::connect(&socket_path).await?;
    let status = ShimClient::new(&socket_path).status().await?;
    assert_eq!(status.sandbox_id, record.id);
    assert_eq!(Some(status.pid), record.shim_pid);

    let mut req = ExecRequest::new(vec!["echo".into(), "hello-shim".into()]);
    req.timeout_ms = Some(5_000);

    let out = engine.exec(&record.id, Some(&owner), req).await?;
    assert_eq!(out.exit_code, 0);
    assert!(!out.timed_out);
    assert_eq!(out.stdout, b"hello-shim\n");

    engine.sync_fs(&record.id, Some(&owner)).await?;

    // Interactive PTY over shim Unix socket (input + resize + exit code).
    let mut pty = engine
        .open_pty(&record.id, Some(&owner), PtyOpenRequest::new_shell(80, 24))
        .await?;
    pty.writer.resize(110, 35).await?;
    pty.writer
        .write_input(b"stty size\necho hi-pty\nexit 9\n".to_vec())
        .await?;
    let mut pty_out = Vec::new();
    let pty_exit = loop {
        match pty.reader.next_event().await? {
            Some(PtyOutputEvent::Data(bytes)) => pty_out.extend_from_slice(&bytes),
            Some(PtyOutputEvent::Exit { exit_code }) => break exit_code,
            None => return Err("PTY stream ended before Exit event".into()),
        }
    };
    let pty_text = String::from_utf8_lossy(&pty_out);
    assert_eq!(pty_exit, 9);
    assert!(
        pty_text.contains("35 110"),
        "unexpected PTY output: {pty_text:?}"
    );
    assert!(
        pty_text.contains("hi-pty"),
        "unexpected PTY output: {pty_text:?}"
    );

    let stopped = engine.stop(&record.id, Some(&owner)).await?;
    assert_eq!(stopped.state, SandboxState::Stopped);
    assert!(stopped.control_socket.is_none());

    engine.destroy(&record.id, Some(&owner), false).await?;
    Ok(())
}

/// ADR 0014 against the real binary: the shim registers in its sandbox directory before booting,
/// a second shim for the same directory refuses to boot, and `stop_registered` finds and stops
/// the running one without any handle.
#[tokio::test]
async fn shim_registers_in_its_sandbox_directory_and_excludes_a_second_vm()
-> Result<(), Box<dyn std::error::Error>> {
    use fleet_core::{CoreError, VmDriver, VmLaunchSpec};
    use fleet_vmm::registration::{LockState, probe};

    let shim_bin = PathBuf::from(env!("CARGO_BIN_EXE_fleet-shim"));
    let run_dir = PathBuf::from(format!("/tmp/fleet-shim-reg-{}", std::process::id()));
    let _cleanup = TempDirGuard(run_dir.clone());
    let sandbox_dir = run_dir.join("sandbox");
    std::fs::create_dir_all(&sandbox_dir)?;

    let driver = ShimVmDriver::new(ShimDriverConfig::new(shim_bin, run_dir.join("run"), "mock"));
    let mut config = SandboxConfig::new(
        SandboxId::new("sbx_shim_reg")?,
        WorkspaceId::new("ws_e2e")?,
        OwnerId::new("test-agent")?,
        SandboxSource::Image {
            reference: "ghcr.io/fleet/dev:latest".into(),
        },
    );
    config.launch_spec = Some(VmLaunchSpec {
        rootfs_path: None,
        workspace_path: None,
        workspace_read_only: false,
        host_proxy_addr: None,
        ca_cert_path: None,
        restore_memory: None,
        persistent_disk_path: None,
        sandbox_dir: Some(sandbox_dir.to_string_lossy().into_owned()),
    });

    let first = driver.start(&config).await?;
    let LockState::Held(Some(registration)) = probe(&sandbox_dir)? else {
        return Err("the running shim must hold its sandbox directory".into());
    };
    assert_eq!(Some(registration.pid), first.pid);
    assert_eq!(registration.control_socket, first.control_socket);

    let second = driver.start(&config).await;
    assert!(
        matches!(second, Err(CoreError::ConcurrentModification { .. })),
        "{second:?}"
    );
    assert!(
        driver.is_alive(&first).await?,
        "the refused shim must not disturb the running one"
    );

    driver
        .stop_registered(&sandbox_dir.to_string_lossy())
        .await?;
    assert!(!driver.is_alive(&first).await?);
    assert_eq!(probe(&sandbox_dir)?, LockState::Free);
    Ok(())
}
