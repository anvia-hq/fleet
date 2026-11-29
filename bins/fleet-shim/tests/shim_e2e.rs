use std::path::PathBuf;
use std::sync::Arc;

use fleet_core::{SandboxConfig, SandboxSource, SandboxState};
use fleet_engine::FleetEngine;
use fleet_proto::{ExecRequest, OwnerId, SandboxId, WorkspaceId};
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

    let stopped = engine.stop(&record.id, Some(&owner)).await?;
    assert_eq!(stopped.state, SandboxState::Stopped);
    assert!(stopped.control_socket.is_none());

    engine.destroy(&record.id, Some(&owner), false).await?;
    Ok(())
}
