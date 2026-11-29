use std::path::PathBuf;
use std::process::Command;

struct TestSandboxGuard {
    fleet_bin: PathBuf,
    shim_bin: PathBuf,
    data_dir: PathBuf,
    run_dir: PathBuf,
    tmp_root: PathBuf,
    sandbox_id: Option<String>,
}

impl Drop for TestSandboxGuard {
    fn drop(&mut self) {
        if let Some(id) = &self.sandbox_id {
            let _ = Command::new(&self.fleet_bin)
                .arg("--driver")
                .arg("shim")
                .arg("--data-dir")
                .arg(&self.data_dir)
                .arg("--run-dir")
                .arg(&self.run_dir)
                .arg("--shim-bin")
                .arg(&self.shim_bin)
                .args(["rm", id, "--owner", "alice", "--force"])
                .output();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_root);
    }
}

#[test]
fn stateful_cli_persists_across_invocations_and_diffs_workspace()
-> Result<(), Box<dyn std::error::Error>> {
    let fleet_bin = PathBuf::from(env!("CARGO_BIN_EXE_fleet"));
    let shim_bin = fleet_bin
        .parent()
        .ok_or("fleet binary has no parent dir")?
        .join("fleet-shim");
    if !shim_bin.exists() {
        let status = Command::new("cargo")
            .args(["build", "-p", "fleet-shim"])
            .status()?;
        assert!(
            status.success(),
            "failed building fleet-shim for CLI e2e test"
        );
    }

    let tmp_root = PathBuf::from(format!("/tmp/fleet-cli-e2e-{}", std::process::id()));
    let data_dir = tmp_root.join("data");
    let run_dir = tmp_root.join("run");
    let base_ws = tmp_root.join("workspace");
    let export_dir = tmp_root.join("exported");
    std::fs::create_dir_all(&base_ws)?;
    std::fs::write(base_ws.join("hello.txt"), b"initial\n")?;

    let mut guard = TestSandboxGuard {
        fleet_bin: fleet_bin.clone(),
        shim_bin: shim_bin.clone(),
        data_dir: data_dir.clone(),
        run_dir: run_dir.clone(),
        tmp_root: tmp_root.clone(),
        sandbox_id: None,
    };

    let invoke = |args: &[&str]| -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let output = Command::new(&fleet_bin)
            .arg("--json")
            .arg("--driver")
            .arg("shim")
            .arg("--data-dir")
            .arg(&data_dir)
            .arg("--run-dir")
            .arg(&run_dir)
            .arg("--shim-bin")
            .arg(&shim_bin)
            .args(args)
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "fleet {:?} failed ({}): stdout={} stderr={}",
                args,
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(serde_json::from_slice(&output.stdout)?)
    };

    // 1. Create persistent sandbox with CoW workspace fork.
    let ws_arg = base_ws.to_string_lossy().into_owned();
    let created = invoke(&[
        "create",
        "--id",
        "sbx-cli-e2e",
        "--owner",
        "alice",
        "--workspace-dir",
        &ws_arg,
    ])?;
    guard.sandbox_id = Some("sbx-cli-e2e".into());
    assert_eq!(created["state"], "running");
    let fork_path = PathBuf::from(
        created["workspace_fork_path"]
            .as_str()
            .ok_or("missing workspace_fork_path")?,
    );
    assert!(fork_path.join("hello.txt").exists());

    // 2. Separate invocation lists the sandbox under owner=alice (and hides it from owner=bob).
    let alice_list = invoke(&["ls", "--owner", "alice"])?;
    assert_eq!(alice_list.as_array().map(Vec::len), Some(1));
    let bob_list = invoke(&["ls", "--owner", "bob"])?;
    assert_eq!(bob_list.as_array().map(Vec::len), Some(0));

    // 3. Separate invocation executes a command over the persisted shim socket.
    let exec = invoke(&[
        "exec",
        "sbx-cli-e2e",
        "--owner",
        "alice",
        "--",
        "echo",
        "persisted",
    ])?;
    assert_eq!(exec["exit_code"], 0);
    assert_eq!(exec["stdout"], "persisted\n");

    // 4. Mutate fork, diff, and export cleanly without modifying base workspace.
    std::fs::write(fork_path.join("added.txt"), b"from-agent\n")?;
    let diff = invoke(&["diff", "sbx-cli-e2e", "--owner", "alice"])?;
    assert_eq!(diff["entries"][0]["path"], "added.txt");
    assert_eq!(diff["entries"][0]["kind"], "added");
    assert!(!base_ws.join("added.txt").exists());

    let export_arg = export_dir.to_string_lossy().into_owned();
    let _exported = invoke(&[
        "export",
        "sbx-cli-e2e",
        "--owner",
        "alice",
        "--out",
        &export_arg,
    ])?;
    assert_eq!(
        std::fs::read(export_dir.join("added.txt"))?,
        b"from-agent\n"
    );

    // 5. Stop and destroy across separate invocations.
    let stopped = invoke(&["stop", "sbx-cli-e2e", "--owner", "alice"])?;
    assert_eq!(stopped["state"], "stopped");

    let removed = invoke(&["rm", "sbx-cli-e2e", "--owner", "alice"])?;
    assert_eq!(removed["destroyed"], true);
    guard.sandbox_id = None;
    assert!(!fork_path.exists());

    Ok(())
}
