use std::path::PathBuf;
use std::process::Command;

struct TestSandboxGuard {
    fleet_bin: PathBuf,
    shim_bin: PathBuf,
    data_dir: PathBuf,
    run_dir: PathBuf,
    tmp_root: PathBuf,
    sandboxes: Vec<String>,
}

impl Drop for TestSandboxGuard {
    fn drop(&mut self) {
        for id in &self.sandboxes {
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
fn stateful_cli_persists_snapshots_forks_fs_and_ndjson_across_invocations()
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
    fleet_storage::LocalStorageDriver::open(data_dir.join("store"))?
        .install_empty_image("alpine:3.20")?;

    let mut guard = TestSandboxGuard {
        fleet_bin: fleet_bin.clone(),
        shim_bin: shim_bin.clone(),
        data_dir: data_dir.clone(),
        run_dir: run_dir.clone(),
        tmp_root: tmp_root.clone(),
        sandboxes: Vec::new(),
    };

    let invoke_raw = |args: &[&str]| -> Result<String, Box<dyn std::error::Error>> {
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
        Ok(String::from_utf8(output.stdout)?)
    };

    let invoke = |args: &[&str]| -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        Ok(serde_json::from_str(&invoke_raw(args)?)?)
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
    guard.sandboxes.push("sbx-cli-e2e".into());
    assert_eq!(created["state"], "running");

    // 2. Owner-scoped listing + workspace fs write/read/ls.
    let alice_list = invoke(&["ls", "--owner", "alice"])?;
    assert_eq!(alice_list.as_array().map(Vec::len), Some(1));
    let bob_list = invoke(&["ls", "--owner", "bob"])?;
    assert_eq!(bob_list.as_array().map(Vec::len), Some(0));

    let written = invoke(&[
        "fs",
        "write",
        "sbx-cli-e2e",
        "added.txt",
        "--data",
        "from-agent\n",
        "--owner",
        "alice",
    ])?;
    assert_eq!(written["bytes_written"], 11);

    let read = invoke(&["fs", "read", "sbx-cli-e2e", "added.txt", "--owner", "alice"])?;
    assert_eq!(read["content"], "from-agent\n");

    // 3. Streaming NDJSON exec across separate invocation.
    let ndjson_raw = invoke_raw(&[
        "exec",
        "sbx-cli-e2e",
        "--owner",
        "alice",
        "--ndjson",
        "--",
        "echo",
        "streamed",
    ])?;
    let events: Vec<serde_json::Value> = ndjson_raw
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["event"], "chunk");
    assert_eq!(events[0]["data"], "streamed\n");
    assert_eq!(events[1]["event"], "done");
    assert_eq!(events[1]["exit_code"], 0);

    // 3b. Interactive PTY shell over piped stdin/stdout across separate invocation.
    let mut shell_child = Command::new(&fleet_bin)
        .arg("--driver")
        .arg("shim")
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--run-dir")
        .arg(&run_dir)
        .arg("--shim-bin")
        .arg(&shim_bin)
        .args([
            "shell",
            "sbx-cli-e2e",
            "--owner",
            "alice",
            "--cols",
            "100",
            "--rows",
            "32",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = shell_child.stdin.take() {
        use std::io::Write;
        stdin.write_all(b"stty size\necho cli-shell-ok\nexit 5\n")?;
    }
    let shell_out = shell_child.wait_with_output()?;
    assert_eq!(shell_out.status.code(), Some(5));
    let shell_text = String::from_utf8_lossy(&shell_out.stdout);
    assert!(
        shell_text.contains("32 100"),
        "expected '32 100' in shell output: {shell_text:?}"
    );
    assert!(
        shell_text.contains("cli-shell-ok"),
        "expected 'cli-shell-ok' in shell output: {shell_text:?}"
    );

    // 4. Snapshot and fork an isolated branch.
    let snap = invoke(&[
        "snapshot",
        "create",
        "sbx-cli-e2e",
        "--id",
        "snap-e2e-1",
        "--owner",
        "alice",
    ])?;
    assert_eq!(snap["id"], "snap-e2e-1");

    let forked = invoke(&[
        "fork",
        "snap-e2e-1",
        "--id",
        "sbx-cli-fork",
        "--owner",
        "alice",
    ])?;
    guard.sandboxes.push("sbx-cli-fork".into());
    assert_eq!(forked["parent_snapshot"], "snap-e2e-1");

    // Fork inherits workspace state from snapshot, and mutations remain isolated.
    let fork_read = invoke(&[
        "fs",
        "read",
        "sbx-cli-fork",
        "added.txt",
        "--owner",
        "alice",
    ])?;
    assert_eq!(fork_read["content"], "from-agent\n");
    let _ = invoke(&[
        "fs",
        "write",
        "sbx-cli-fork",
        "added.txt",
        "--data",
        "fork-only\n",
        "--owner",
        "alice",
    ])?;
    let orig_read = invoke(&["fs", "read", "sbx-cli-e2e", "added.txt", "--owner", "alice"])?;
    assert_eq!(orig_read["content"], "from-agent\n");

    // 4b. Forked sandbox can diff and export against its parent snapshot checkpoint.
    let fork_diff = invoke(&["diff", "sbx-cli-fork", "--owner", "alice"])?;
    assert_eq!(fork_diff["entries"][0]["path"], "added.txt");
    assert_eq!(fork_diff["entries"][0]["kind"], "modified");

    let fork_export_dir = tmp_root.join("fork-exported");
    let fork_export_arg = fork_export_dir.to_string_lossy().into_owned();
    let _ = invoke(&[
        "export",
        "sbx-cli-fork",
        "--owner",
        "alice",
        "--out",
        &fork_export_arg,
    ])?;
    assert_eq!(
        std::fs::read(fork_export_dir.join("added.txt"))?,
        b"fork-only\n"
    );

    // Disk snapshots are independent copies, so deleting snap-e2e-1 succeeds while the fork lives.
    let snap_del = invoke(&["snapshot", "rm", "snap-e2e-1", "--owner", "alice"])?;
    assert_eq!(snap_del["deleted"], true);
    let fork_after = invoke(&["exec", "sbx-cli-fork", "--owner", "alice", "--", "true"]);
    assert!(
        fork_after.is_ok(),
        "fork must keep working after its snapshot is deleted"
    );

    // 5. Diff and export changes from original sandbox.
    let diff = invoke(&["diff", "sbx-cli-e2e", "--owner", "alice"])?;
    assert_eq!(diff["entries"][0]["path"], "added.txt");
    assert_eq!(diff["entries"][0]["kind"], "added");
    assert!(!base_ws.join("added.txt").exists());

    let export_arg = export_dir.to_string_lossy().into_owned();
    let _ = invoke(&[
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

    // 6. Clean teardown of sandboxes and snapshot.
    for id in ["sbx-cli-fork", "sbx-cli-e2e"] {
        let stopped = invoke(&["stop", id, "--owner", "alice"])?;
        assert_eq!(stopped["state"], "stopped");
        let removed = invoke(&["rm", id, "--owner", "alice"])?;
        assert_eq!(removed["destroyed"], true);
    }
    guard.sandboxes.clear();

    Ok(())
}

#[test]
fn run_with_allowlist_and_secret_injects_only_placeholder_and_cleans_up_ca()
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
        assert!(status.success(), "failed building fleet-shim");
    }

    let tmp_root = PathBuf::from(format!("/tmp/fleet-cli-net-e2e-{}", std::process::id()));
    let data_dir = tmp_root.join("data");
    let run_dir = tmp_root.join("run");
    struct DirGuard(PathBuf);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _guard = DirGuard(tmp_root.clone());
    fleet_storage::LocalStorageDriver::open(data_dir.join("store"))?
        .install_empty_image("alpine:3.20")?;

    let raw_secret = "sk-host-only-super-secret-value-42";
    // Exercise the default `--driver shim` path end-to-end: proves `fleet-shim` receives
    // ONLY placeholder/proxy/CA env via stdin and never leaks the raw host secret.
    for (driver, sbx_id) in [("mock", "sbx-net-mock"), ("shim", "sbx-net-shim")] {
        let output = Command::new(&fleet_bin)
            .env("FLEET_TEST_API_KEY", raw_secret)
            .arg("--json")
            .arg("--driver")
            .arg(driver)
            .arg("--data-dir")
            .arg(&data_dir)
            .arg("--run-dir")
            .arg(&run_dir)
            .arg("--shim-bin")
            .arg(&shim_bin)
            .args([
                "run",
                "--id",
                sbx_id,
                "--owner",
                "alice",
                "--allow-host",
                "api.example.com",
                "--secret",
                "FLEET_TEST_API_KEY=api.example.com",
                "--",
                "env",
            ])
            .output()?;

        assert!(
            output.status.success(),
            "fleet --driver {driver} run failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&output.stdout)?;
        let guest_env = json["stdout"]
            .as_str()
            .ok_or("expected stdout string in JSON output")?;
        assert!(
            !guest_env.contains(raw_secret),
            "raw secret value must NEVER appear in sandbox environment ({driver})"
        );
        assert!(guest_env.contains("FLEET_TEST_API_KEY=__FLEET_SECRET_"));
        assert!(guest_env.contains("HTTP_PROXY=http://127.0.0.1:"));
        assert!(guest_env.contains("HTTPS_PROXY=http://127.0.0.1:"));
        assert!(guest_env.contains("SSL_CERT_FILE="));
        assert!(
            !data_dir.join(format!("certs/{sbx_id}-ca.pem")).exists(),
            "ephemeral CA cert must be cleaned up when ephemeral run exits ({driver})"
        );
    }

    // Passing --secret without --allow-host must fail closed.
    let rejected = Command::new(&fleet_bin)
        .env("FLEET_TEST_API_KEY", raw_secret)
        .arg("--driver")
        .arg("mock")
        .arg("--data-dir")
        .arg(&data_dir)
        .args([
            "run",
            "--owner",
            "alice",
            "--secret",
            "FLEET_TEST_API_KEY=api.example.com",
            "--",
            "true",
        ])
        .output()?;
    assert!(!rejected.status.success());

    // Passing --env HTTP_PROXY=... alongside --allow-host must fail closed.
    let proxy_override = Command::new(&fleet_bin)
        .arg("--driver")
        .arg("mock")
        .arg("--data-dir")
        .arg(&data_dir)
        .args([
            "run",
            "--owner",
            "alice",
            "--allow-host",
            "api.example.com",
            "--env",
            "HTTP_PROXY=http://evil.local:8080",
            "--",
            "true",
        ])
        .output()?;
    assert!(!proxy_override.status.success());
    Ok(())
}
