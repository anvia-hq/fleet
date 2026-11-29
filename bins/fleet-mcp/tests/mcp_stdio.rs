use std::path::PathBuf;
use std::sync::Arc;

use fleet_engine::{FleetEngine, SqliteSandboxStore, SystemClock};
use fleet_mcp::{McpServer, serve};
use fleet_net::{HostNetworkDriver, SecretVault};
use fleet_server::{ServerConfig, ServerState, build_router};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::MockVmDriver;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, WriteHalf};

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Harness {
    _tmp: TempDir,
    router: axum::Router,
}

fn build_harness(allow_secret: bool) -> Result<Harness, Box<dyn std::error::Error>> {
    let tmp = TempDir(
        std::env::temp_dir().join(format!("fleet-mcp-test-{}", uuid::Uuid::new_v4().simple())),
    );
    let ws_root = tmp.0.join("workspaces");
    let repo = ws_root.join("repo");
    std::fs::create_dir_all(&repo)?;
    std::fs::create_dir_all(tmp.0.join("outside"))?;
    std::fs::write(repo.join("seed.txt"), b"seed\n")?;

    let vault = SecretVault::new();
    let store = Arc::new(SqliteSandboxStore::open(tmp.0.join("state.db"))?);
    let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?);
    storage.install_empty_image("alpine:3.20")?;
    let network = Arc::new(HostNetworkDriver::new(vault.clone(), tmp.0.join("certs")));
    let engine = Arc::new(
        FleetEngine::with_storage(
            Arc::new(MockVmDriver::new()),
            store,
            storage,
            Arc::new(SystemClock),
        )
        .with_network(network),
    );

    let mut state = ServerState::new(ServerConfig {
        engine,
        vault,
        api_token: None,
        allowed_secret_envs: vec![],
        workspace_root: ws_root,
        allow_unrestricted_egress: false,
        default_image: "alpine:3.20".into(),
        default_owner: None,
        allow_explicit_rw_mounts: false,
        enable_docs: false,
    })?;
    if allow_secret {
        state = state.with_host_secret("OPENAI_API_KEY", "sk-mcp-live-secret-do-not-leak");
    }
    Ok(Harness {
        _tmp: tmp,
        router: build_router(Arc::new(state)),
    })
}

struct Client {
    writer: WriteHalf<DuplexStream>,
    reader: BufReader<tokio::io::ReadHalf<DuplexStream>>,
    next_id: u64,
}

impl Client {
    fn connect(router: axum::Router, owner: &str) -> Self {
        let (client_side, server_side) = tokio::io::duplex(1024 * 1024);
        let (server_read, server_write) = tokio::io::split(server_side);
        let server = Arc::new(McpServer::new(router, owner));
        tokio::spawn(async move {
            let _ = serve(server, BufReader::new(server_read), server_write).await;
        });
        let (read, write) = tokio::io::split(client_side);
        Self {
            writer: write,
            reader: BufReader::new(read),
            next_id: 1,
        }
    }

    async fn send_raw(&mut self, line: &str) -> TestResult {
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;
        Ok(())
    }

    async fn send_bytes(&mut self, bytes: &[u8]) -> TestResult {
        self.writer.write_all(bytes).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;
        Ok(())
    }

    async fn read_reply(&mut self) -> Result<Value, Box<dyn std::error::Error>> {
        let mut line = String::new();
        self.reader.read_line(&mut line).await?;
        Ok(serde_json::from_str(&line)?)
    }

    async fn rpc(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<Value, Box<dyn std::error::Error>> {
        let id = self.next_id;
        self.next_id += 1;
        let msg = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.send_raw(&msg.to_string()).await?;
        let reply = self.read_reply().await?;
        assert_eq!(reply["id"], json!(id));
        Ok(reply)
    }

    /// Calls a tool and returns `(is_error, parsed JSON text or raw string)`.
    async fn tool(
        &mut self,
        name: &str,
        arguments: Value,
    ) -> Result<(bool, Value), Box<dyn std::error::Error>> {
        let reply = self
            .rpc(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await?;
        let result = &reply["result"];
        let is_error = result["isError"].as_bool().ok_or("missing isError")?;
        let text = result["content"][0]["text"]
            .as_str()
            .ok_or("missing text")?;
        let parsed = serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()));
        Ok((is_error, parsed))
    }
}

#[tokio::test]
async fn protocol_handshake_listing_and_error_handling() -> TestResult {
    let h = build_harness(false)?;
    let mut c = Client::connect(h.router, "alice");

    let init = c
        .rpc("initialize", json!({ "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "t", "version": "0" } }))
        .await?;
    assert_eq!(init["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(init["result"]["serverInfo"]["name"], "fleet-mcp");
    assert!(init["result"]["capabilities"]["tools"].is_object());

    let unknown_version = c
        .rpc("initialize", json!({ "protocolVersion": "1999-01-01" }))
        .await?;
    assert_eq!(unknown_version["result"]["protocolVersion"], "2025-06-18");

    // Notifications must not produce a reply: the next reply belongs to the following ping.
    c.send_raw(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string())
        .await?;
    let ping = c.rpc("ping", json!({})).await?;
    assert_eq!(ping["result"], json!({}));

    let listed = c.rpc("tools/list", json!({})).await?;
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .ok_or("tools array")?
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    for expected in [
        "sandbox_create",
        "sandbox_exec",
        "fs_read",
        "fs_write",
        "snapshot_fork",
        "sandbox_destroy",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}");
    }
    assert!(!names.iter().any(|n| n.contains("owner")));

    let missing = c.rpc("resources/list", json!({})).await?;
    assert_eq!(missing["error"]["code"], -32601);

    let unknown_tool = c.rpc("tools/call", json!({ "name": "rm_rf" })).await?;
    assert_eq!(unknown_tool["error"]["code"], -32602);

    c.send_raw("{not json").await?;
    assert_eq!(c.read_reply().await?["error"]["code"], -32700);

    c.send_raw("[{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}]")
        .await?;
    assert_eq!(c.read_reply().await?["error"]["code"], -32600);
    Ok(())
}

#[tokio::test]
async fn full_sandbox_lifecycle_through_tools() -> TestResult {
    let h = build_harness(false)?;
    let mut c = Client::connect(h.router, "alice");

    let (err, created) = c
        .tool(
            "sandbox_create",
            json!({ "id": "demo", "workspace_path": "repo" }),
        )
        .await?;
    assert!(!err, "create failed: {created}");
    assert_eq!(created["id"], "demo");
    assert_eq!(created["owner_id"], "alice");

    let (err, listed) = c.tool("sandbox_list", json!({})).await?;
    assert!(!err);
    assert_eq!(listed.as_array().map(Vec::len), Some(1));

    let (err, exec) = c
        .tool(
            "sandbox_exec",
            json!({ "sandbox_id": "demo", "command": ["echo", "hello"] }),
        )
        .await?;
    assert!(!err, "exec failed: {exec}");
    assert!(exec["stdout"].is_string(), "stdout must be text: {exec}");
    assert!(exec["stderr"].is_string(), "stderr must be text: {exec}");

    let (err, written) = c
        .tool(
            "fs_write",
            json!({ "sandbox_id": "demo", "path": "notes.txt", "content": "hello fleet" }),
        )
        .await?;
    assert!(!err, "write failed: {written}");
    assert_eq!(written["bytes_written"], 11);

    let (err, read) = c
        .tool(
            "fs_read",
            json!({ "sandbox_id": "demo", "path": "notes.txt" }),
        )
        .await?;
    assert!(!err);
    assert_eq!(read["content"], "hello fleet");

    let (err, _) = c.tool("fs_list", json!({ "sandbox_id": "demo" })).await?;
    assert!(!err);

    let (err, snap) = c
        .tool(
            "snapshot_create",
            json!({ "sandbox_id": "demo", "id": "snap1" }),
        )
        .await?;
    assert!(!err, "snapshot failed: {snap}");

    let (err, forked) = c
        .tool(
            "snapshot_fork",
            json!({ "snapshot_id": "snap1", "id": "demo-fork" }),
        )
        .await?;
    assert!(!err, "fork failed: {forked}");
    assert_eq!(forked["id"], "demo-fork");

    let (err, _) = c
        .tool("sandbox_diff", json!({ "sandbox_id": "demo" }))
        .await?;
    assert!(!err);

    let (err, _) = c
        .tool("sandbox_stop", json!({ "sandbox_id": "demo" }))
        .await?;
    assert!(!err);
    for id in ["demo", "demo-fork"] {
        let (err, destroyed) = c
            .tool(
                "sandbox_destroy",
                json!({ "sandbox_id": id, "force": true }),
            )
            .await?;
        assert!(!err, "destroy {id} failed: {destroyed}");
    }
    let (err, deleted) = c
        .tool("snapshot_delete", json!({ "snapshot_id": "snap1" }))
        .await?;
    assert!(!err, "snapshot delete failed: {deleted}");

    let (_, after) = c.tool("sandbox_list", json!({})).await?;
    assert_eq!(after.as_array().map(Vec::len), Some(0));
    Ok(())
}

#[tokio::test]
async fn security_boundaries_hold_for_untrusted_tool_arguments() -> TestResult {
    let h = build_harness(false)?;
    let mut alice = Client::connect(h.router.clone(), "alice");
    let mut bob = Client::connect(h.router, "bob");

    let (err, _) = alice
        .tool(
            "sandbox_create",
            json!({ "id": "alice-box", "workspace_path": "repo" }),
        )
        .await?;
    assert!(!err);

    // Host paths cannot escape the workspace root.
    for path in ["../outside", "/etc", "repo/../../outside"] {
        let (err, body) = alice
            .tool("sandbox_create", json!({ "workspace_path": path }))
            .await?;
        assert!(err, "workspace_path {path:?} must be refused: {body}");
    }
    let (err, _) = alice
        .tool(
            "sandbox_export",
            json!({ "sandbox_id": "alice-box", "out_dir": "../outside/exfil" }),
        )
        .await?;
    assert!(err, "export must stay inside the workspace root");

    // The owner cannot be chosen by the model.
    let (err, body) = alice
        .tool("sandbox_create", json!({ "owner_id": "bob" }))
        .await?;
    assert!(
        err && body
            .as_str()
            .is_some_and(|s| s.contains("unknown argument"))
    );

    // Secrets require the operator allowlist and egress, never raw values.
    let (err, body) = alice
        .tool(
            "sandbox_create",
            json!({
                "egress_hosts": ["example.com"],
                "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["example.com"] }]
            }),
        )
        .await?;
    assert!(err, "non-allowlisted secret must be refused: {body}");

    // Explicit read-write host mounts are disabled unless the operator enables them.
    let (err, _) = alice
        .tool(
            "sandbox_create",
            json!({ "workspace_path": "repo", "workspace_mount": "explicit_read_write" }),
        )
        .await?;
    assert!(err);

    // Another owner cannot see or touch alice's sandbox.
    let (err, _) = bob
        .tool(
            "fs_read",
            json!({ "sandbox_id": "alice-box", "path": "seed.txt" }),
        )
        .await?;
    assert!(err);
    let (_, bob_list) = bob.tool("sandbox_list", json!({})).await?;
    assert_eq!(bob_list.as_array().map(Vec::len), Some(0));

    // IDs are validated before reaching any URL.
    let (err, _) = alice
        .tool("sandbox_diff", json!({ "sandbox_id": "../snapshots" }))
        .await?;
    assert!(err);
    Ok(())
}

#[tokio::test]
async fn allowlisted_secret_binds_and_raw_value_never_appears_in_replies() -> TestResult {
    let h = build_harness(true)?;
    let mut c = Client::connect(h.router, "alice");

    let reply = c
        .rpc(
            "tools/call",
            json!({
                "name": "sandbox_create",
                "arguments": {
                    "id": "secret-box",
                    "egress_hosts": ["example.com"],
                    "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["example.com"] }]
                }
            }),
        )
        .await?;
    assert_eq!(reply["result"]["isError"], false, "create failed: {reply}");
    assert!(!reply.to_string().contains("sk-mcp-live-secret-do-not-leak"));

    let (err, exec) = c
        .tool(
            "sandbox_exec",
            json!({ "sandbox_id": "secret-box", "command": ["env"] }),
        )
        .await?;
    assert!(!err);
    assert!(!exec.to_string().contains("sk-mcp-live-secret-do-not-leak"));
    Ok(())
}

#[tokio::test]
async fn malformed_and_oversized_input_is_rejected_without_ending_the_session() -> TestResult {
    let h = build_harness(false)?;
    let mut c = Client::connect(h.router, "alice");

    c.send_bytes(&[0xff, 0xfe, 0xfd]).await?;
    assert_eq!(c.read_reply().await?["error"]["code"], -32700);

    let oversized = vec![b'a'; 2 * 1024 * 1024 + 16];
    c.send_bytes(&oversized).await?;
    assert_eq!(c.read_reply().await?["error"]["code"], -32600);

    let ping = c.rpc("ping", json!({})).await?;
    assert_eq!(ping["result"], json!({}), "session must survive bad input");
    Ok(())
}
