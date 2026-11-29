use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use fleet_core::SecretBinding;
use fleet_engine::{FleetEngine, SqliteSandboxStore, SystemClock};
use fleet_net::{HostNetworkDriver, SecretVault};
use fleet_proto::MAX_FS_PAYLOAD_BYTES;
use fleet_server::{ServerConfig, ServerState, build_router};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::MockVmDriver;
use serde_json::{Value, json};
use tower::ServiceExt;

const TEST_TOKEN: &str = "srv-bearer-secret-token";
const RAW_SECRET: &str = "sk-server-live-secret-do-not-leak-8888";

struct TestHarness {
    _tmp: TempDir,
    ws_root: PathBuf,
    outside_dir: PathBuf,
    vault: SecretVault,
    app: axum::Router,
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn build_harness() -> Result<TestHarness, Box<dyn std::error::Error>> {
    build_harness_with_docs(true)
}

fn build_harness_with_docs(enable_docs: bool) -> Result<TestHarness, Box<dyn std::error::Error>> {
    build_harness_with(enable_docs, |_| {})
}

fn build_harness_with(
    enable_docs: bool,
    tweak: impl FnOnce(&mut ServerConfig),
) -> Result<TestHarness, Box<dyn std::error::Error>> {
    let tmp = TempDir(
        std::env::temp_dir().join(format!("fleet-srv-test-{}", uuid::Uuid::new_v4().simple())),
    );
    let ws_root = tmp.0.join("workspaces");
    let repo_dir = ws_root.join("repo");
    let outside_dir = tmp.0.join("outside");
    std::fs::create_dir_all(&repo_dir)?;
    std::fs::create_dir_all(&outside_dir)?;
    std::fs::write(repo_dir.join("seed.txt"), b"seed\n")?;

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

    let mut config = ServerConfig {
        engine,
        vault: vault.clone(),
        api_token: Some(TEST_TOKEN.into()),
        allowed_secret_envs: vec![],
        workspace_root: ws_root.clone(),
        allow_unrestricted_egress: false,
        default_image: "alpine:3.20".into(),
        default_owner: None,
        allow_explicit_rw_mounts: false,
        enable_docs,
    };
    tweak(&mut config);
    let state = Arc::new(ServerState::new(config)?.with_host_secret("OPENAI_API_KEY", RAW_SECRET));

    Ok(TestHarness {
        _tmp: tmp,
        ws_root,
        outside_dir,
        vault,
        app: build_router(state),
    })
}

async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    owner: Option<&str>,
    body: Option<Value>,
) -> Result<(StatusCode, axum::http::HeaderMap, String), Box<dyn std::error::Error>> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    if let Some(o) = owner {
        builder = builder.header("x-fleet-owner", o);
    }
    let req = if let Some(payload) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        builder.body(Body::from(serde_json::to_vec(&payload)?))?
    } else {
        builder.body(Body::empty())?
    };

    let resp = app.clone().oneshot(req).await?;
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024).await?;
    Ok((status, headers, String::from_utf8(bytes.to_vec())?))
}

#[tokio::test]
async fn auth_healthz_security_headers_and_duplicate_auth_rejection()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    let (status, headers, body) = send(&h.app, Method::GET, "/healthz", None, None, None).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let health: Value = serde_json::from_str(&body)?;
    assert_eq!(health["status"], "ok");

    let (unauth, unauth_hdrs, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes",
        None,
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(unauth, StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauth_hdrs
            .get(header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok()),
        Some("Bearer")
    );

    let (wrong, _, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes",
        Some("wrong-token"),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(wrong, StatusCode::UNAUTHORIZED);

    // Duplicate Authorization headers must be rejected with 401.
    let dup_req = Request::builder()
        .method(Method::GET)
        .uri("/v1/sandboxes")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::AUTHORIZATION, "Bearer second")
        .header("x-fleet-owner", "alice")
        .body(Body::empty())?;
    let dup_resp = h.app.clone().oneshot(dup_req).await?;
    assert_eq!(dup_resp.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test]
async fn owner_isolation_requires_header_and_blocks_cross_owner_without_leaking_owner()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-alice-1" })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    // Omitting X-Fleet-Owner on per-sandbox and default collection endpoints must fail closed (400).
    let (no_owner_get, _, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes/sbx-alice-1",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(no_owner_get, StatusCode::BAD_REQUEST);

    let (no_owner_del, _, _) = send(
        &h.app,
        Method::DELETE,
        "/v1/sandboxes/sbx-alice-1?force=true",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(no_owner_del, StatusCode::BAD_REQUEST);

    let (no_owner_ls, _, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(no_owner_ls, StatusCode::BAD_REQUEST);

    // Explicit `?all=true` lists across owners.
    let (all_ls, _, all_body) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes?all=true",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(all_ls, StatusCode::OK);
    let listed: Value = serde_json::from_str(&all_body)?;
    assert_eq!(listed.as_array().map(Vec::len), Some(1));

    // Duplicate X-Fleet-Owner headers must fail closed (400).
    let dup_owner_req = Request::builder()
        .method(Method::GET)
        .uri("/v1/sandboxes/sbx-alice-1")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header("x-fleet-owner", "alice")
        .header("x-fleet-owner", "bob")
        .body(Body::empty())?;
    let dup_owner_resp = h.app.clone().oneshot(dup_owner_req).await?;
    assert_eq!(dup_owner_resp.status(), StatusCode::BAD_REQUEST);

    // Bob's cross-owner access must return 403 WITHOUT leaking Alice's owner_id.
    let (bob_get, _, bob_body) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes/sbx-alice-1",
        Some(TEST_TOKEN),
        Some("bob"),
        None,
    )
    .await?;
    assert_eq!(bob_get, StatusCode::FORBIDDEN);
    assert!(
        !bob_body.contains("alice"),
        "403 owner_mismatch must not leak actual owner ID: {bob_body}"
    );

    // Body owner_id mismatching X-Fleet-Owner must return 400.
    let (mismatch, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-mismatch", "owner_id": "bob" })),
    )
    .await?;
    assert_eq!(mismatch, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn colliding_create_never_wipes_live_sandbox_secrets()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    // 1. Alice creates a running sandbox with OPENAI_API_KEY.
    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({
            "id": "sbx-secret-live",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    // Extract Alice's assigned placeholder from guest env.
    let (exec_status, _, exec_body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-secret-live/exec",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "command": ["env"] })),
    )
    .await?;
    assert_eq!(exec_status, StatusCode::OK);
    let exec_json: Value = serde_json::from_str(&exec_body)?;
    let stdout_bytes: Vec<u8> = serde_json::from_value(exec_json["stdout"].clone())?;
    let guest_env = String::from_utf8(stdout_bytes)?;
    assert!(!guest_env.contains(RAW_SECRET));
    let placeholder = guest_env
        .lines()
        .find_map(|l| l.strip_prefix("OPENAI_API_KEY="))
        .ok_or("missing OPENAI_API_KEY placeholder")?
        .to_string();

    // 2. Bob attempts colliding creates targeting Alice's sandbox_id (no secrets, unallowlisted secret,
    //    and colliding allowlisted secret). None may evict Alice's live secret!
    let (dup1, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("bob"),
        Some(json!({ "id": "sbx-secret-live" })),
    )
    .await?;
    assert_eq!(dup1, StatusCode::CONFLICT);

    let (dup2, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("bob"),
        Some(json!({
            "id": "sbx-secret-live",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "secrets": [{ "env_var": "FLEET_API_TOKEN", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(dup2, StatusCode::FORBIDDEN);

    let (dup3, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("bob"),
        Some(json!({
            "id": "sbx-secret-live",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(dup3, StatusCode::CONFLICT);

    // 3. Verify Alice's placeholder STILL resolves to the real secret in SecretVault!
    let binding = SecretBinding {
        env_var: "OPENAI_API_KEY".into(),
        placeholder: placeholder.clone(),
        allowed_hosts: vec!["api.openai.com".into()],
    };
    let (substituted, did_sub) = h.vault.inspect_and_substitute_header(
        "api.openai.com",
        &format!("Bearer {placeholder}"),
        &[binding],
    )?;
    assert!(did_sub, "Alice's live secret must NOT have been wiped");
    assert_eq!(substituted, format!("Bearer {RAW_SECRET}"));
    Ok(())
}

#[tokio::test]
async fn path_containment_blocks_traversal_dangling_symlinks_and_root_export()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    // Regular file inside workspace_root + dangling symlink pointing outside workspace_root.
    std::fs::write(h.ws_root.join("plain.txt"), b"file")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        h.outside_dir.join("nonexistent-target"),
        h.ws_root.join("dangling_link"),
    )?;

    // Escape outside workspace_root (both existing & nonexistent return uniform 403).
    for bad_ws in [
        h.outside_dir.to_string_lossy().into_owned(),
        h.outside_dir
            .join("does-not-exist")
            .to_string_lossy()
            .into_owned(),
        "../outside".into(),
    ] {
        let (st, _, _) = send(
            &h.app,
            Method::POST,
            "/v1/sandboxes",
            Some(TEST_TOKEN),
            Some("alice"),
            Some(json!({ "id": "sbx-bad-ws", "workspace_path": bad_ws })),
        )
        .await?;
        assert_eq!(st, StatusCode::FORBIDDEN);
    }

    // explicit_read_write mount disabled -> 403.
    let (rw_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({
            "id": "sbx-rw-denied",
            "workspace_path": "repo",
            "workspace_mount": "explicit_read_write"
        })),
    )
    .await?;
    assert_eq!(rw_st, StatusCode::FORBIDDEN);

    // Create valid sandbox for export tests.
    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-exp-guard", "workspace_path": "repo" })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    // Destructive export directly onto workspace_root (`.`) must be blocked (403).
    for bad_export in [
        ".",
        "./",
        "dangling_link",
        "dangling_link/",
        "dangling_link/.",
        "../outside/out",
    ] {
        let (st, _, _) = send(
            &h.app,
            Method::POST,
            "/v1/sandboxes/sbx-exp-guard/export",
            Some(TEST_TOKEN),
            Some("alice"),
            Some(json!({ "out_dir": bad_export })),
        )
        .await?;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "expected 403 for out_dir='{bad_export}'"
        );
    }

    // Export through a regular file component must fail with 400.
    let (file_parent, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-exp-guard/export",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "out_dir": "plain.txt/sub" })),
    )
    .await?;
    assert_eq!(file_parent, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn sse_exec_stream_checks_running_state_streams_events_and_validates_inputs()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-sse-1", "workspace_path": "repo" })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    // Streaming SSE on a running sandbox returns 200 text/event-stream with chunk + done.
    let (sse_status, sse_hdrs, sse_body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-sse-1/exec/stream",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "command": ["echo", "hello", "sse"] })),
    )
    .await?;
    assert_eq!(sse_status, StatusCode::OK);
    let ct = sse_hdrs
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(ct.starts_with("text/event-stream"), "got {ct}");
    assert!(sse_body.contains("event: chunk"));
    assert!(sse_body.contains("hello sse"));
    assert!(sse_body.contains("event: done"));

    // Exec attempting to override proxy env (including ALL_PROXY) must be rejected (400).
    let (proxy_override, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-sse-1/exec",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({
            "command": ["true"],
            "env": { "ALL_PROXY": "http://evil.local:9999" }
        })),
    )
    .await?;
    assert_eq!(proxy_override, StatusCode::BAD_REQUEST);

    // Oversized fs/write payload (> MAX_FS_PAYLOAD_BYTES) must return 413.
    let huge = "a".repeat(MAX_FS_PAYLOAD_BYTES + 1);
    let (oversized, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-sse-1/fs/write",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "path": "big.txt", "content": huge })),
    )
    .await?;
    assert_eq!(oversized, StatusCode::PAYLOAD_TOO_LARGE);

    // Stop sandbox -> POST /exec/stream MUST return 409 Conflict (never 200 OK).
    let (stopped, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-sse-1/stop",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(stopped, StatusCode::OK);

    let (sse_stopped, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-sse-1/exec/stream",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "command": ["echo", "nope"] })),
    )
    .await?;
    assert_eq!(sse_stopped, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn full_lifecycle_workspace_cow_snapshots_fork_diff_export_and_reconcile()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;

    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-life-1", "workspace_path": "repo" })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    let (w_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/fs/write",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "path": "out.txt", "content": "from-server\n" })),
    )
    .await?;
    assert_eq!(w_st, StatusCode::OK);

    let (r_st, _, r_body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/fs/read",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "path": "out.txt" })),
    )
    .await?;
    assert_eq!(r_st, StatusCode::OK);
    let r_json: Value = serde_json::from_str(&r_body)?;
    assert_eq!(r_json["content"], "from-server\n");

    let (diff_st, _, diff_body) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes/sbx-life-1/diff",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(diff_st, StatusCode::OK);
    let diff_json: Value = serde_json::from_str(&diff_body)?;
    assert_eq!(diff_json["entries"][0]["path"], "out.txt");

    let (exp_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/export",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "out_dir": "exported" })),
    )
    .await?;
    assert_eq!(exp_st, StatusCode::OK);
    assert_eq!(
        std::fs::read(h.ws_root.join("exported/out.txt"))?,
        b"from-server\n"
    );

    let (snap_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/snapshots",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "snap-srv-1" })),
    )
    .await?;
    assert_eq!(snap_st, StatusCode::CREATED);

    // Bob cannot fork Alice's snapshot.
    let (bob_fork, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/snapshots/snap-srv-1/fork",
        Some(TEST_TOKEN),
        Some("bob"),
        Some(json!({ "id": "sbx-bob-fork" })),
    )
    .await?;
    assert_eq!(bob_fork, StatusCode::FORBIDDEN);

    let (fork_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/snapshots/snap-srv-1/fork",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-life-fork" })),
    )
    .await?;
    assert_eq!(fork_st, StatusCode::CREATED);

    // Disk snapshots are independent copies: deleting one succeeds even while a fork references it.
    let (tmp_snap, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/snapshots",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "snap-srv-tmp" })),
    )
    .await?;
    assert_eq!(tmp_snap, StatusCode::CREATED);
    let (tmp_fork, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/snapshots/snap-srv-tmp/fork",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-life-tmp-fork" })),
    )
    .await?;
    assert_eq!(tmp_fork, StatusCode::CREATED);
    let (del_independent, _, _) = send(
        &h.app,
        Method::DELETE,
        "/v1/snapshots/snap-srv-tmp",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(del_independent, StatusCode::OK);

    // Live memory snapshot requested on non-memory-capable driver must return 501 Not Implemented.
    let (mem_snap_501, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-life-1/snapshots",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "snap-mem-501", "include_memory": true })),
    )
    .await?;
    assert_eq!(mem_snap_501, StatusCode::NOT_IMPLEMENTED);

    // Fork with `require_memory: true` on a disk-only snapshot must return 400 Bad Request.
    let (fork_req_mem_400, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/snapshots/snap-srv-1/fork",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-req-mem-fail", "require_memory": true })),
    )
    .await?;
    assert_eq!(fork_req_mem_400, StatusCode::BAD_REQUEST);

    for id in ["sbx-life-tmp-fork", "sbx-life-fork", "sbx-life-1"] {
        let (rm_st, _, _) = send(
            &h.app,
            Method::DELETE,
            &format!("/v1/sandboxes/{id}?force=true"),
            Some(TEST_TOKEN),
            Some("alice"),
            None,
        )
        .await?;
        assert_eq!(rm_st, StatusCode::OK);
    }

    let (del_snap, _, _) = send(
        &h.app,
        Method::DELETE,
        "/v1/snapshots/snap-srv-1",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(del_snap, StatusCode::OK);

    let (rec_st, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/reconcile",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(rec_st, StatusCode::OK);
    Ok(())
}

async fn write_ws_client_frame<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    opcode: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mask: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
    let mut header = Vec::with_capacity(14);
    header.push(0x80 | (opcode & 0x0f));
    let len = payload.len();
    if len < 126 {
        header.push(0x80 | (len as u8));
    } else if len <= u16::MAX as usize {
        header.push(0x80 | 126);
        header.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        header.push(0x80 | 127);
        header.extend_from_slice(&(len as u64).to_be_bytes());
    }
    header.extend_from_slice(&mask);
    writer.write_all(&header).await?;
    let masked: Vec<u8> = payload
        .iter()
        .enumerate()
        .map(|(i, b)| b ^ mask[i % 4])
        .collect();
    writer.write_all(&masked).await?;
    writer.flush().await
}

async fn read_ws_server_frame<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
) -> std::io::Result<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut head = [0u8; 2];
    reader.read_exact(&mut head).await?;
    let opcode = head[0] & 0x0f;
    let len_byte = head[1] & 0x7f;
    let len = match len_byte {
        126 => {
            let mut ext = [0u8; 2];
            reader.read_exact(&mut ext).await?;
            usize::from(u16::from_be_bytes(ext))
        }
        127 => {
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).await?;
            usize::try_from(u64::from_be_bytes(ext)).unwrap_or(0)
        }
        n => usize::from(n),
    };
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    Ok((opcode, payload))
}

async fn ws_handshake(
    addr: std::net::SocketAddr,
    path: &str,
    token: Option<&str>,
    owner: Option<&str>,
) -> Result<(String, tokio::net::TcpStream), Box<dyn std::error::Error>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
    );
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    if let Some(o) = owner {
        req.push_str(&format!("X-Fleet-Owner: {o}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    let mut header_buf = Vec::new();
    let mut byte = [0u8; 1];
    while !header_buf.ends_with(b"\r\n\r\n") {
        let n = stream.read(&mut byte).await?;
        if n == 0 {
            break;
        }
        header_buf.push(byte[0]);
    }
    let header_str = String::from_utf8_lossy(&header_buf).into_owned();
    Ok((header_str, stream))
}

#[tokio::test]
async fn pty_websocket_enforces_auth_owner_validation_and_streams_full_duplex()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;
    let (created, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "sbx-pty-ws" })),
    )
    .await?;
    assert_eq!(created, StatusCode::CREATED);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = h.app.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Missing auth -> 401.
    let (resp_401, _) =
        ws_handshake(addr, "/v1/sandboxes/sbx-pty-ws/pty", None, Some("alice")).await?;
    assert!(resp_401.starts_with("HTTP/1.1 401"), "got: {resp_401}");

    // Wrong owner -> 403 Forbidden.
    let (resp_403, _) = ws_handshake(
        addr,
        "/v1/sandboxes/sbx-pty-ws/pty",
        Some(TEST_TOKEN),
        Some("bob"),
    )
    .await?;
    assert!(resp_403.starts_with("HTTP/1.1 403"), "got: {resp_403}");

    // Invalid cols=0 -> 400.
    let (resp_400, _) = ws_handshake(
        addr,
        "/v1/sandboxes/sbx-pty-ws/pty?cols=0&rows=24",
        Some(TEST_TOKEN),
        Some("alice"),
    )
    .await?;
    assert!(resp_400.starts_with("HTTP/1.1 400"), "got: {resp_400}");

    // Valid authenticated WebSocket PTY session -> 101 Switching Protocols.
    let (resp_101, mut stream) = ws_handshake(
        addr,
        "/v1/sandboxes/sbx-pty-ws/pty?cols=80&rows=24",
        Some(TEST_TOKEN),
        Some("alice"),
    )
    .await?;
    assert!(resp_101.starts_with("HTTP/1.1 101"), "got: {resp_101}");

    write_ws_client_frame(
        &mut stream,
        0x1,
        br#"{"type":"resize","cols":132,"rows":42}"#,
    )
    .await?;
    write_ws_client_frame(&mut stream, 0x2, b"stty size\necho ws-pty-ok\nexit 3\n").await?;

    let mut collected = Vec::new();
    let mut exit_code: Option<i32> = None;
    loop {
        let (opcode, payload) = read_ws_server_frame(&mut stream).await?;
        match opcode {
            0x2 => collected.extend_from_slice(&payload),
            0x1 => {
                let msg: Value = serde_json::from_slice(&payload)?;
                if msg["type"] == "exit" {
                    exit_code = msg["exit_code"].as_i64().map(|v| v as i32);
                    break;
                }
            }
            0x8 => break,
            _ => {}
        }
    }

    let text = String::from_utf8_lossy(&collected);
    assert_eq!(exit_code, Some(3));
    assert!(text.contains("42 132"), "expected '42 132' in {text:?}");
    assert!(
        text.contains("ws-pty-ok"),
        "expected 'ws-pty-ok' in {text:?}"
    );

    // Stopped sandbox must reject PTY upgrade with 409 Conflict.
    let (stopped, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/sbx-pty-ws/stop",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(stopped, StatusCode::OK);
    let (resp_409, _) = ws_handshake(
        addr,
        "/v1/sandboxes/sbx-pty-ws/pty",
        Some(TEST_TOKEN),
        Some("alice"),
    )
    .await?;
    assert!(resp_409.starts_with("HTTP/1.1 409"), "got: {resp_409}");

    server_task.abort();
    Ok(())
}

fn collect_refs<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(r)) = map.get("$ref") {
                out.push(r.as_str());
            }
            for v in map.values() {
                collect_refs(v, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_refs(item, out);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn openapi_spec_and_scalar_docs_serve_valid_schema_and_respect_toggle()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness_with_docs(true)?;

    // 1. /openapi.json serves valid OpenAPI 3.1.0 with all routes and zero dangling $refs.
    let (status, headers, raw_json) =
        send(&h.app, Method::GET, "/openapi.json", None, None, None).await?;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/json"))
    );
    let doc: Value = serde_json::from_str(&raw_json)?;
    assert_eq!(doc["openapi"], "3.1.0");
    assert_eq!(
        doc["components"]["securitySchemes"]["bearerAuth"]["scheme"],
        "bearer"
    );

    let paths = doc["paths"].as_object().ok_or("missing openapi paths")?;
    for expected in [
        "/healthz",
        "/v1/images/pull",
        "/v1/sandboxes",
        "/v1/sandboxes/{id}",
        "/v1/sandboxes/{id}/stop",
        "/v1/sandboxes/{id}/exec",
        "/v1/sandboxes/{id}/exec/stream",
        "/v1/sandboxes/{id}/pty",
        "/v1/sandboxes/{id}/fs/read",
        "/v1/sandboxes/{id}/fs/write",
        "/v1/sandboxes/{id}/fs/list",
        "/v1/sandboxes/{id}/diff",
        "/v1/sandboxes/{id}/export",
        "/v1/sandboxes/{id}/snapshots",
        "/v1/snapshots",
        "/v1/snapshots/{id}",
        "/v1/snapshots/{id}/fork",
        "/v1/reconcile",
    ] {
        assert!(paths.contains_key(expected), "missing path {expected}");
    }

    let mut refs = Vec::new();
    collect_refs(&doc, &mut refs);
    assert!(!refs.is_empty());
    for r in refs {
        let pointer = r
            .strip_prefix('#')
            .ok_or_else(|| format!("non-local $ref '{r}'"))?;
        assert!(doc.pointer(pointer).is_some(), "dangling OpenAPI $ref: {r}");
    }

    // 2. /docs serves Scalar API Reference HTML with pinned SRI and strict security headers.
    let (doc_status, doc_headers, html) =
        send(&h.app, Method::GET, "/docs", None, None, None).await?;
    assert_eq!(doc_status, StatusCode::OK);
    assert!(
        doc_headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("text/html"))
    );
    assert!(html.contains("@scalar/api-reference@1.85.0/dist/browser/standalone.js"));
    assert!(html.contains("type=\"application/json\""));
    assert!(html.contains("data-url=\"/openapi.json\""));
    assert!(html.contains("\"proxyUrl\":\"\""));
    assert!(html.contains("integrity=\"sha384-"));
    let csp = doc_headers
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .ok_or("missing Content-Security-Policy header")?;
    assert!(csp.contains("default-src 'none'"));
    assert!(csp.contains("connect-src 'self'"));
    assert!(csp.contains("frame-ancestors 'none'"));
    assert!(csp.contains("base-uri 'none'"));
    assert_eq!(
        doc_headers
            .get(header::REFERRER_POLICY)
            .and_then(|v| v.to_str().ok()),
        Some("no-referrer")
    );
    assert_eq!(
        doc_headers
            .get(header::X_FRAME_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("DENY")
    );
    assert_eq!(
        doc_headers
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );

    // 3. When disabled (e.g. non-loopback default), both endpoints return 404.
    let disabled = build_harness_with_docs(false)?;
    let (s1, _, _) = send(&disabled.app, Method::GET, "/docs", None, None, None).await?;
    let (s2, _, _) = send(
        &disabled.app,
        Method::GET,
        "/openapi.json",
        None,
        None,
        None,
    )
    .await?;
    assert_eq!(s1, StatusCode::NOT_FOUND);
    assert_eq!(s2, StatusCode::NOT_FOUND);

    Ok(())
}

#[tokio::test]
async fn unrestricted_egress_needs_the_operator_flag_and_never_mixes_with_secrets()
-> Result<(), Box<dyn std::error::Error>> {
    let denied = build_harness()?;
    let (status, _, body) = send(
        &denied.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "open-1", "egress": { "mode": "unrestricted" } })),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body.contains("allow-unrestricted-egress"));

    let allowed = build_harness_with(true, |cfg| cfg.allow_unrestricted_egress = true)?;
    let (status, _, body) = send(
        &allowed.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({ "id": "open-1", "egress": { "mode": "unrestricted" } })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let (status, _, body) = send(
        &allowed.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({
            "id": "open-2",
            "egress": { "mode": "unrestricted" },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(!body.contains(RAW_SECRET));
    Ok(())
}

#[tokio::test]
async fn stopped_sandboxes_restart_and_leases_can_be_extended_over_http()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;
    let call = |method: Method, uri: &'static str, owner: &'static str, body: Option<Value>| {
        let app = h.app.clone();
        async move { send(&app, method, uri, Some(TEST_TOKEN), Some(owner), body).await }
    };

    let (status, _, body) = call(
        Method::POST,
        "/v1/sandboxes",
        "alice",
        Some(json!({ "id": "lease-1", "ttl_ms": 60000, "idle_timeout_ms": 30000 })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Heartbeat plus TTL extension, then disable idle reaping with an explicit null.
    let (status, _, body) = call(
        Method::PATCH,
        "/v1/sandboxes/lease-1",
        "alice",
        Some(json!({ "ttl_ms": 3600000, "touch": true })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rec: Value = serde_json::from_str(&body)?;
    assert!(rec["ttl_ms"].as_u64().unwrap_or(0) >= 3_600_000);
    assert_eq!(rec["idle_timeout_ms"], 30000);

    let (status, _, body) = call(
        Method::PATCH,
        "/v1/sandboxes/lease-1",
        "alice",
        Some(json!({ "idle_timeout_ms": null })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rec: Value = serde_json::from_str(&body)?;
    assert!(rec["idle_timeout_ms"].is_null());

    // Empty, zero, unknown-field, and cross-owner updates are rejected.
    for bad in [json!({}), json!({ "ttl_ms": 0 }), json!({ "nope": 1 })] {
        let (status, _, body) =
            call(Method::PATCH, "/v1/sandboxes/lease-1", "alice", Some(bad)).await?;
        assert!(
            status == StatusCode::BAD_REQUEST || status == StatusCode::UNPROCESSABLE_ENTITY,
            "{status} {body}"
        );
    }
    let (status, _, _) = call(
        Method::PATCH,
        "/v1/sandboxes/lease-1",
        "mallory",
        Some(json!({ "touch": true })),
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Stop, then start again: the sandbox is back to running; starting twice is a no-op.
    let (status, _, _) = call(Method::POST, "/v1/sandboxes/lease-1/stop", "alice", None).await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _, body) =
        call(Method::POST, "/v1/sandboxes/lease-1/start", "alice", None).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body)?["state"], "running");
    let (status, _, _) = call(Method::POST, "/v1/sandboxes/lease-1/start", "alice", None).await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = call(Method::POST, "/v1/sandboxes/lease-1/start", "mallory", None).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = call(Method::POST, "/v1/sandboxes/nope/start", "alice", None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn sandboxes_created_with_secrets_cannot_be_restarted()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;
    let (status, _, body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("alice"),
        Some(json!({
            "id": "secret-restart",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, _, _) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/secret-restart/stop",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, _, body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes/secret-restart/start",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("secret bindings"));
    assert!(!body.contains(RAW_SECRET));
    Ok(())
}

#[tokio::test]
async fn forks_accept_egress_env_and_secrets_with_the_same_rules_as_create()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;
    let call = |method: Method, uri: &'static str, body: Option<Value>| {
        let app = h.app.clone();
        async move { send(&app, method, uri, Some(TEST_TOKEN), Some("alice"), body).await }
    };

    let (status, _, body) = call(
        Method::POST,
        "/v1/sandboxes",
        Some(json!({ "id": "fork-src" })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, _, body) = call(
        Method::POST,
        "/v1/sandboxes/fork-src/snapshots",
        Some(json!({ "id": "fork-snap" })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // A fork may boot with an allowlist, extra env, and a secret; the real value never appears.
    let (status, _, body) = call(
        Method::POST,
        "/v1/snapshots/fork-snap/fork",
        Some(json!({
            "id": "fork-net",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "env": { "FEATURE": "on" },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert!(!body.contains(RAW_SECRET));

    // The same guards as create: reserved env, secrets without an allowlist, unlisted secret
    // names, and unrestricted egress without the operator flag.
    for (bad, expected) in [
        (
            json!({ "egress": { "mode": "allowlist", "hosts": ["a.example.com"] }, "env": { "HTTP_PROXY": "x" } }),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({ "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }] }),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({
                "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
                "secrets": [{ "env_var": "FLEET_API_TOKEN", "allowed_hosts": ["api.openai.com"] }]
            }),
            StatusCode::FORBIDDEN,
        ),
        (
            json!({ "egress": { "mode": "unrestricted" } }),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let (status, _, body) =
            call(Method::POST, "/v1/snapshots/fork-snap/fork", Some(bad)).await?;
        assert_eq!(status, expected, "{body}");
        assert!(!body.contains(RAW_SECRET));
    }

    // A fork whose ID collides must not wipe the live fork's secret.
    let (status, _, _) = call(
        Method::POST,
        "/v1/snapshots/fork-snap/fork",
        Some(json!({
            "id": "fork-net",
            "egress": { "mode": "allowlist", "hosts": ["api.openai.com"] },
            "secrets": [{ "env_var": "OPENAI_API_KEY", "allowed_hosts": ["api.openai.com"] }]
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn disk_snapshots_can_be_deleted_while_forks_and_children_exist()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness()?;
    let call = |method: Method, uri: &'static str, body: Option<Value>| {
        let app = h.app.clone();
        async move { send(&app, method, uri, Some(TEST_TOKEN), Some("alice"), body).await }
    };
    call(
        Method::POST,
        "/v1/sandboxes",
        Some(json!({ "id": "del-src" })),
    )
    .await?;
    call(
        Method::POST,
        "/v1/sandboxes/del-src/snapshots",
        Some(json!({ "id": "del-snap" })),
    )
    .await?;
    let (status, _, body) = call(
        Method::POST,
        "/v1/snapshots/del-snap/fork",
        Some(json!({ "id": "del-fork" })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let (status, _, body) = call(Method::DELETE, "/v1/snapshots/del-snap", None).await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The fork keeps running and has simply lost its lineage link.
    let (status, _, body) = call(Method::GET, "/v1/sandboxes/del-fork", None).await?;
    assert_eq!(status, StatusCode::OK);
    let fork: Value = serde_json::from_str(&body)?;
    assert_eq!(fork["state"], "running");
    assert!(fork.get("parent_snapshot").is_none());
    Ok(())
}

#[tokio::test]
async fn unpulled_images_fail_closed_with_404_and_the_default_image_is_configurable()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness_with(true, |cfg| {
        cfg.default_image = "registry.invalid/team/dev:1".into()
    })?;
    let create = |body: Value| {
        let app = h.app.clone();
        async move {
            send(
                &app,
                Method::POST,
                "/v1/sandboxes",
                Some(TEST_TOKEN),
                Some("alice"),
                Some(body),
            )
            .await
        }
    };

    // Omitting `image` uses the operator's default, which was never pulled: 404, not an empty VM.
    let (status, _, body) = create(json!({ "id": "img-default" })).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let err: Value = serde_json::from_str(&body)?;
    assert_eq!(err["code"], "image_not_found");
    assert!(body.contains("registry.invalid/team/dev:1"));

    // An explicit image that exists locally overrides the default and works; the failed attempt
    // left nothing behind, so the same ID is free.
    let (status, _, body) = create(json!({ "id": "img-default", "image": "alpine:3.20" })).await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    Ok(())
}

#[tokio::test]
async fn default_owner_fills_a_missing_header_but_never_overrides_an_explicit_one()
-> Result<(), Box<dyn std::error::Error>> {
    let h = build_harness_with(true, |cfg| {
        cfg.default_owner = fleet_proto::OwnerId::new("solo").ok();
    })?;

    // No header: the authenticated request becomes the default owner for create, get, and list.
    let (status, _, body) = send(
        &h.app,
        Method::POST,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        None,
        Some(json!({ "id": "solo-1" })),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body)?["owner_id"], "solo");
    let (status, _, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes/solo-1",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    // An explicit header still wins, so other owners stay isolated from the default owner.
    let (status, _, _) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes/solo-1",
        Some(TEST_TOKEN),
        Some("mallory"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, body) = send(
        &h.app,
        Method::GET,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        Some("mallory"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_str::<Value>(&body)?, json!([]));

    // Without the Bearer token there is no fallback at all (the request is unauthorized), and a
    // server without a default owner still demands the header.
    let (status, _, _) = send(&h.app, Method::GET, "/v1/sandboxes", None, None, None).await?;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let strict = build_harness()?;
    let (status, _, _) = send(
        &strict.app,
        Method::GET,
        "/v1/sandboxes",
        Some(TEST_TOKEN),
        None,
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    Ok(())
}
