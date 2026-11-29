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

    let state = Arc::new(
        ServerState::new(ServerConfig {
            engine,
            vault: vault.clone(),
            api_token: Some(TEST_TOKEN.into()),
            allowed_secret_envs: vec![],
            workspace_root: ws_root.clone(),
            allow_explicit_rw_mounts: false,
        })?
        .with_host_secret("OPENAI_API_KEY", RAW_SECRET),
    );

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

    // Deleting snapshot while fork references it returns 409 Conflict.
    let (del_in_use, _, _) = send(
        &h.app,
        Method::DELETE,
        "/v1/snapshots/snap-srv-1",
        Some(TEST_TOKEN),
        Some("alice"),
        None,
    )
    .await?;
    assert_eq!(del_in_use, StatusCode::CONFLICT);

    for id in ["sbx-life-fork", "sbx-life-1"] {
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
