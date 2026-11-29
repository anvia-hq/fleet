use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use fleet_core::{
    BackendAbiVersion, EgressPolicy, ExecOutcome, ForkOptions, ImageSummary, ResourceLimits,
    SandboxConfig, SandboxRecord, SandboxSource, SandboxState, Snapshot, SnapshotOptions,
    VmCapabilities, WorkspaceDiff, WorkspaceMountMode,
};
use fleet_engine::ReconcileReport;
use fleet_proto::{
    ExecEvent, ExecRequest, FsEntry, MAX_FS_PAYLOAD_BYTES, OwnerId, SandboxId, SnapshotId,
    WorkspaceId,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::ApiError;
use crate::state::ServerState;

const MAX_HTTP_JSON_BODY_BYTES: usize = 2 * 1024 * 1024;
const SSE_EVENT_BUFFER: usize = 256;
const OWNER_HEADER: &str = "x-fleet-owner";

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

/// Builds the complete Axum router delegating strictly to `FleetEngine` (ADR 0001).
pub fn build_router(state: Arc<ServerState>) -> Router {
    let v1 = Router::new()
        .route("/images/pull", post(pull_image))
        .route("/sandboxes", post(create_sandbox).get(list_sandboxes))
        .route(
            "/sandboxes/{id}",
            get(get_sandbox)
                .patch(update_sandbox_lease)
                .delete(destroy_sandbox),
        )
        .route("/sandboxes/{id}/exec", post(exec_sandbox))
        .route("/sandboxes/{id}/exec/stream", post(exec_sandbox_stream))
        .route("/sandboxes/{id}/pty", get(crate::pty_ws::pty_websocket))
        .route("/sandboxes/{id}/fs/read", post(fs_read))
        .route("/sandboxes/{id}/fs/write", post(fs_write))
        .route("/sandboxes/{id}/fs/list", get(fs_list))
        .route("/sandboxes/{id}/diff", get(diff_sandbox))
        .route("/sandboxes/{id}/export", post(export_sandbox))
        .route("/sandboxes/{id}/stop", post(stop_sandbox))
        .route("/sandboxes/{id}/start", post(start_sandbox))
        .route("/sandboxes/{id}/snapshots", post(create_snapshot))
        .route("/snapshots", get(list_snapshots))
        .route("/snapshots/{id}", get(get_snapshot).delete(delete_snapshot))
        .route("/snapshots/{id}/fork", post(fork_snapshot))
        .route("/reconcile", post(reconcile))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_bearer_auth,
        ));

    let mut root = Router::new()
        .route("/healthz", get(healthz))
        .nest("/v1", v1);
    if state.enable_docs {
        root = root
            .route("/openapi.json", get(crate::docs::openapi_json))
            .route("/docs", get(crate::docs::scalar_docs));
    }
    root.layer(middleware::from_fn(apply_security_headers))
        .layer(DefaultBodyLimit::max(MAX_HTTP_JSON_BODY_BYTES))
        .with_state(state)
}

async fn apply_security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn require_bearer_auth(
    State(state): State<Arc<ServerState>>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if !state.requires_auth() {
        return Ok(next.run(request).await);
    }
    let mut auth_headers = request.headers().get_all(header::AUTHORIZATION).iter();
    let Some(raw_auth) = auth_headers.next() else {
        return Err(ApiError::unauthorized(
            "missing Authorization: Bearer token",
        ));
    };
    if auth_headers.next().is_some() {
        return Err(ApiError::unauthorized(
            "multiple Authorization headers are forbidden",
        ));
    }
    let Ok(auth_str) = raw_auth.to_str() else {
        return Err(ApiError::unauthorized("invalid Authorization header"));
    };
    let Some(token) = auth_str.strip_prefix("Bearer ") else {
        return Err(ApiError::unauthorized(
            "Authorization header must use Bearer scheme",
        ));
    };
    if !state.verify_bearer_token(token) {
        return Err(ApiError::unauthorized("invalid bearer token"));
    }
    Ok(next.run(request).await)
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    driver: &'static str,
    backend_abi: BackendAbiVersion,
    capabilities: VmCapabilities,
}

async fn healthz(State(state): State<Arc<ServerState>>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        driver: state.engine.driver_name(),
        backend_abi: state.engine.driver_backend_abi(),
        capabilities: state.engine.driver_capabilities(),
    })
}

#[derive(Debug, Deserialize)]
struct PullImageBody {
    reference: String,
}

async fn pull_image(
    State(state): State<Arc<ServerState>>,
    Json(body): Json<PullImageBody>,
) -> Result<Json<ImageSummary>, ApiError> {
    let summary = state.engine.pull_image(&body.reference).await?;
    Ok(Json(summary))
}

#[derive(Debug, Deserialize)]
struct CreateSecretSpec {
    env_var: String,
    allowed_hosts: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CreateSandboxBody {
    id: Option<SandboxId>,
    image: Option<String>,
    workspace_id: Option<WorkspaceId>,
    owner_id: Option<OwnerId>,
    workspace_path: Option<String>,
    #[serde(default)]
    workspace_mount: WorkspaceMountMode,
    limits: Option<ResourceLimits>,
    #[serde(default)]
    egress: EgressPolicy,
    #[serde(default)]
    secrets: Vec<CreateSecretSpec>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    ttl_ms: Option<u64>,
    idle_timeout_ms: Option<u64>,
}

async fn create_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(body): Json<CreateSandboxBody>,
) -> Result<(StatusCode, Json<SandboxRecord>), ApiError> {
    let owner = resolve_owner_for_create(&state, &headers, body.owner_id)?;
    let sandbox_id = match body.id {
        Some(id) => id,
        None => generate_sandbox_id()?,
    };
    let workspace_id = match body.workspace_id {
        Some(ws) => ws,
        None => WorkspaceId::new("default")?,
    };

    if body.workspace_mount == WorkspaceMountMode::ExplicitReadWrite
        && !state.allow_explicit_rw_mounts
    {
        return Err(ApiError::forbidden(
            "explicit_read_write mounts are disabled on this server",
        ));
    }

    let workspace_path = match body.workspace_path {
        Some(raw) => Some(
            state
                .resolve_contained_path(&raw, true)
                .await?
                .to_string_lossy()
                .into_owned(),
        ),
        None => None,
    };

    let mut config = SandboxConfig::new(
        sandbox_id.clone(),
        workspace_id,
        owner,
        SandboxSource::Image {
            reference: body.image.unwrap_or_else(|| state.default_image.clone()),
        },
    );
    config.workspace_path = workspace_path;
    config.workspace_mount = body.workspace_mount;
    if let Some(limits) = body.limits {
        config.limits = limits;
    }
    if let Some(ttl_ms) = body.ttl_ms {
        config.ttl_ms = ttl_ms;
    }
    if let Some(idle_timeout_ms) = body.idle_timeout_ms {
        config.idle_timeout_ms = idle_timeout_ms;
    }

    let minted_placeholders = apply_network_request(
        &state,
        &sandbox_id,
        &mut config,
        NetworkRequest {
            egress: body.egress,
            env: body.env,
            secrets: body.secrets,
        },
    )?;

    match state.engine.create(config).await {
        Ok(record) => Ok((StatusCode::CREATED, Json(record))),
        Err(err) => {
            rollback_placeholders(&state, &minted_placeholders);
            Err(err.into())
        }
    }
}

/// Egress, env, and secret bindings a create or fork request asks for.
struct NetworkRequest {
    egress: EgressPolicy,
    env: BTreeMap<String, String>,
    secrets: Vec<CreateSecretSpec>,
}

/// Validates the network part of a create/fork request and applies it to `config`, minting vault
/// placeholders for each secret. Returns the placeholders minted by THIS request so the caller can
/// roll them back if the engine call fails; a failure inside this function rolls back its own.
/// Rollback never touches another sandbox's secrets (for example on an ID collision).
fn apply_network_request(
    state: &ServerState,
    sandbox_id: &SandboxId,
    config: &mut SandboxConfig,
    request: NetworkRequest,
) -> Result<Vec<String>, ApiError> {
    let NetworkRequest {
        egress,
        env,
        secrets,
    } = request;

    if matches!(egress, EgressPolicy::Unrestricted) && !state.allow_unrestricted_egress {
        return Err(ApiError::forbidden(
            "unrestricted egress is disabled on this server (operator flag --allow-unrestricted-egress)",
        ));
    }
    if !matches!(egress, EgressPolicy::Disabled) || !secrets.is_empty() {
        validate_env_against_network(&env, &secrets)?;
    }
    if !secrets.is_empty() && !matches!(egress, EgressPolicy::Allowlist { .. }) {
        return Err(ApiError::bad_request(
            "secret bindings require EgressPolicy::Allowlist",
        ));
    }
    // Validate duplicate secret env_vars BEFORE touching SecretVault.
    let mut seen_secret_vars = BTreeSet::new();
    for spec in &secrets {
        if !seen_secret_vars.insert(spec.env_var.as_str()) {
            return Err(ApiError::bad_request("duplicate secret binding env_var"));
        }
    }

    config.egress = egress;
    config.env = env;

    let mut minted_placeholders: Vec<String> = Vec::with_capacity(secrets.len());
    for spec in secrets {
        let secret_val = match state.resolve_host_secret(&spec.env_var) {
            Ok(val) => val,
            Err(err) => {
                rollback_placeholders(state, &minted_placeholders);
                return Err(err);
            }
        };
        let binding = match state.vault.register_for_sandbox(
            sandbox_id,
            spec.env_var,
            secret_val,
            spec.allowed_hosts,
        ) {
            Ok(b) => b,
            Err(err) => {
                rollback_placeholders(state, &minted_placeholders);
                return Err(err.into());
            }
        };
        minted_placeholders.push(binding.placeholder.clone());
        config.secrets.push(binding);
    }
    Ok(minted_placeholders)
}

fn rollback_placeholders(state: &ServerState, placeholders: &[String]) {
    for placeholder in placeholders {
        let _ = state.vault.unregister(placeholder);
    }
}

#[derive(Debug, Deserialize)]
struct ScopeQuery {
    #[serde(default)]
    all: bool,
}

async fn list_sandboxes(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<Vec<SandboxRecord>>, ApiError> {
    let owner = resolve_collection_owner(&state, &headers, query.all)?;
    let records = state.engine.list(owner.as_ref()).await?;
    Ok(Json(records))
}

async fn get_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
) -> Result<Json<SandboxRecord>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let record = state.engine.get(&id, Some(&owner)).await?;
    Ok(Json(record))
}

#[derive(Debug, Deserialize)]
struct ExecBody {
    command: Vec<String>,
    cwd: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    timeout_ms: Option<u64>,
}

async fn exec_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<ExecBody>,
) -> Result<Json<ExecOutcome>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let req = build_exec_request(body)?;
    let outcome = state.engine.exec(&id, Some(&owner), req).await?;
    Ok(Json(outcome))
}

async fn exec_sandbox_stream(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<ExecBody>,
) -> Result<Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let req = build_exec_request(body)?;

    // Verify sandbox ownership, existence, and `Running` state BEFORE returning 200 SSE.
    let record = state.engine.get(&id, Some(&owner)).await?;
    if record.state != SandboxState::Running {
        return Err(fleet_core::CoreError::UnexpectedState {
            sandbox_id: id,
            state: record.state,
            expected: "running",
        }
        .into());
    }

    let (tx, rx) = mpsc::channel::<Event>(SSE_EVENT_BUFFER);
    let engine = Arc::clone(&state.engine);
    let mut shutdown_rx = state.shutdown_receiver();
    let overflowed = Arc::new(AtomicBool::new(false));
    let overflowed_cb = Arc::clone(&overflowed);
    let (overflow_tx, overflow_rx) = tokio::sync::oneshot::channel::<()>();
    let overflow_tx = Arc::new(std::sync::Mutex::new(Some(overflow_tx)));

    tokio::spawn(async move {
        let tx_chunk = tx.clone();
        let exec_fut = engine.exec_stream(
            &id,
            Some(&owner),
            req,
            Arc::new(move |chunk| {
                if overflowed_cb.load(Ordering::Relaxed) {
                    return;
                }
                let event_payload = ExecEvent::Chunk {
                    stream: chunk.stream,
                    data: String::from_utf8_lossy(&chunk.data).into_owned(),
                };
                if let Ok(json) = serde_json::to_string(&event_payload) {
                    if let Err(mpsc::error::TrySendError::Full(_)) =
                        tx_chunk.try_send(Event::default().event("chunk").data(json))
                    {
                        overflowed_cb.store(true, Ordering::SeqCst);
                        if let Ok(mut guard) = overflow_tx.lock() {
                            if let Some(signal) = guard.take() {
                                let _ = signal.send(());
                            }
                        }
                    }
                }
            }),
        );

        let overflow_signal_fut = async {
            if overflow_rx.await.is_err() {
                std::future::pending::<()>().await;
            }
        };

        tokio::select! {
            biased;
            _ = tx.closed() => {
                // Client disconnected mid-stream: drop exec_fut immediately to cancel work.
            }
            _ = shutdown_rx.changed() => {
                let payload = serde_json::json!({
                    "event": "error",
                    "code": "server_shutdown",
                    "error": "server shutting down"
                })
                .to_string();
                let _ = tx.try_send(Event::default().event("error").data(payload));
            }
            _ = overflow_signal_fut => {
                let payload = serde_json::json!({
                    "event": "error",
                    "code": "stream_overflow",
                    "error": "SSE client backpressure buffer exceeded; stream aborted"
                })
                .to_string();
                let _ = tx.send(Event::default().event("error").data(payload)).await;
            }
            res = exec_fut => {
                if overflowed.load(Ordering::SeqCst) {
                    let payload = serde_json::json!({
                        "event": "error",
                        "code": "stream_overflow",
                        "error": "SSE client backpressure buffer exceeded; stream aborted"
                    })
                    .to_string();
                    let _ = tx.send(Event::default().event("error").data(payload)).await;
                    return;
                }
                match res {
                    Ok(done) => {
                        if let Ok(json) = serde_json::to_string(&ExecEvent::Done(done)) {
                            let _ = tx.send(Event::default().event("done").data(json)).await;
                        }
                    }
                    Err(err) => {
                        let payload = serde_json::json!({
                            "event": "error",
                            "code": "exec_failed",
                            "error": err.to_string()
                        })
                        .to_string();
                        let _ = tx.send(Event::default().event("error").data(payload)).await;
                    }
                }
            }
        }
    });

    let stream = ReceiverStream::new(rx).map(Ok::<Event, Infallible>);
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

#[derive(Debug, Deserialize)]
struct FsReadBody {
    path: String,
}

#[derive(Debug, Serialize)]
struct FsReadResponse {
    sandbox_id: SandboxId,
    path: String,
    /// UTF-8 decoded content (lossy replacement for non-UTF-8 binary files; see `bytes` for raw length).
    content: String,
    bytes: usize,
}

async fn fs_read(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<FsReadBody>,
) -> Result<Json<FsReadResponse>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let data = state.engine.fs_read(&id, Some(&owner), &body.path).await?;
    Ok(Json(FsReadResponse {
        sandbox_id: id,
        path: body.path,
        bytes: data.len(),
        content: String::from_utf8_lossy(&data).into_owned(),
    }))
}

#[derive(Debug, Deserialize)]
struct FsWriteBody {
    path: String,
    content: String,
}

#[derive(Debug, Serialize)]
struct FsWriteResponse {
    sandbox_id: SandboxId,
    path: String,
    bytes_written: usize,
}

async fn fs_write(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<FsWriteBody>,
) -> Result<Json<FsWriteResponse>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    if body.content.len() > MAX_FS_PAYLOAD_BYTES {
        return Err(ApiError::payload_too_large(format!(
            "fs write exceeds maximum size ({MAX_FS_PAYLOAD_BYTES} bytes)"
        )));
    }
    let bytes_written = state
        .engine
        .fs_write(&id, Some(&owner), &body.path, body.content.as_bytes())
        .await?;
    Ok(Json(FsWriteResponse {
        sandbox_id: id,
        path: body.path,
        bytes_written,
    }))
}

#[derive(Debug, Deserialize)]
struct FsListQuery {
    #[serde(default = "default_dot")]
    path: String,
}

fn default_dot() -> String {
    ".".into()
}

async fn fs_list(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Query(query): Query<FsListQuery>,
) -> Result<Json<Vec<FsEntry>>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let entries = state.engine.fs_list(&id, Some(&owner), &query.path).await?;
    Ok(Json(entries))
}

async fn diff_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
) -> Result<Json<WorkspaceDiff>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let diff = state.engine.diff(&id, Some(&owner)).await?;
    Ok(Json(diff))
}

#[derive(Debug, Deserialize)]
struct ExportBody {
    out_dir: String,
}

async fn export_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<ExportBody>,
) -> Result<Json<WorkspaceDiff>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let dest = state.resolve_contained_path(&body.out_dir, false).await?;
    let dest_str = dest.to_string_lossy();
    let diff = state.engine.export(&id, Some(&owner), &dest_str).await?;
    Ok(Json(diff))
}

async fn stop_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
) -> Result<Json<SandboxRecord>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let record = state.engine.stop(&id, Some(&owner)).await?;
    Ok(Json(record))
}

async fn start_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
) -> Result<Json<SandboxRecord>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let record = state.engine.start(&id, Some(&owner)).await?;
    Ok(Json(record))
}

/// `Option<Option<T>>` that tells an absent field (`None`) from an explicit `null` (`Some(None)`).
fn present_or_null<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateLeaseBody {
    ttl_ms: Option<u64>,
    #[serde(default, deserialize_with = "present_or_null")]
    idle_timeout_ms: Option<Option<u64>>,
    #[serde(default)]
    touch: bool,
}

async fn update_sandbox_lease(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<UpdateLeaseBody>,
) -> Result<Json<SandboxRecord>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let record = state
        .engine
        .update_lease(
            &id,
            Some(&owner),
            fleet_engine::LeaseUpdate {
                ttl_ms: body.ttl_ms,
                idle_timeout_ms: body.idle_timeout_ms,
                touch: body.touch,
            },
        )
        .await?;
    Ok(Json(record))
}

#[derive(Debug, Deserialize)]
struct DestroyQuery {
    #[serde(default)]
    force: bool,
}

#[derive(Debug, Serialize)]
struct DestroyResponse {
    sandbox_id: SandboxId,
    destroyed: bool,
}

async fn destroy_sandbox(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Query(query): Query<DestroyQuery>,
) -> Result<Json<DestroyResponse>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    state.engine.destroy(&id, Some(&owner), query.force).await?;
    Ok(Json(DestroyResponse {
        sandbox_id: id,
        destroyed: true,
    }))
}

#[derive(Debug, Deserialize)]
struct CreateSnapshotBody {
    id: Option<SnapshotId>,
    #[serde(default)]
    include_memory: bool,
}

async fn create_snapshot(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SandboxId>,
    Json(body): Json<CreateSnapshotBody>,
) -> Result<(StatusCode, Json<Snapshot>), ApiError> {
    let owner = require_owner(&state, &headers)?;
    let snapshot_id = match body.id {
        Some(snap_id) => snap_id,
        None => generate_snapshot_id()?,
    };
    let snap = state
        .engine
        .snapshot_with_options(
            &id,
            snapshot_id,
            Some(&owner),
            SnapshotOptions {
                include_memory: body.include_memory,
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(snap)))
}

async fn list_snapshots(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<Vec<Snapshot>>, ApiError> {
    let owner = resolve_collection_owner(&state, &headers, query.all)?;
    let snaps = state.engine.list_snapshots(owner.as_ref()).await?;
    Ok(Json(snaps))
}

async fn get_snapshot(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SnapshotId>,
) -> Result<Json<Snapshot>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    let snap = state.engine.get_snapshot(&id, Some(&owner)).await?;
    Ok(Json(snap))
}

#[derive(Debug, Deserialize)]
struct ForkSnapshotBody {
    id: Option<SandboxId>,
    owner_id: Option<OwnerId>,
    limits: Option<ResourceLimits>,
    ttl_ms: Option<u64>,
    idle_timeout_ms: Option<u64>,
    #[serde(default)]
    require_memory: bool,
    #[serde(default)]
    egress: EgressPolicy,
    #[serde(default)]
    secrets: Vec<CreateSecretSpec>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

async fn fork_snapshot(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(snapshot_id): Path<SnapshotId>,
    Json(body): Json<ForkSnapshotBody>,
) -> Result<(StatusCode, Json<SandboxRecord>), ApiError> {
    let owner = resolve_owner_for_create(&state, &headers, body.owner_id)?;
    let sandbox_id = match body.id {
        Some(id) => id,
        None => generate_sandbox_id()?,
    };
    let mut config = SandboxConfig::new(
        sandbox_id,
        WorkspaceId::new("default")?,
        owner.clone(),
        SandboxSource::Snapshot {
            snapshot_id: snapshot_id.clone(),
        },
    );
    if let Some(limits) = body.limits {
        config.limits = limits;
    }
    if let Some(ttl_ms) = body.ttl_ms {
        config.ttl_ms = ttl_ms;
    }
    if let Some(idle_timeout_ms) = body.idle_timeout_ms {
        config.idle_timeout_ms = idle_timeout_ms;
    }
    let minted_placeholders = apply_network_request(
        &state,
        &config.id.clone(),
        &mut config,
        NetworkRequest {
            egress: body.egress,
            env: body.env,
            secrets: body.secrets,
        },
    )?;
    match state
        .engine
        .fork_with_options(
            &snapshot_id,
            Some(&owner),
            config,
            ForkOptions {
                require_memory: body.require_memory,
            },
        )
        .await
    {
        Ok(record) => Ok((StatusCode::CREATED, Json(record))),
        Err(err) => {
            rollback_placeholders(&state, &minted_placeholders);
            Err(err.into())
        }
    }
}

#[derive(Debug, Serialize)]
struct DeleteSnapshotResponse {
    snapshot_id: SnapshotId,
    deleted: bool,
}

async fn delete_snapshot(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(id): Path<SnapshotId>,
) -> Result<Json<DeleteSnapshotResponse>, ApiError> {
    let owner = require_owner(&state, &headers)?;
    state.engine.delete_snapshot(&id, Some(&owner)).await?;
    Ok(Json(DeleteSnapshotResponse {
        snapshot_id: id,
        deleted: true,
    }))
}

async fn reconcile(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<ReconcileReport>, ApiError> {
    let owner = resolve_collection_owner(&state, &headers, query.all)?;
    let report = state.engine.reconcile(owner.as_ref()).await?;
    Ok(Json(report))
}

/// Reads the single `X-Fleet-Owner` header. When it is absent, an authenticated request (the
/// server has an API token, so the Bearer check already passed) falls back to the operator's
/// `--default-owner`; an explicit header always wins (ADR 0009).
fn extract_owner(state: &ServerState, headers: &HeaderMap) -> Result<Option<OwnerId>, ApiError> {
    let mut values = headers.get_all(OWNER_HEADER).iter();
    let Some(raw) = values.next() else {
        return Ok(state.default_owner_for_authenticated());
    };
    if values.next().is_some() {
        return Err(ApiError::bad_request(
            "multiple X-Fleet-Owner headers are forbidden",
        ));
    }
    let s = raw
        .to_str()
        .map_err(|_| ApiError::bad_request("X-Fleet-Owner header must be valid ASCII"))?;
    Ok(Some(OwnerId::new(s)?))
}

pub(crate) fn require_owner(state: &ServerState, headers: &HeaderMap) -> Result<OwnerId, ApiError> {
    extract_owner(state, headers)?.ok_or_else(|| {
        ApiError::bad_request("X-Fleet-Owner header is required for owner-scoped operations")
    })
}

fn resolve_collection_owner(
    state: &ServerState,
    headers: &HeaderMap,
    all: bool,
) -> Result<Option<OwnerId>, ApiError> {
    if all {
        return Ok(None);
    }
    Ok(Some(require_owner(state, headers)?))
}

fn resolve_owner_for_create(
    state: &ServerState,
    headers: &HeaderMap,
    body_owner: Option<OwnerId>,
) -> Result<OwnerId, ApiError> {
    // The operator's default owner stands in only when the caller named no owner at all, so an
    // explicit body `owner_id` is never rejected just because a default exists.
    let header_owner = if body_owner.is_some() && !headers.contains_key(OWNER_HEADER) {
        None
    } else {
        extract_owner(state, headers)?
    };
    match (header_owner, body_owner) {
        (Some(hdr), Some(explicit)) if hdr != explicit => Err(ApiError::bad_request(
            "X-Fleet-Owner header must match request body owner_id",
        )),
        (Some(hdr), _) => Ok(hdr),
        (None, Some(explicit)) => Ok(explicit),
        (None, None) => Err(ApiError::bad_request(
            "owner_id is required in request body or X-Fleet-Owner header",
        )),
    }
}

fn build_exec_request(body: ExecBody) -> Result<ExecRequest, ApiError> {
    if body.command.is_empty() {
        return Err(ApiError::bad_request("exec command must not be empty"));
    }
    if let Some(cwd) = &body.cwd {
        if cwd.contains('\0') {
            return Err(ApiError::bad_request("exec cwd must not contain NUL"));
        }
    }
    if body.timeout_ms == Some(0) {
        return Err(ApiError::bad_request(
            "exec timeout_ms must be greater than zero",
        ));
    }
    for (key, value) in &body.env {
        if key.is_empty() || key.contains('=') || key.contains('\0') {
            return Err(ApiError::bad_request(
                "exec env key must be non-empty without '=' or NUL",
            ));
        }
        if value.contains('\0') {
            return Err(ApiError::bad_request("exec env value must not contain NUL"));
        }
        if RESERVED_NET_ENV
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            return Err(ApiError::bad_request(format!(
                "exec env '{key}' must not override managed proxy/CA environment variables"
            )));
        }
    }
    let mut req = ExecRequest::new(body.command);
    req.cwd = body.cwd;
    req.env = body.env;
    req.timeout_ms = body.timeout_ms;
    Ok(req)
}

fn validate_env_against_network(
    env: &BTreeMap<String, String>,
    secrets: &[CreateSecretSpec],
) -> Result<(), ApiError> {
    for key in env.keys() {
        if secrets.iter().any(|s| &s.env_var == key) {
            return Err(ApiError::bad_request(format!(
                "env '{key}' must not collide with secret '{key}'"
            )));
        }
        if RESERVED_NET_ENV
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            return Err(ApiError::bad_request(format!(
                "env '{key}' is managed by the host egress proxy"
            )));
        }
    }
    Ok(())
}

fn generate_sandbox_id() -> Result<SandboxId, ApiError> {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    Ok(SandboxId::new(format!("sbx-{}", &raw[..12]))?)
}

fn generate_snapshot_id() -> Result<SnapshotId, ApiError> {
    let raw = uuid::Uuid::new_v4().simple().to_string();
    Ok(SnapshotId::new(format!("snap-{}", &raw[..12]))?)
}
