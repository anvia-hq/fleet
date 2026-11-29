use std::sync::OnceLock;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

const SCALAR_CDN_URL: &str =
    "https://cdn.jsdelivr.net/npm/@scalar/api-reference@1.85.0/dist/browser/standalone.js";
const SCALAR_CDN_SRI: &str =
    "sha384-AFQZ3EtrUL5WZ6bmH4IJDGTnipFpTk1ot4TwMFuHfnV6KGSF31Q2aXGNuyhu0nNZ";

const DOCS_CSP: &str = "default-src 'none'; \
    script-src https://cdn.jsdelivr.net; \
    style-src 'self' 'unsafe-inline'; \
    font-src 'self' data:; \
    img-src 'self' data: blob:; \
    connect-src 'self'; \
    object-src 'none'; \
    base-uri 'none'; \
    form-action 'none'; \
    frame-ancestors 'none'";

static OPENAPI_JSON_CACHE: OnceLock<String> = OnceLock::new();
static SCALAR_HTML_CACHE: OnceLock<String> = OnceLock::new();

/// Serves the cached OpenAPI 3.1.0 specification JSON at `GET /openapi.json`.
pub(crate) async fn openapi_json() -> Response {
    let body = OPENAPI_JSON_CACHE.get_or_init(|| {
        serde_json::to_string_pretty(&openapi_spec())
            .unwrap_or_else(|_| r#"{"openapi":"3.1.0","info":{"title":"fleet-server"}}"#.into())
    });
    let mut resp = (StatusCode::OK, body.as_str()).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp
}

/// Serves the Scalar interactive API reference UI at `GET /docs`.
pub(crate) async fn scalar_docs() -> Response {
    let html = SCALAR_HTML_CACHE.get_or_init(|| {
        format!(
            r#"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>fleet-server API Reference</title>
    <style>
      body {{ margin: 0; padding: 0; }}
    </style>
  </head>
  <body>
    <script
      id="api-reference"
      type="application/json"
      data-url="/openapi.json"
      data-configuration='{{"theme":"kepler","layout":"modern","hideClientButton":false,"proxyUrl":""}}'
    ></script>
    <script
      src="{SCALAR_CDN_URL}"
      integrity="{SCALAR_CDN_SRI}"
      crossorigin="anonymous"
    ></script>
  </body>
</html>
"#
        )
    });
    let mut resp = (StatusCode::OK, html.as_str()).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(DOCS_CSP),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    resp
}

/// Builds the complete OpenAPI 3.1.0 specification for `fleet-server`.
#[must_use]
pub fn openapi_spec() -> Value {
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "fleet-server API",
            "version": env!("CARGO_PKG_VERSION"),
            "summary": "Hardware-isolated microVM sandbox runtime HTTP, SSE, and WebSocket API",
            "description": "REST, Server-Sent Events (SSE), and WebSocket PTY API over `fleet-engine` supporting `libkrun` (macOS Apple Silicon & Linux KVM) and `Firecracker` (Linux KVM + Tier 3 live memory-state snapshots).\n\nAll `/v1/*` routes enforce Bearer token authentication when `--api-token` / `FLEET_API_TOKEN` is configured (mandatory on non-loopback binds). Owner-scoped endpoints require the `X-Fleet-Owner` header."
        },
        "tags": [
            { "name": "Health", "description": "Server health and active VMM driver capabilities" },
            { "name": "Images", "description": "OCI Registry v2 image pull and local content-addressed cache" },
            { "name": "Sandboxes", "description": "MicroVM sandbox lifecycle, CoW workspace isolation, and diff/export" },
            { "name": "Execution", "description": "Buffered command execution, SSE live streaming, and WebSocket interactive PTY" },
            { "name": "Filesystem", "description": "Host-mediated workspace file read, write, and directory listing" },
            { "name": "Snapshots", "description": "Tier 1 CoW disk snapshots, Tier 3 Firecracker live memory-state snapshots, and instant forks" },
            { "name": "Operations", "description": "Crash recovery and TTL/idle expiration reconciliation" }
        ],
        "security": [{ "bearerAuth": [] }],
        "paths": openapi_paths(),
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "Bearer token configured via `--api-token` or `FLEET_API_TOKEN`. Optional on loopback binds; mandatory on non-loopback binds."
                }
            },
            "parameters": openapi_parameters(),
            "schemas": openapi_schemas()
        }
    })
}

const ID_PATTERN: &str = "^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$";

fn openapi_parameters() -> Value {
    json!({
        "XFleetOwner": {
            "name": "X-Fleet-Owner",
            "in": "header",
            "required": true,
            "description": "Caller owner identifier enforcing multi-user sandbox and snapshot isolation (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`). Optional when the server runs with --default-owner and an API token: authenticated requests without the header act as that owner. An explicit header always wins.",
            "schema": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": ID_PATTERN, "examples": ["alice"] }
        },
        "XFleetOwnerOptional": {
            "name": "X-Fleet-Owner",
            "in": "header",
            "required": false,
            "description": "Caller owner identifier (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`). Required unless `owner_id` is provided in the body (or `all=true` on collection routes). Must match body `owner_id` if both are supplied.",
            "schema": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": ID_PATTERN, "examples": ["alice"] }
        },
        "SandboxIdPath": {
            "name": "id",
            "in": "path",
            "required": true,
            "description": "Validated sandbox identifier (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`).",
            "schema": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": ID_PATTERN, "examples": ["sbx-demo"] }
        },
        "SnapshotIdPath": {
            "name": "id",
            "in": "path",
            "required": true,
            "description": "Validated snapshot identifier (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`).",
            "schema": { "type": "string", "minLength": 1, "maxLength": 64, "pattern": ID_PATTERN, "examples": ["snap-1"] }
        },
        "AllOwnersQuery": {
            "name": "all",
            "in": "query",
            "required": false,
            "description": "When `true`, operate across all owners instead of scoping to `X-Fleet-Owner`.",
            "schema": { "type": "boolean", "default": false }
        }
    })
}

fn error_ref() -> Value {
    json!({
        "application/json": {
            "schema": { "$ref": "#/components/schemas/ErrorBody" }
        }
    })
}

fn openapi_paths() -> Value {
    let err = error_ref();
    json!({
        "/healthz": {
            "get": {
                "tags": ["Health"],
                "summary": "Health and driver capability probe",
                "description": "Unauthenticated liveness probe returning server version, active VMM driver, backend ABI, and snapshot capabilities.",
                "security": [],
                "responses": {
                    "200": {
                        "description": "Server healthy",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/HealthResponse" } } }
                    }
                }
            }
        },
        "/v1/images/pull": {
            "post": {
                "tags": ["Images"],
                "summary": "Pull an OCI image into the local store",
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/PullImageBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "Image pulled and verified",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ImageSummary" } } }
                    },
                    "400": { "description": "Invalid image reference", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "500": { "description": "Storage or pull failure", "content": err }
                }
            }
        },
        "/v1/sandboxes": {
            "post": {
                "tags": ["Sandboxes"],
                "summary": "Create and boot a new microVM sandbox",
                "description": "Creates an isolated microVM sandbox with optional CoW workspace fork, egress allowlist, and zero-leak secret placeholder bindings.",
                "parameters": [{ "$ref": "#/components/parameters/XFleetOwnerOptional" }],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CreateSandboxBody" } } }
                },
                "responses": {
                    "201": {
                        "description": "Sandbox created and running",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Invalid config, env collision, or missing owner", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Secret not allowlisted, path escape, or RW mount disabled", "content": err },
                    "404": { "description": "Image has not been pulled (code image_not_found); pull it first or run the server with --auto-pull-images", "content": err },
                    "409": { "description": "Sandbox ID already exists", "content": err },
                    "500": { "description": "Driver or storage failure", "content": err },
                    "502": { "description": "Host egress network proxy failure", "content": err }
                }
            },
            "get": {
                "tags": ["Sandboxes"],
                "summary": "List sandboxes",
                "parameters": [
                    { "$ref": "#/components/parameters/XFleetOwnerOptional" },
                    { "$ref": "#/components/parameters/AllOwnersQuery" }
                ],
                "responses": {
                    "200": {
                        "description": "List of sandboxes",
                        "content": {
                            "application/json": {
                                "schema": { "type": "array", "items": { "$ref": "#/components/schemas/SandboxRecord" } }
                            }
                        }
                    },
                    "400": { "description": "Missing X-Fleet-Owner when all=false", "content": err },
                    "401": { "description": "Unauthorized", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}": {
            "get": {
                "tags": ["Sandboxes"],
                "summary": "Get sandbox metadata and state",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Sandbox record",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Missing or invalid X-Fleet-Owner header or sandbox ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err }
                }
            },
            "patch": {
                "tags": ["Sandboxes"],
                "summary": "Extend or edit a sandbox lease (TTL, idle timeout, heartbeat)",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/LeaseUpdateBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "Updated sandbox record",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Empty or invalid lease update, or missing X-Fleet-Owner header", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not starting, running, or stopped", "content": err }
                }
            },
            "delete": {
                "tags": ["Sandboxes"],
                "summary": "Destroy a sandbox and reclaim its storage",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" },
                    {
                        "name": "force",
                        "in": "query",
                        "required": false,
                        "description": "Force-stop and destroy even if the sandbox is currently running.",
                        "schema": { "type": "boolean", "default": false }
                    }
                ],
                "responses": {
                    "200": {
                        "description": "Sandbox destroyed",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/DestroyResponse" } } }
                    },
                    "400": { "description": "Missing or invalid X-Fleet-Owner header or sandbox ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox still running without force=true", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/stop": {
            "post": {
                "tags": ["Sandboxes"],
                "summary": "Stop a running sandbox",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Sandbox stopped",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Missing or invalid X-Fleet-Owner header or sandbox ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Invalid state transition", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/start": {
            "post": {
                "tags": ["Sandboxes"],
                "summary": "Start a stopped sandbox from its preserved disk and workspace",
                "description": "Re-attaches the persisted egress policy and grants a fresh TTL window. Starting a running sandbox is a no-op. Sandboxes created with secret bindings cannot be restarted.",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Sandbox running",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Missing owner header, or the sandbox cannot be restarted (secret bindings)", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not stopped", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/exec": {
            "post": {
                "tags": ["Execution"],
                "summary": "Execute a command inside a running sandbox (buffered)",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ExecBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "Execution completed",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ExecOutcome" } } }
                    },
                    "400": { "description": "Invalid command, env, or timeout", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not running", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/exec/stream": {
            "post": {
                "tags": ["Execution"],
                "summary": "Execute a command and stream output over SSE",
                "description": "Streams live stdout/stderr chunks as Server-Sent Events (`event: chunk`, `event: done`, `event: error`). Each `data:` payload is a JSON `ExecSseEvent`.",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ExecBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "SSE stream of `chunk`, `done`, and `error` events",
                        "content": {
                            "text/event-stream": {
                                "schema": { "$ref": "#/components/schemas/ExecSseEvent" }
                            }
                        }
                    },
                    "400": { "description": "Invalid command, env, or timeout", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not running", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/pty": {
            "get": {
                "tags": ["Execution"],
                "summary": "Open an interactive PTY shell over WebSocket",
                "description": "Upgrades to a full-duplex WebSocket connected to a real Linux PTY (`/dev/pts/N`) inside the guest microVM.\n\n**Client -> Server frames:**\n- Binary frame: raw stdin bytes\n- Text JSON frame: `{\"type\":\"input\",\"data\":\"...\"}`, `{\"type\":\"resize\",\"cols\":120,\"rows\":40}`, or `{\"type\":\"close\"}`\n\n**Server -> Client frames:**\n- Binary frame: raw PTY stdout/stderr bytes\n- Text JSON frame: `{\"type\":\"exit\",\"exit_code\":0}` or `{\"type\":\"error\",\"message\":\"...\"}`",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" },
                    { "name": "cols", "in": "query", "schema": { "type": "integer", "minimum": 1, "maximum": 1000, "default": 80 } },
                    { "name": "rows", "in": "query", "schema": { "type": "integer", "minimum": 1, "maximum": 1000, "default": 24 } },
                    { "name": "cwd", "in": "query", "schema": { "type": "string", "example": "/workspace" } },
                    { "name": "term", "in": "query", "schema": { "type": "string", "default": "xterm-256color" } },
                    { "name": "shell", "in": "query", "schema": { "type": "string", "default": "/bin/sh" } }
                ],
                "responses": {
                    "101": { "description": "Switching Protocols (WebSocket PTY stream established)" },
                    "400": { "description": "Invalid PTY query parameters", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not running", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/fs/read": {
            "post": {
                "tags": ["Filesystem"],
                "summary": "Read a file from the sandbox workspace",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/FsReadBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "File content read",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/FsReadResponse" } } }
                    },
                    "400": { "description": "Invalid path or traversal attempt", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not in a readable state (running or stopped)", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/fs/write": {
            "post": {
                "tags": ["Filesystem"],
                "summary": "Write a file into the sandbox workspace",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/FsWriteBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "File written",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/FsWriteResponse" } } }
                    },
                    "400": { "description": "Invalid path or traversal attempt", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not in a writable state (running or stopped)", "content": err },
                    "413": { "description": "Payload exceeds maximum fs write size", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/fs/list": {
            "get": {
                "tags": ["Filesystem"],
                "summary": "List directory entries inside the sandbox workspace",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" },
                    {
                        "name": "path",
                        "in": "query",
                        "required": false,
                        "description": "Relative path inside the workspace (defaults to `.`).",
                        "schema": { "type": "string", "default": "." }
                    }
                ],
                "responses": {
                    "200": {
                        "description": "Directory entries",
                        "content": {
                            "application/json": {
                                "schema": { "type": "array", "items": { "$ref": "#/components/schemas/FsEntry" } }
                            }
                        }
                    },
                    "400": { "description": "Invalid path", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not in a readable state (running or stopped)", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/diff": {
            "get": {
                "tags": ["Sandboxes"],
                "summary": "Compute workspace diff against the sandbox's base workspace",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Workspace diff entries",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/WorkspaceDiff" } } }
                    },
                    "400": { "description": "Missing X-Fleet-Owner or sandbox has no workspace_path", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not in a diffable state (running or stopped)", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/export": {
            "post": {
                "tags": ["Sandboxes"],
                "summary": "Export sandbox workspace changes to a contained host directory",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ExportBody" } } }
                },
                "responses": {
                    "200": {
                        "description": "Exported diff summary",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/WorkspaceDiff" } } }
                    },
                    "400": { "description": "Invalid out_dir", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user or out_dir escapes --workspace-root", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Sandbox is not in an exportable state (running or stopped)", "content": err }
                }
            }
        },
        "/v1/sandboxes/{id}/snapshots": {
            "post": {
                "tags": ["Snapshots"],
                "summary": "Create a snapshot of a sandbox (Tier 1 disk or Tier 3 live RAM)",
                "description": "Captures a CoW disk snapshot (and, when `include_memory=true` on Firecracker, a crash-consistent Tier 3 live memory + vCPU + ext4 snapshot).",
                "parameters": [
                    { "$ref": "#/components/parameters/SandboxIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/CreateSnapshotBody" } } }
                },
                "responses": {
                    "201": {
                        "description": "Snapshot created",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/Snapshot" } } }
                    },
                    "400": { "description": "Missing X-Fleet-Owner or invalid sandbox/snapshot ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Sandbox not found", "content": err },
                    "409": { "description": "Snapshot already exists or invalid sandbox state", "content": err },
                    "501": { "description": "Active driver does not support live memory snapshots", "content": err }
                }
            }
        },
        "/v1/snapshots": {
            "get": {
                "tags": ["Snapshots"],
                "summary": "List snapshots",
                "parameters": [
                    { "$ref": "#/components/parameters/XFleetOwnerOptional" },
                    { "$ref": "#/components/parameters/AllOwnersQuery" }
                ],
                "responses": {
                    "200": {
                        "description": "List of snapshots",
                        "content": {
                            "application/json": {
                                "schema": { "type": "array", "items": { "$ref": "#/components/schemas/Snapshot" } }
                            }
                        }
                    },
                    "400": { "description": "Missing X-Fleet-Owner when all=false", "content": err },
                    "401": { "description": "Unauthorized", "content": err }
                }
            }
        },
        "/v1/snapshots/{id}": {
            "get": {
                "tags": ["Snapshots"],
                "summary": "Get snapshot metadata",
                "parameters": [
                    { "$ref": "#/components/parameters/SnapshotIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Snapshot record",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/Snapshot" } } }
                    },
                    "400": { "description": "Missing or invalid X-Fleet-Owner header or snapshot ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Snapshot not found", "content": err }
                }
            },
            "delete": {
                "tags": ["Snapshots"],
                "summary": "Delete a snapshot",
                "parameters": [
                    { "$ref": "#/components/parameters/SnapshotIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwner" }
                ],
                "responses": {
                    "200": {
                        "description": "Snapshot deleted",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/DeleteSnapshotResponse" } } }
                    },
                    "400": { "description": "Missing or invalid X-Fleet-Owner header or snapshot ID", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Snapshot not found", "content": err },
                    "409": { "description": "Snapshot has dependent children or active sandboxes", "content": err }
                }
            }
        },
        "/v1/snapshots/{id}/fork": {
            "post": {
                "tags": ["Snapshots"],
                "summary": "Fork a new sandbox from a snapshot",
                "description": "Restores directly from RAM (~57ms on Firecracker KVM) when the snapshot includes live memory and backend ABI matches, or falls back to Tier 1 CoW disk boot unless `require_memory=true`.",
                "parameters": [
                    { "$ref": "#/components/parameters/SnapshotIdPath" },
                    { "$ref": "#/components/parameters/XFleetOwnerOptional" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ForkSnapshotBody" } } }
                },
                "responses": {
                    "201": {
                        "description": "Forked sandbox created and running",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SandboxRecord" } } }
                    },
                    "400": { "description": "Invalid config or missing owner", "content": err },
                    "401": { "description": "Unauthorized", "content": err },
                    "403": { "description": "Owned by another user", "content": err },
                    "404": { "description": "Snapshot not found", "content": err },
                    "409": { "description": "Target sandbox ID already exists", "content": err },
                    "501": { "description": "require_memory=true cannot be satisfied by active driver/ABI", "content": err }
                }
            }
        },
        "/v1/reconcile": {
            "post": {
                "tags": ["Operations"],
                "summary": "Reconcile dead shims and reap expired sandboxes",
                "parameters": [
                    { "$ref": "#/components/parameters/XFleetOwnerOptional" },
                    { "$ref": "#/components/parameters/AllOwnersQuery" }
                ],
                "responses": {
                    "200": {
                        "description": "Reconciliation report",
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/ReconcileReport" } } }
                    },
                    "400": { "description": "Missing X-Fleet-Owner when all=false", "content": err },
                    "401": { "description": "Unauthorized", "content": err }
                }
            }
        }
    })
}

fn openapi_schemas() -> Value {
    let mut map = serde_json::Map::new();
    for part in [
        openapi_core_schemas(),
        openapi_sandbox_schemas(),
        openapi_snapshot_schemas(),
    ] {
        if let Value::Object(entries) = part {
            map.extend(entries);
        }
    }
    Value::Object(map)
}

fn openapi_core_schemas() -> Value {
    json!({
        "ErrorBody": {
            "type": "object",
            "required": ["code", "error"],
            "properties": {
                "code": { "type": "string", "example": "bad_request" },
                "error": { "type": "string", "example": "X-Fleet-Owner header is required for owner-scoped operations" }
            }
        },
        "BackendAbiVersion": {
            "type": "object",
            "required": ["driver", "abi"],
            "properties": {
                "driver": { "type": "string", "example": "shim:firecracker" },
                "abi": { "type": "string", "example": "firecracker-v1+proto-v1" }
            }
        },
        "VmCapabilities": {
            "type": "object",
            "required": ["disk_snapshot", "live_memory_snapshot", "warm_pool"],
            "properties": {
                "disk_snapshot": { "type": "boolean" },
                "live_memory_snapshot": { "type": "boolean" },
                "warm_pool": { "type": "boolean" }
            }
        },
        "HealthResponse": {
            "type": "object",
            "required": ["status", "version", "driver", "backend_abi", "capabilities"],
            "properties": {
                "status": { "type": "string", "example": "ok" },
                "version": { "type": "string", "example": env!("CARGO_PKG_VERSION") },
                "driver": { "type": "string", "example": "shim" },
                "backend_abi": { "$ref": "#/components/schemas/BackendAbiVersion" },
                "capabilities": { "$ref": "#/components/schemas/VmCapabilities" }
            }
        },
        "PullImageBody": {
            "type": "object",
            "required": ["reference"],
            "properties": {
                "reference": { "type": "string", "example": "alpine:3.20" }
            }
        },
        "ImageSummary": {
            "type": "object",
            "required": ["reference", "digest", "layer_count", "total_bytes"],
            "properties": {
                "reference": { "type": "string", "example": "registry-1.docker.io/library/alpine:3.20" },
                "digest": { "type": "string", "example": "sha256:45e09956..." },
                "layer_count": { "type": "integer", "minimum": 0 },
                "total_bytes": { "type": "integer", "minimum": 0 }
            }
        },
        "ResourceLimits": {
            "type": "object",
            "required": ["vcpus", "memory_mib", "disk_mib", "default_exec_timeout_ms"],
            "properties": {
                "vcpus": { "type": "integer", "minimum": 1, "maximum": 255, "default": 2 },
                "memory_mib": { "type": "integer", "minimum": 64, "default": 512 },
                "disk_mib": { "type": "integer", "minimum": 64, "default": 2048 },
                "default_exec_timeout_ms": { "type": "integer", "minimum": 1, "default": 60000 }
            }
        },
        "EgressPolicy": {
            "oneOf": [
                {
                    "type": "object",
                    "required": ["mode"],
                    "properties": {
                        "mode": { "const": "disabled" }
                    }
                },
                {
                    "type": "object",
                    "required": ["mode", "hosts"],
                    "properties": {
                        "mode": { "const": "allowlist" },
                        "hosts": {
                            "type": "array",
                            "items": { "type": "string", "example": "api.openai.com" }
                        }
                    }
                },
                {
                    "type": "object",
                    "description": "Any public host on any port through the host proxy. Requires the operator flag --allow-unrestricted-egress and cannot be combined with secrets.",
                    "required": ["mode"],
                    "properties": {
                        "mode": { "const": "unrestricted" }
                    }
                }
            ]
        },
        "WorkspaceMountMode": {
            "type": "string",
            "enum": ["cow_fork", "read_only", "explicit_read_write"],
            "default": "cow_fork"
        },
        "CreateSecretSpec": {
            "type": "object",
            "required": ["env_var", "allowed_hosts"],
            "properties": {
                "env_var": { "type": "string", "example": "OPENAI_API_KEY" },
                "allowed_hosts": {
                    "type": "array",
                    "minItems": 1,
                    "items": { "type": "string", "example": "api.openai.com" }
                }
            }
        },
        "CreateSandboxBody": {
            "type": "object",
            "properties": {
                "id": { "type": ["string", "null"], "example": "sbx-demo" },
                "image": { "type": "string", "example": "alpine:3.20", "description": "OCI image reference. Defaults to the server's --default-image / FLEET_DEFAULT_IMAGE (alpine:3.20 unless configured). It must already be pulled unless the server runs with --auto-pull-images." },
                "workspace_id": { "type": ["string", "null"], "example": "default" },
                "owner_id": { "type": ["string", "null"], "example": "alice" },
                "workspace_path": { "type": ["string", "null"], "description": "Host directory strictly contained inside `--workspace-root`." },
                "workspace_mount": { "$ref": "#/components/schemas/WorkspaceMountMode" },
                "limits": { "oneOf": [{ "$ref": "#/components/schemas/ResourceLimits" }, { "type": "null" }] },
                "egress": { "$ref": "#/components/schemas/EgressPolicy" },
                "secrets": { "type": "array", "items": { "$ref": "#/components/schemas/CreateSecretSpec" }, "default": [] },
                "env": { "type": "object", "additionalProperties": { "type": "string" }, "default": {} },
                "ttl_ms": { "type": ["integer", "null"], "minimum": 1, "example": 1800000 },
                "idle_timeout_ms": { "type": ["integer", "null"], "minimum": 1, "example": 600000 }
            }
        }
    })
}

fn openapi_sandbox_schemas() -> Value {
    json!({
        "SandboxSource": {
            "oneOf": [
                {
                    "type": "object",
                    "required": ["kind", "reference"],
                    "properties": {
                        "kind": { "const": "image" },
                        "reference": { "type": "string" }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "snapshot_id"],
                    "properties": {
                        "kind": { "const": "snapshot" },
                        "snapshot_id": { "type": "string" }
                    }
                }
            ]
        },
        "SandboxState": {
            "type": "string",
            "enum": ["creating", "starting", "running", "snapshotting", "stopping", "stopped", "failed", "destroyed"]
        },
        "SandboxRecord": {
            "type": "object",
            "required": [
                "id", "workspace_id", "owner_id", "source", "state", "driver",
                "shim_pid", "control_socket", "workspace_mount",
                "created_at_ms", "last_active_at_ms", "ttl_ms", "idle_timeout_ms"
            ],
            "properties": {
                "id": { "type": "string" },
                "workspace_id": { "type": "string" },
                "owner_id": { "type": "string" },
                "source": { "$ref": "#/components/schemas/SandboxSource" },
                "state": { "$ref": "#/components/schemas/SandboxState" },
                "driver": { "type": "string", "example": "shim:firecracker" },
                "shim_pid": { "type": ["integer", "null"] },
                "control_socket": { "type": ["string", "null"] },
                "rootfs_path": { "type": "string" },
                "workspace_path": { "type": "string" },
                "workspace_mount": { "$ref": "#/components/schemas/WorkspaceMountMode" },
                "workspace_fork_path": { "type": "string" },
                "parent_snapshot": { "type": "string" },
                "created_at_ms": { "type": "integer", "minimum": 0 },
                "last_active_at_ms": { "type": "integer", "minimum": 0 },
                "ttl_ms": { "type": "integer", "minimum": 1, "description": "Lifetime from creation; a lease update moves the deadline to now + the requested ttl_ms." },
                "idle_timeout_ms": { "type": ["integer", "null"], "minimum": 1, "description": "null means idle reaping is disabled." }
            }
        },
        "LeaseUpdateBody": {
            "type": "object",
            "additionalProperties": false,
            "description": "At least one field is required.",
            "properties": {
                "ttl_ms": { "type": "integer", "minimum": 1, "description": "New TTL measured from now (max one year)." },
                "idle_timeout_ms": { "type": ["integer", "null"], "minimum": 1, "description": "New idle timeout, or null to disable idle reaping." },
                "touch": { "type": "boolean", "description": "Heartbeat: record activity now (Running sandboxes only)." }
            }
        },
        "ExecBody": {
            "type": "object",
            "required": ["command"],
            "properties": {
                "command": {
                    "type": "array",
                    "minItems": 1,
                    "items": { "type": "string" },
                    "example": ["/bin/sh", "-c", "uname -a"]
                },
                "cwd": { "type": ["string", "null"], "example": "/workspace" },
                "env": { "type": "object", "additionalProperties": { "type": "string" }, "default": {} },
                "timeout_ms": { "type": ["integer", "null"], "minimum": 1, "example": 30000 }
            }
        },
        "ExecOutcome": {
            "type": "object",
            "required": ["exit_code", "stdout", "stderr", "duration_ms", "timed_out"],
            "properties": {
                "exit_code": { "type": "integer" },
                "stdout": { "type": "array", "items": { "type": "integer", "minimum": 0, "maximum": 255 }, "description": "Raw stdout bytes." },
                "stderr": { "type": "array", "items": { "type": "integer", "minimum": 0, "maximum": 255 }, "description": "Raw stderr bytes." },
                "duration_ms": { "type": "integer", "minimum": 0 },
                "timed_out": { "type": "boolean" }
            }
        },
        "ExecSseEvent": {
            "oneOf": [
                {
                    "type": "object",
                    "required": ["event", "stream", "data"],
                    "properties": {
                        "event": { "const": "chunk" },
                        "stream": { "type": "string", "enum": ["stdout", "stderr"] },
                        "data": { "type": "string" }
                    }
                },
                {
                    "type": "object",
                    "required": ["event", "exit_code", "duration_ms", "timed_out"],
                    "properties": {
                        "event": { "const": "done" },
                        "exit_code": { "type": "integer" },
                        "duration_ms": { "type": "integer" },
                        "timed_out": { "type": "boolean" }
                    }
                },
                {
                    "type": "object",
                    "required": ["event", "code", "error"],
                    "properties": {
                        "event": { "const": "error" },
                        "code": { "type": "string", "enum": ["exec_failed", "stream_overflow", "server_shutdown"] },
                        "error": { "type": "string" }
                    }
                }
            ]
        },
        "FsReadBody": {
            "type": "object",
            "required": ["path"],
            "properties": {
                "path": { "type": "string", "example": "notes.txt" }
            }
        },
        "FsReadResponse": {
            "type": "object",
            "required": ["sandbox_id", "path", "content", "bytes"],
            "properties": {
                "sandbox_id": { "type": "string" },
                "path": { "type": "string" },
                "content": { "type": "string" },
                "bytes": { "type": "integer", "minimum": 0 }
            }
        },
        "FsWriteBody": {
            "type": "object",
            "required": ["path", "content"],
            "properties": {
                "path": { "type": "string", "example": "notes.txt" },
                "content": { "type": "string", "example": "hello fleet" }
            }
        },
        "FsWriteResponse": {
            "type": "object",
            "required": ["sandbox_id", "path", "bytes_written"],
            "properties": {
                "sandbox_id": { "type": "string" },
                "path": { "type": "string" },
                "bytes_written": { "type": "integer", "minimum": 0 }
            }
        },
        "FsEntry": {
            "type": "object",
            "required": ["name", "kind", "size_bytes"],
            "properties": {
                "name": { "type": "string" },
                "kind": { "type": "string", "enum": ["file", "directory", "symlink"] },
                "size_bytes": { "type": "integer", "minimum": 0 }
            }
        },
        "DiffEntry": {
            "type": "object",
            "required": ["path", "kind"],
            "properties": {
                "path": { "type": "string" },
                "kind": { "type": "string", "enum": ["added", "modified", "deleted"] }
            }
        },
        "WorkspaceDiff": {
            "type": "object",
            "required": ["entries"],
            "properties": {
                "entries": { "type": "array", "items": { "$ref": "#/components/schemas/DiffEntry" } }
            }
        },
        "ExportBody": {
            "type": "object",
            "required": ["out_dir"],
            "properties": {
                "out_dir": { "type": "string", "example": "exports/run-1" }
            }
        }
    })
}

fn openapi_snapshot_schemas() -> Value {
    json!({
        "DestroyResponse": {
            "type": "object",
            "required": ["sandbox_id", "destroyed"],
            "properties": {
                "sandbox_id": { "type": "string" },
                "destroyed": { "type": "boolean" }
            }
        },
        "CreateSnapshotBody": {
            "type": "object",
            "properties": {
                "id": { "type": ["string", "null"], "example": "snap-1" },
                "include_memory": { "type": "boolean", "default": false, "description": "Capture Tier 3 live memory + vCPU + ext4 state (Firecracker KVM)." }
            }
        },
        "DiskSnapshotRef": {
            "type": "object",
            "required": ["digest", "size_bytes"],
            "properties": {
                "digest": { "type": "string" },
                "size_bytes": { "type": "integer", "minimum": 0 }
            }
        },
        "MemorySnapshotRef": {
            "type": "object",
            "required": ["digest", "size_bytes"],
            "properties": {
                "digest": { "type": "string" },
                "size_bytes": { "type": "integer", "minimum": 0 }
            }
        },
        "Snapshot": {
            "type": "object",
            "required": ["id", "workspace_id", "owner_id", "parent", "disk", "workspace_disk", "memory", "backend_abi", "created_at_ms"],
            "properties": {
                "id": { "type": "string" },
                "workspace_id": { "type": "string" },
                "owner_id": { "type": "string" },
                "parent": { "type": ["string", "null"] },
                "disk": { "$ref": "#/components/schemas/DiskSnapshotRef" },
                "workspace_disk": { "oneOf": [{ "$ref": "#/components/schemas/DiskSnapshotRef" }, { "type": "null" }] },
                "memory": { "oneOf": [{ "$ref": "#/components/schemas/MemorySnapshotRef" }, { "type": "null" }] },
                "backend_abi": { "$ref": "#/components/schemas/BackendAbiVersion" },
                "created_at_ms": { "type": "integer" }
            }
        },
        "ForkSnapshotBody": {
            "type": "object",
            "properties": {
                "id": { "type": ["string", "null"], "example": "sbx-fork-1" },
                "owner_id": { "type": ["string", "null"], "example": "alice" },
                "limits": { "oneOf": [{ "$ref": "#/components/schemas/ResourceLimits" }, { "type": "null" }] },
                "ttl_ms": { "type": ["integer", "null"], "minimum": 1 },
                "idle_timeout_ms": { "type": ["integer", "null"], "minimum": 1 },
                "require_memory": { "type": "boolean", "default": false, "description": "Fail closed (501) if Tier 3 live memory restore cannot be used." },
                "egress": { "$ref": "#/components/schemas/EgressPolicy" },
                "env": { "type": "object", "additionalProperties": { "type": "string" } },
                "secrets": {
                    "type": "array",
                    "description": "Host secrets to bind; same rules as sandbox creation (requires an allowlist egress policy).",
                    "items": { "$ref": "#/components/schemas/CreateSecretSpec" }
                }
            }
        },
        "DeleteSnapshotResponse": {
            "type": "object",
            "required": ["snapshot_id", "deleted"],
            "properties": {
                "snapshot_id": { "type": "string" },
                "deleted": { "type": "boolean" }
            }
        },
        "ReconcileReport": {
            "type": "object",
            "required": ["marked_failed", "reaped_expired"],
            "properties": {
                "marked_failed": { "type": "array", "items": { "type": "string" } },
                "reaped_expired": { "type": "array", "items": { "type": "string" } }
            }
        }
    })
}
