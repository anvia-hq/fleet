//! MCP tool catalog and the mapping from tool calls to `fleet-server` router requests.
//!
//! Tools never carry policy: every call is translated into the equivalent HTTP request and
//! dispatched in-process, so path containment, secret allowlists, owner scoping, and env
//! validation stay enforced in exactly one place (`fleet-server`, ADR 0001 / ADR 0006).

use axum::http::Method;
use fleet_proto::{SandboxId, SnapshotId};
use serde_json::{Map, Value, json};

/// A fully resolved router request derived from a tool call.
#[derive(Debug)]
pub struct RouterCall {
    pub method: Method,
    pub path: String,
    pub body: Option<Value>,
}

#[derive(Debug)]
pub enum ToolError {
    UnknownTool(String),
    InvalidArguments(String),
}

struct ToolSpec {
    name: &'static str,
    description: &'static str,
    schema: Value,
    read_only: bool,
    destructive: bool,
}

fn catalog() -> Vec<ToolSpec> {
    let sandbox_id =
        json!({ "type": "string", "description": "Sandbox ID (e.g. sbx-1a2b3c4d5e6f)." });
    let snapshot_id =
        json!({ "type": "string", "description": "Snapshot ID (e.g. snap-1a2b3c4d5e6f)." });
    let limits = json!({
        "type": "object",
        "description": "Resource limits; all four fields are required when set.",
        "properties": {
            "vcpus": { "type": "integer", "minimum": 1 },
            "memory_mib": { "type": "integer", "minimum": 1 },
            "disk_mib": { "type": "integer", "minimum": 1 },
            "default_exec_timeout_ms": { "type": "integer", "minimum": 1 }
        },
        "required": ["vcpus", "memory_mib", "disk_mib", "default_exec_timeout_ms"],
        "additionalProperties": false
    });

    vec![
        ToolSpec {
            name: "image_pull",
            description: "Pull an OCI image into the local content-addressed cache.",
            schema: json!({
                "type": "object",
                "properties": { "reference": { "type": "string", "description": "Image reference, e.g. alpine:3.20." } },
                "required": ["reference"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_create",
            description: "Create and start an isolated microVM sandbox. Network egress is disabled unless \
                `egress_hosts` is set (or `egress_unrestricted`, if the operator enabled it). Secrets are referenced by host environment variable name only; \
                the guest receives opaque placeholders and real values are injected by the host proxy \
                for the listed hosts.",
            schema: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string", "description": "Optional sandbox ID; generated when omitted." },
                    "image": { "type": "string", "description": "OCI image reference." },
                    "workspace_path": { "type": "string", "description": "Host directory (inside the server's workspace root) to fork copy-on-write into /workspace." },
                    "workspace_mount": { "type": "string", "enum": ["cow_fork", "read_only", "explicit_read_write"], "description": "Workspace mount mode; defaults to cow_fork. explicit_read_write is refused unless the operator enabled it." },
                    "egress_hosts": { "type": "array", "items": { "type": "string" }, "description": "Allowlisted egress hosts (hostname, IP, or *.domain). Omit to disable networking." },
                    "egress_unrestricted": { "type": "boolean", "description": "Allow any public host through the host proxy, on any port. Refused unless the operator enabled it; cannot be combined with secrets or egress_hosts." },
                    "secrets": {
                        "type": "array",
                        "description": "Host secrets to bind. Requires egress_hosts and an operator-allowlisted env var.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "env_var": { "type": "string" },
                                "allowed_hosts": { "type": "array", "items": { "type": "string" } }
                            },
                            "required": ["env_var", "allowed_hosts"],
                            "additionalProperties": false
                        }
                    },
                    "env": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Guest environment variables." },
                    "ttl_ms": { "type": "integer", "minimum": 1 },
                    "idle_timeout_ms": { "type": "integer", "minimum": 1 },
                    "limits": limits.clone()
                },
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_list",
            description: "List sandboxes owned by this MCP session's owner.",
            schema: json!({ "type": "object", "properties": {}, "additionalProperties": false }),
            read_only: true,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_exec",
            description: "Run a command inside a running sandbox and return exit code, stdout, and stderr (as text).",
            schema: json!({
                "type": "object",
                "properties": {
                    "sandbox_id": sandbox_id.clone(),
                    "command": { "type": "array", "items": { "type": "string" }, "minItems": 1, "description": "Argv vector, e.g. [\"/bin/sh\", \"-c\", \"make test\"]." },
                    "cwd": { "type": "string" },
                    "env": { "type": "object", "additionalProperties": { "type": "string" } },
                    "timeout_ms": { "type": "integer", "minimum": 1 }
                },
                "required": ["sandbox_id", "command"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "fs_read",
            description: "Read a file from a sandbox (UTF-8, lossy for binary content). Requires a sandbox created with workspace_path.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone(), "path": { "type": "string" } },
                "required": ["sandbox_id", "path"],
                "additionalProperties": false
            }),
            read_only: true,
            destructive: false,
        },
        ToolSpec {
            name: "fs_write",
            description: "Write a UTF-8 file inside a sandbox, replacing existing content. Requires a sandbox created with workspace_path.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone(), "path": { "type": "string" }, "content": { "type": "string" } },
                "required": ["sandbox_id", "path", "content"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: true,
        },
        ToolSpec {
            name: "fs_list",
            description: "List directory entries inside a sandbox. Requires a sandbox created with workspace_path.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone(), "path": { "type": "string", "description": "Directory path; defaults to '.'." } },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: true,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_diff",
            description: "Show file changes made in a sandbox's copy-on-write workspace compared to the host workspace.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone() },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: true,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_export",
            description: "Export a sandbox's workspace changes to a new directory inside the server's workspace root.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone(), "out_dir": { "type": "string", "description": "Destination subdirectory inside the workspace root." } },
                "required": ["sandbox_id", "out_dir"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_stop",
            description: "Stop a running sandbox while keeping its workspace and state.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone() },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_start",
            description: "Start a stopped sandbox from its preserved disk and workspace. Grants a fresh TTL window. Not available for sandboxes created with secrets.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone() },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_extend",
            description: "Extend a sandbox's lease: set a new TTL measured from now, change or disable the idle timeout (idle_timeout_ms: null), and/or send a heartbeat (touch). Provide at least one.",
            schema: json!({
                "type": "object",
                "properties": {
                    "sandbox_id": sandbox_id.clone(),
                    "ttl_ms": { "type": "integer", "minimum": 1, "description": "New TTL measured from now." },
                    "idle_timeout_ms": { "type": ["integer", "null"], "minimum": 1, "description": "New idle timeout, or null to disable idle reaping." },
                    "touch": { "type": "boolean", "description": "Record activity now (heartbeat)." }
                },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "sandbox_destroy",
            description: "Permanently destroy a sandbox and its workspace fork.",
            schema: json!({
                "type": "object",
                "properties": { "sandbox_id": sandbox_id.clone(), "force": { "type": "boolean", "description": "Destroy even if the sandbox is still running." } },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: true,
        },
        ToolSpec {
            name: "snapshot_create",
            description: "Capture a copy-on-write snapshot of a sandbox. include_memory requires a backend with live memory snapshots (Firecracker).",
            schema: json!({
                "type": "object",
                "properties": {
                    "sandbox_id": sandbox_id,
                    "id": { "type": "string", "description": "Optional snapshot ID; generated when omitted." },
                    "include_memory": { "type": "boolean" }
                },
                "required": ["sandbox_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "snapshot_list",
            description: "List snapshots owned by this MCP session's owner.",
            schema: json!({ "type": "object", "properties": {}, "additionalProperties": false }),
            read_only: true,
            destructive: false,
        },
        ToolSpec {
            name: "snapshot_fork",
            description: "Create a new sandbox by forking a snapshot.",
            schema: json!({
                "type": "object",
                "properties": {
                    "snapshot_id": snapshot_id.clone(),
                    "id": { "type": "string", "description": "Optional new sandbox ID; generated when omitted." },
                    "require_memory": { "type": "boolean", "description": "Fail instead of falling back to a disk-only fork." },
                    "ttl_ms": { "type": "integer", "minimum": 1 },
                    "idle_timeout_ms": { "type": "integer", "minimum": 1 },
                    "limits": limits,
                    "egress_hosts": { "type": "array", "items": { "type": "string" }, "description": "Allowlisted egress hosts for the fork. Omit to disable networking." },
                    "egress_unrestricted": { "type": "boolean", "description": "Allow any public host. Refused unless the operator enabled it; cannot be combined with secrets or egress_hosts." },
                    "env": { "type": "object", "additionalProperties": { "type": "string" } },
                    "secrets": { "type": "array", "description": "Host secrets to bind (requires egress_hosts).", "items": { "type": "object", "properties": { "env_var": { "type": "string" }, "allowed_hosts": { "type": "array", "items": { "type": "string" } } }, "required": ["env_var", "allowed_hosts"], "additionalProperties": false } }
                },
                "required": ["snapshot_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: false,
        },
        ToolSpec {
            name: "snapshot_delete",
            description: "Permanently delete a snapshot.",
            schema: json!({
                "type": "object",
                "properties": { "snapshot_id": snapshot_id },
                "required": ["snapshot_id"],
                "additionalProperties": false
            }),
            read_only: false,
            destructive: true,
        },
    ]
}

/// Returns the `tools/list` payload entries.
#[must_use]
pub fn definitions() -> Vec<Value> {
    catalog()
        .into_iter()
        .map(|tool| {
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.schema,
                "annotations": {
                    "readOnlyHint": tool.read_only,
                    "destructiveHint": tool.destructive,
                    "openWorldHint": false
                }
            })
        })
        .collect()
}

/// Validates tool arguments and resolves them into a router request.
pub fn build_call(name: &str, args: &Map<String, Value>) -> Result<RouterCall, ToolError> {
    match name {
        "image_pull" => {
            only_keys(args, &["reference"])?;
            post(
                "/v1/images/pull",
                json!({ "reference": req_str(args, "reference")? }),
            )
        }
        "sandbox_create" => {
            only_keys(
                args,
                &[
                    "id",
                    "image",
                    "workspace_path",
                    "workspace_mount",
                    "egress_hosts",
                    "egress_unrestricted",
                    "secrets",
                    "env",
                    "ttl_ms",
                    "idle_timeout_ms",
                    "limits",
                ],
            )?;
            let mut body = pick(
                args,
                &[
                    "id",
                    "image",
                    "workspace_path",
                    "env",
                    "ttl_ms",
                    "idle_timeout_ms",
                    "limits",
                    "secrets",
                ],
            );
            if let Some(mode) = args.get("workspace_mount") {
                body.insert("workspace_mount".into(), mode.clone());
            }
            if let Some(egress) = egress_policy(args)? {
                body.insert("egress".into(), egress);
            }
            if let Some(Value::String(id)) = body.get("id") {
                SandboxId::new(id.as_str()).map_err(invalid)?;
            }
            post("/v1/sandboxes", Value::Object(body))
        }
        "sandbox_list" => {
            only_keys(args, &[])?;
            get("/v1/sandboxes".into())
        }
        "sandbox_exec" => {
            only_keys(args, &["sandbox_id", "command", "cwd", "env", "timeout_ms"])?;
            let id = sandbox_id(args)?;
            let body = pick(args, &["command", "cwd", "env", "timeout_ms"]);
            if !body.contains_key("command") {
                return Err(ToolError::InvalidArguments("'command' is required".into()));
            }
            post(&format!("/v1/sandboxes/{id}/exec"), Value::Object(body))
        }
        "fs_read" => {
            only_keys(args, &["sandbox_id", "path"])?;
            let id = sandbox_id(args)?;
            post(
                &format!("/v1/sandboxes/{id}/fs/read"),
                json!({ "path": req_str(args, "path")? }),
            )
        }
        "fs_write" => {
            only_keys(args, &["sandbox_id", "path", "content"])?;
            let id = sandbox_id(args)?;
            post(
                &format!("/v1/sandboxes/{id}/fs/write"),
                json!({ "path": req_str(args, "path")?, "content": req_str(args, "content")? }),
            )
        }
        "fs_list" => {
            only_keys(args, &["sandbox_id", "path"])?;
            let id = sandbox_id(args)?;
            let path = opt_str(args, "path")?.unwrap_or_else(|| ".".into());
            get(format!(
                "/v1/sandboxes/{id}/fs/list?path={}",
                percent_encode(&path)
            ))
        }
        "sandbox_diff" => {
            only_keys(args, &["sandbox_id"])?;
            get(format!("/v1/sandboxes/{}/diff", sandbox_id(args)?))
        }
        "sandbox_export" => {
            only_keys(args, &["sandbox_id", "out_dir"])?;
            let id = sandbox_id(args)?;
            post(
                &format!("/v1/sandboxes/{id}/export"),
                json!({ "out_dir": req_str(args, "out_dir")? }),
            )
        }
        "sandbox_stop" => {
            only_keys(args, &["sandbox_id"])?;
            post(
                &format!("/v1/sandboxes/{}/stop", sandbox_id(args)?),
                json!({}),
            )
        }
        "sandbox_start" => {
            only_keys(args, &["sandbox_id"])?;
            post(
                &format!("/v1/sandboxes/{}/start", sandbox_id(args)?),
                json!({}),
            )
        }
        "sandbox_extend" => {
            only_keys(args, &["sandbox_id", "ttl_ms", "idle_timeout_ms", "touch"])?;
            let id = sandbox_id(args)?;
            let body = pick(args, &["ttl_ms", "idle_timeout_ms", "touch"]);
            if body.is_empty() {
                return Err(ToolError::InvalidArguments(
                    "provide at least one of ttl_ms, idle_timeout_ms, touch".into(),
                ));
            }
            Ok(RouterCall {
                method: Method::PATCH,
                path: format!("/v1/sandboxes/{id}"),
                body: Some(Value::Object(body)),
            })
        }
        "sandbox_destroy" => {
            only_keys(args, &["sandbox_id", "force"])?;
            let id = sandbox_id(args)?;
            let force = opt_bool(args, "force")?.unwrap_or(false);
            Ok(RouterCall {
                method: Method::DELETE,
                path: format!("/v1/sandboxes/{id}?force={force}"),
                body: None,
            })
        }
        "snapshot_create" => {
            only_keys(args, &["sandbox_id", "id", "include_memory"])?;
            let id = sandbox_id(args)?;
            let body = pick(args, &["id", "include_memory"]);
            if let Some(Value::String(snap)) = body.get("id") {
                SnapshotId::new(snap.as_str()).map_err(invalid)?;
            }
            post(
                &format!("/v1/sandboxes/{id}/snapshots"),
                Value::Object(body),
            )
        }
        "snapshot_list" => {
            only_keys(args, &[])?;
            get("/v1/snapshots".into())
        }
        "snapshot_fork" => {
            only_keys(
                args,
                &[
                    "snapshot_id",
                    "id",
                    "require_memory",
                    "ttl_ms",
                    "idle_timeout_ms",
                    "limits",
                    "egress_hosts",
                    "egress_unrestricted",
                    "env",
                    "secrets",
                ],
            )?;
            let snap = snapshot_id(args)?;
            let mut body = pick(
                args,
                &[
                    "id",
                    "require_memory",
                    "ttl_ms",
                    "idle_timeout_ms",
                    "limits",
                    "env",
                    "secrets",
                ],
            );
            if let Some(egress) = egress_policy(args)? {
                body.insert("egress".into(), egress);
            }
            if let Some(Value::String(id)) = body.get("id") {
                SandboxId::new(id.as_str()).map_err(invalid)?;
            }
            post(&format!("/v1/snapshots/{snap}/fork"), Value::Object(body))
        }
        "snapshot_delete" => {
            only_keys(args, &["snapshot_id"])?;
            Ok(RouterCall {
                method: Method::DELETE,
                path: format!("/v1/snapshots/{}", snapshot_id(args)?),
                body: None,
            })
        }
        other => Err(ToolError::UnknownTool(other.to_string())),
    }
}

/// Maps `egress_unrestricted` / `egress_hosts` to the API's `egress` policy object.
fn egress_policy(args: &Map<String, Value>) -> Result<Option<Value>, ToolError> {
    let unrestricted = opt_bool(args, "egress_unrestricted")?.unwrap_or(false);
    if unrestricted && args.contains_key("egress_hosts") {
        return Err(ToolError::InvalidArguments(
            "egress_unrestricted cannot be combined with egress_hosts".into(),
        ));
    }
    if unrestricted {
        return Ok(Some(json!({ "mode": "unrestricted" })));
    }
    Ok(args
        .get("egress_hosts")
        .map(|hosts| json!({ "mode": "allowlist", "hosts": hosts })))
}

fn post(path: &str, body: Value) -> Result<RouterCall, ToolError> {
    Ok(RouterCall {
        method: Method::POST,
        path: path.to_string(),
        body: Some(body),
    })
}

fn get(path: String) -> Result<RouterCall, ToolError> {
    Ok(RouterCall {
        method: Method::GET,
        path,
        body: None,
    })
}

fn invalid(err: impl std::fmt::Display) -> ToolError {
    ToolError::InvalidArguments(err.to_string())
}

/// Rejects unexpected keys so models get clear feedback and can never smuggle fields such as
/// `owner_id` past the adapter (the owner is fixed per MCP session).
fn only_keys(args: &Map<String, Value>, allowed: &[&str]) -> Result<(), ToolError> {
    for key in args.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ToolError::InvalidArguments(format!(
                "unknown argument '{key}'"
            )));
        }
    }
    Ok(())
}

fn pick(args: &Map<String, Value>, keys: &[&str]) -> Map<String, Value> {
    keys.iter()
        .filter_map(|key| args.get(*key).map(|v| ((*key).to_string(), v.clone())))
        .collect()
}

fn req_str(args: &Map<String, Value>, key: &str) -> Result<String, ToolError> {
    match args.get(key) {
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(ToolError::InvalidArguments(format!(
            "'{key}' must be a string"
        ))),
        None => Err(ToolError::InvalidArguments(format!("'{key}' is required"))),
    }
}

fn opt_str(args: &Map<String, Value>, key: &str) -> Result<Option<String>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(ToolError::InvalidArguments(format!(
            "'{key}' must be a string"
        ))),
    }
}

fn opt_bool(args: &Map<String, Value>, key: &str) -> Result<Option<bool>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(ToolError::InvalidArguments(format!(
            "'{key}' must be a boolean"
        ))),
    }
}

/// Validated IDs are the only values interpolated into URL paths (no traversal or injection).
fn sandbox_id(args: &Map<String, Value>) -> Result<String, ToolError> {
    let raw = req_str(args, "sandbox_id")?;
    Ok(SandboxId::new(raw).map_err(invalid)?.as_str().to_string())
}

fn snapshot_id(args: &Map<String, Value>) -> Result<String, ToolError> {
    let raw = req_str(args, "snapshot_id")?;
    Ok(SnapshotId::new(raw).map_err(invalid)?.as_str().to_string())
}

fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            _ => Map::new(),
        }
    }

    #[test]
    fn every_catalog_tool_resolves_with_minimal_valid_arguments() {
        let samples = [
            ("image_pull", json!({ "reference": "alpine:3.20" })),
            ("sandbox_create", json!({})),
            ("sandbox_list", json!({})),
            (
                "sandbox_exec",
                json!({ "sandbox_id": "sbx-a", "command": ["ls"] }),
            ),
            ("fs_read", json!({ "sandbox_id": "sbx-a", "path": "a" })),
            (
                "fs_write",
                json!({ "sandbox_id": "sbx-a", "path": "a", "content": "x" }),
            ),
            ("fs_list", json!({ "sandbox_id": "sbx-a" })),
            ("sandbox_diff", json!({ "sandbox_id": "sbx-a" })),
            (
                "sandbox_export",
                json!({ "sandbox_id": "sbx-a", "out_dir": "out" }),
            ),
            ("sandbox_stop", json!({ "sandbox_id": "sbx-a" })),
            ("sandbox_start", json!({ "sandbox_id": "sbx-a" })),
            (
                "sandbox_extend",
                json!({ "sandbox_id": "sbx-a", "idle_timeout_ms": null }),
            ),
            ("sandbox_destroy", json!({ "sandbox_id": "sbx-a" })),
            ("snapshot_create", json!({ "sandbox_id": "sbx-a" })),
            ("snapshot_list", json!({})),
            ("snapshot_fork", json!({ "snapshot_id": "snap-a" })),
            ("snapshot_delete", json!({ "snapshot_id": "snap-a" })),
        ];
        assert_eq!(samples.len(), definitions().len());
        for (name, value) in samples {
            assert!(
                build_call(name, &args(value)).is_ok(),
                "{name} should resolve"
            );
        }
    }

    #[test]
    fn rejects_owner_smuggling_unknown_keys_and_path_injection() {
        let smuggled = build_call("sandbox_create", &args(json!({ "owner_id": "victim" })));
        assert!(matches!(smuggled, Err(ToolError::InvalidArguments(_))));

        for bad_id in ["../etc", "sbx/../x", "a?b=c", ""] {
            let call = build_call("sandbox_diff", &args(json!({ "sandbox_id": bad_id })));
            assert!(
                matches!(call, Err(ToolError::InvalidArguments(_))),
                "id {bad_id:?} must be rejected"
            );
        }
        assert!(matches!(
            build_call("nope", &Map::new()),
            Err(ToolError::UnknownTool(_))
        ));
    }

    #[test]
    fn fs_list_percent_encodes_query_and_egress_hosts_become_allowlist() -> Result<(), ToolError> {
        let call = build_call(
            "fs_list",
            &args(json!({ "sandbox_id": "sbx-a", "path": "a b&c/../x" })),
        )?;
        assert_eq!(
            call.path,
            "/v1/sandboxes/sbx-a/fs/list?path=a%20b%26c%2F..%2Fx"
        );

        let create = build_call(
            "sandbox_create",
            &args(json!({ "egress_hosts": ["example.com"] })),
        )?;
        assert_eq!(
            create.body,
            Some(json!({ "egress": { "mode": "allowlist", "hosts": ["example.com"] } }))
        );
        Ok(())
    }
}
