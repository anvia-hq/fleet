# MCP server (`fleet-mcp`)

`fleet-mcp` is a Model Context Protocol server over stdio. It embeds the fleet engine, so it needs no daemon and no network port. Each MCP session is bound to one owner; you cannot choose or change the owner from a tool call.

## Install in a client

Claude Code:

```sh
claude mcp add fleet -- fleet-mcp --workspace-root /path/to/projects
```

Any client that uses an `mcpServers` JSON config:

```json
{
  "mcpServers": {
    "fleet": {
      "command": "fleet-mcp",
      "args": ["--workspace-root", "/path/to/projects"],
      "env": { "FLEET_DRIVER": "libkrun" }
    }
  }
}
```

## Server flags

| Flag | Env | Purpose |
| --- | --- | --- |
| `--workspace-root <dir>` | `FLEET_WORKSPACE_ROOT` | Only host directory tools may read from or export into. Defaults to the current directory. |
| `--allow-secret-env <NAME>` | | Host env var the agent may bind as a secret. Repeatable. Default: none. |
| `--allow-explicit-rw-mounts` | | Permit `explicit_read_write` host mounts. Off by default. |
| `--allow-unrestricted-egress` | `FLEET_ALLOW_UNRESTRICTED_EGRESS` | Let the agent create sandboxes with `egress_unrestricted`. Off by default. |
| `--allow-egress-cidr <cidr>` | `FLEET_ALLOW_EGRESS_CIDRS` | Internal IP or CIDR sandboxes may reach despite SSRF blocking (for example a LAN control plane). Repeatable. |
| `--allow-connect-port <port>` | `FLEET_ALLOW_CONNECT_PORTS` | Extra `CONNECT` port besides 443. |
| `--default-image <ref>` | `FLEET_DEFAULT_IMAGE` | Image used when `image` is omitted (default `alpine:3.20`). |
| `--auto-pull-images` | `FLEET_AUTO_PULL_IMAGES` | Pull a missing image on create instead of failing with `image_not_found`. |
| `--owner <id>` | `FLEET_OWNER` | Owner identity for the session. Defaults to `$USER`. |
| `--driver <shim\|libkrun\|firecracker\|mock>` | `FLEET_DRIVER` | VMM backend. `mock` is for tests only. |
| `--data-dir <dir>` | `FLEET_HOME` | State and image storage. |
| `--reap-interval-secs <n>` | | Background TTL/idle reaping interval; `0` disables. |

Backend-specific flags (`--shim-bin`, `--agent-bin`, `--firecracker-*`) match `fleet-server` and the CLI.

## Tools

Every tool returns one text block containing JSON. `isError: true` means the call was refused or failed; the text explains why.

| Tool | Arguments | Notes |
| --- | --- | --- |
| `image_pull` | `reference` | Cache an OCI image. |
| `sandbox_create` | `id?`, `image?`, `workspace_path?`, `workspace_mount?`, `egress_hosts?`, `egress_unrestricted?`, `secrets?`, `env?`, `ttl_ms?`, `idle_timeout_ms?`, `limits?` | Returns the sandbox record. No network unless `egress_hosts` is set (or `egress_unrestricted`, if the operator enabled it; it cannot be combined with secrets). An unpulled image fails with `image_not_found`; call `image_pull` first. |
| `sandbox_list` | none | Sandboxes owned by this session's owner. |
| `sandbox_exec` | `sandbox_id`, `command` (argv array), `cwd?`, `env?`, `timeout_ms?` | Returns `exit_code`, `stdout`, `stderr` (as text), `duration_ms`, `timed_out`. |
| `fs_read` | `sandbox_id`, `path` | UTF-8, lossy for binary. Needs a sandbox created with `workspace_path`. |
| `fs_write` | `sandbox_id`, `path`, `content` | Replaces the file. Max 512 KiB. Needs a sandbox created with `workspace_path`. |
| `fs_list` | `sandbox_id`, `path?` | Defaults to `.`. Needs a sandbox created with `workspace_path`. |
| `sandbox_diff` | `sandbox_id` | Changes versus the host workspace. |
| `sandbox_export` | `sandbox_id`, `out_dir` | `out_dir` must be a new subdirectory of the workspace root. |
| `sandbox_stop` | `sandbox_id` | Keeps state. |
| `sandbox_start` | `sandbox_id` | Start a stopped sandbox again from its preserved disk and workspace (fresh TTL window). Not available for sandboxes created with secrets. |
| `sandbox_extend` | `sandbox_id`, `ttl_ms?`, `idle_timeout_ms?` (`null` disables idle reaping), `touch?` | Extend the lease or send a heartbeat; at least one field. |
| `sandbox_destroy` | `sandbox_id`, `force?` | Permanent. |
| `snapshot_create` | `sandbox_id`, `id?`, `include_memory?` | `include_memory` needs the Firecracker backend. |
| `snapshot_list` | none | |
| `snapshot_fork` | `snapshot_id`, `id?`, `require_memory?`, `ttl_ms?`, `idle_timeout_ms?`, `limits?`, `egress_hosts?`, `egress_unrestricted?`, `env?`, `secrets?` | New sandbox from a snapshot; same networking rules as `sandbox_create`. |
| `snapshot_delete` | `snapshot_id` | Disk snapshots delete freely (forks keep working); a snapshot with memory state is refused while a live fork uses it. |

Unknown arguments are rejected (including `owner_id`). `command` is an argv array, not a shell string; use `["/bin/sh", "-c", "..."]` when you need shell features.

## Typical call sequence

```text
sandbox_create   {"workspace_path": "my-project", "egress_hosts": ["registry.npmjs.org"]}
sandbox_exec     {"sandbox_id": "<id>", "command": ["/bin/sh","-c","cd /workspace && npm ci && npm test"], "timeout_ms": 300000}
sandbox_diff     {"sandbox_id": "<id>"}
sandbox_export   {"sandbox_id": "<id>", "out_dir": "my-project-agent-result"}
sandbox_destroy  {"sandbox_id": "<id>", "force": true}
```

`workspace_path` is relative to the server's workspace root (absolute paths must be inside it).
