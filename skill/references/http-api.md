# HTTP API (`fleet-server`)

Start the server (loopback by default):

```sh
FLEET_API_TOKEN="<token>" fleet-server --bind 127.0.0.1:7777 --workspace-root /path/to/projects --allow-secret-env OPENAI_API_KEY
```

Interactive docs: `GET /docs`. Machine-readable spec: `GET /openapi.json`. Both are enabled on loopback and disabled on other binds unless you pass `--enable-docs`. Prefer the OpenAPI spec over this page for exact schemas.

## Conventions

- Prefix: `/v1`. JSON request and response bodies. Request bodies are limited to 2 MiB.
- Auth: `Authorization: Bearer <token>` when a token is configured. A token is mandatory for non-loopback binds.
- Owner: send `X-Fleet-Owner: <id>` on every call. Owner-scoped routes return an error without it, and one owner cannot see another's sandboxes or snapshots.
- Errors: `{"code": "bad_request" | "unauthorized" | "forbidden" | "payload_too_large" | ..., "error": "message"}` with a matching HTTP status.

## Routes

| Method and path | Purpose |
| --- | --- |
| `POST /v1/images/pull` | `{reference}` |
| `POST /v1/sandboxes` | Create. Body fields mirror the MCP `sandbox_create` arguments, with `egress` as `{"mode":"allowlist","hosts":[...]}` or `{"mode":"disabled"}`. |
| `GET /v1/sandboxes` | List (`?all=true` for every owner). |
| `GET /v1/sandboxes/{id}` | Inspect. |
| `POST /v1/sandboxes/{id}/exec` | `{command, cwd?, env?, timeout_ms?}` returns the full outcome. |
| `POST /v1/sandboxes/{id}/exec/stream` | Same body; Server-Sent Events: `chunk` events, then `done` or `error`. |
| `GET /v1/sandboxes/{id}/pty` | WebSocket interactive terminal. |
| `POST /v1/sandboxes/{id}/fs/read` / `fs/write`, `GET .../fs/list?path=` | File access. Writes max 512 KiB. |
| `GET /v1/sandboxes/{id}/diff`, `POST .../export` | Review and export. |
| `POST /v1/sandboxes/{id}/stop`, `DELETE /v1/sandboxes/{id}?force=` | Stop; destroy. |
| `POST /v1/sandboxes/{id}/snapshots` | `{id?, include_memory?}` |
| `GET /v1/snapshots`, `GET`/`DELETE /v1/snapshots/{id}` | Manage snapshots. |
| `POST /v1/snapshots/{id}/fork` | `{id?, require_memory?, ttl_ms?, idle_timeout_ms?, limits?}` |
| `POST /v1/reconcile` | Reap expired and recover stuck sandboxes. |
| `GET /healthz` | Version, driver, capabilities (no auth). |

If a stream consumer falls behind, the server aborts the stream with a `stream_overflow` error event; read promptly or use the non-streaming `exec`.
