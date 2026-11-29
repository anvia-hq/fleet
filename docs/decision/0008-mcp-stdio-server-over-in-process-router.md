# 0008: MCP stdio server as a thin adapter over the in-process `fleet-server` router

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0001: Layered Cargo workspace architecture](./0001-layered-cargo-workspace-architecture.md), [0005: SQLite WAL state and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0006: Host-mediated egress and secret injection](./0006-host-mediated-egress-and-secret-injection.md)

## Context

The roadmap lists an optional MCP server so coding agents can drive sandboxes through tools instead of shelling out to the CLI. The caller of an MCP tool is a language model, so every argument is untrusted input.

`fleet-server` already enforces the policy that matters for untrusted callers: host path containment inside `--workspace-root`, the `--allow-secret-env` allowlist, rejection of reserved proxy/CA env vars, explicit read-write mount gating, and owner scoping. Re-implementing those checks in a second transport would duplicate security logic and let the two drift, which violates the thin-transport rule in ADR 0001.

## Decision

1. Add a `bins/fleet-mcp` binary speaking MCP over **stdio** (newline-delimited JSON-RPC 2.0). Stdout carries only protocol messages; logs go to stderr.
2. `fleet-mcp` embeds the engine and the existing `fleet-server` router and **dispatches each tool call as an in-process HTTP request** (`tower::ServiceExt::oneshot`). No socket is opened and no daemon is required. Validation and policy remain in `fleet-server` only.
3. Move engine/driver bootstrap, startup reconciliation, and the reaper from `fleet-server/src/main.rs` into a shared `fleet_server::bootstrap` module used by both binaries. This adds a `fleet-mcp → fleet-server` library edge to the dependency DAG.
4. The adapter adds only argument shaping that the router cannot do itself:
   - **Owner is fixed per session** (`--owner`, default sanitized `$USER`) and injected as `X-Fleet-Owner`. Tools do not accept `owner_id`; unknown arguments are rejected.
   - IDs are validated with `fleet-proto` types before being placed into a URL path.
   - Listing is always owner-scoped (`all` is never exposed).
   - Secrets are referenced by env var name only and must be operator-allowlisted with `--allow-secret-env` (default none).
5. Implement the small JSON-RPC subset directly (`initialize`, `ping`, `tools/list`, `tools/call`; notifications ignored; batches rejected) rather than adding an MCP SDK dependency. Negotiate protocol versions `2025-06-18`, `2025-03-26`, and `2024-11-05`. Requests are handled concurrently (capped at 32 in flight, reading pauses when saturated) with a single serialized writer and bounded reply buffer; lines over 2 MiB or not valid UTF-8 get a JSON-RPC error without ending the session.
6. Expose one tool per lifecycle operation: `image_pull`, `sandbox_create`, `sandbox_list`, `sandbox_exec`, `fs_read`, `fs_write`, `fs_list`, `sandbox_diff`, `sandbox_export`, `sandbox_stop`, `sandbox_destroy`, `snapshot_create`, `snapshot_list`, `snapshot_fork`, `snapshot_delete`. Tool failures are returned as results with `isError: true`; only protocol problems use JSON-RPC errors.

## Alternatives Considered

- **Re-implement validation in `fleet-mcp` against `FleetEngine` directly:** Avoids the router hop but duplicates path, secret, and env policy, which is exactly the drift risk ADR 0001 forbids.
- **Make `fleet-mcp` an HTTP client of a running `fleet-server`:** Zero duplication, but requires a long-running daemon and an auth token for a local stdio tool, contradicting the no-daemon operating model.
- **Adopt an MCP SDK crate:** Less protocol code to own, but adds a fast-moving dependency to a security-sensitive binary for a four-method protocol subset.
- **Streamable HTTP transport first:** Useful for remote agents, but `fleet-server` already serves that audience; stdio covers local agents with the smallest attack surface.
- **Expose raw exec streaming and PTY as tools:** Deferred; MCP tool results are request/response, so interactive PTY stays on the CLI and WebSocket API.

## Consequences

- **Positive:** One enforcement point for policy across HTTP and MCP; the MCP surface cannot be more permissive than the HTTP API. No new runtime dependencies. Works with any stdio MCP client.
- **Negative / Trade-offs:** Each call pays an in-process request/response encode/decode. `fleet-mcp` depends on `fleet-server`'s library crate, so changes to route behavior change MCP behavior. Exec output is returned in full (bounded at 8 MiB) rather than streamed. A future HTTP transport or SSE-style progress would need a follow-up ADR.
