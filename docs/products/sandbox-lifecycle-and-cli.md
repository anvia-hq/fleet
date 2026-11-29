# Sandbox Lifecycle and CLI Specification

## Domain Entities

- **Workspace:** Shared host root (project directory + data directory `$FLEET_HOME`) holding cached OCI images, immutable snapshots, policies, and SQLite metadata.
- **Owner (`owner_id`):** User or agent identity owning a sandbox or snapshot. Used for visibility filtering and safe scoping of `prune` / `reap` actions so concurrent users never disrupt each other.
- **Sandbox:** An isolated microVM instance with a CoW rootfs/workspace branch, resource limits, network/secret policy, TTL, and idle timeout.
- **Snapshot:** An immutable, content-addressed checkpoint (`parent_id`, `disk_ref`, `workspace_ref`, optional `memory_ref`, `backend_abi`) from which new sandboxes can be forked rapidly.

## Sandbox Lifecycle State Machine

```text
Creating -> Starting -> Running <-> Snapshotting
               |           |
               v           v
            Failed      Stopping -> Stopped -> Destroyed
```

Invariants:
- Every transition is validated by `fleet-core` and persisted atomically in SQLite.
- A sandbox in `Running` has an active `fleet-shim` PID and Unix control socket.
- If a shim PID disappears unexpectedly, the reconciler transitions the sandbox to `Failed` (or `Stopped` if clean exit metadata exists) and releases leaked resources.
- Every ephemeral sandbox has a default `ttl` and `idle_timeout`; expired sandboxes are automatically eligible for reaping.

## Workspace Interaction Flow for Coding Agents

1. **Create / Fork:** Agent spawns a sandbox from an OCI image or an existing workspace snapshot (`fleet create` / `fleet fork <snapshot>`). The sandbox receives an isolated CoW copy of the workspace—never mutating the host repo directly unless explicitly opted in.
2. **Operate:** Agent runs commands (`fleet exec`), transfers or inspects files (`fleet cp` / `fleet fs`), or attaches interactively (`fleet shell`).
3. **Checkpoint:** Before risky refactors or parallel branches, the agent takes an instant snapshot (`fleet snapshot create <sandbox>`) and can fan out multiple forks from that checkpoint.
4. **Inspect & Export:** Host operator or agent reviews changes (`fleet diff <sandbox>`) and exports a patch or copies approved files back (`fleet export <sandbox>`).
5. **Teardown:** Agent destroys the sandbox (`fleet rm <sandbox>`), or the reaper cleans it up once its TTL/idle timer expires.

## CLI-First Surface (`fleet-cli`)

Every command supports `--json` (and NDJSON for streaming commands like `exec`) so coding agents can invoke the CLI reliably without scraping human-formatted text.

```text
fleet create   --image <oci> | --from <snapshot> [--workspace <path>] [--owner <id>]
                [--cpu <n>] [--mem <mb>] [--ttl <dur>] [--net <policy>] [--secret <name>]
fleet exec     <sandbox> [--cwd <dir>] [--env K=V] [--timeout <dur>] [--json] -- <cmd...>
fleet shell    <sandbox>
fleet cp       <src> <dst>
fleet diff     <sandbox>
fleet export   <sandbox> [--patch | --out <path>]
fleet snapshot create <sandbox> [--name <tag>]
fleet snapshot list | rm <snapshot>
fleet fork     <snapshot> [--owner <id>] [--ttl <dur>]
fleet ls       [--owner <id>] [--all] [--json]
fleet stop     <sandbox>
fleet rm       <sandbox> [--force]
fleet reap     [--owner <id>] [--dry-run]
```

## Future HTTP API Mapping (`fleet-server`)

When `fleet-server` is enabled over Axum, every endpoint delegates directly to `FleetEngine` without introducing parallel business logic:
- `POST /v1/sandboxes` → `engine.create(...)`
- `POST /v1/sandboxes/{id}/exec` (SSE / NDJSON stream) → `engine.exec_stream(...)`
- `GET /v1/sandboxes/{id}/diff` → `engine.diff(...)`
- `POST /v1/sandboxes/{id}/snapshots` → `engine.snapshot(...)`
- `POST /v1/snapshots/{id}/fork` → `engine.fork(...)`
- `DELETE /v1/sandboxes/{id}` → `engine.destroy(...)`
