# 0012: Append-only activity event log

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0005: SQLite WAL state and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0010: Sandbox provider lifecycle primitives](./0010-sandbox-provider-lifecycle-primitives.md), [0011: `fleet top` read-only terminal monitor](./0011-fleet-top-read-only-tui-monitor.md)

## Context

Sandbox state is a single current row. When a sandbox is stopped, failed, or reaped, nothing records when or why, and the reaper's decisions are invisible after the fact. Operators asking "why did my sandbox disappear?" have only `tracing` output from whichever short-lived process happened to run the reconcile pass. Because the CLI, `fleet-server`, and `fleet-mcp` are separate processes sharing one `state.db`, history has to live in that database to be seen from any of them.

## Decision

1. Add an append-only `events` table (schema v4, forward-only migration): `id INTEGER PRIMARY KEY AUTOINCREMENT`, `at_ms`, `owner_id`, `kind`, `subject` (sandbox or snapshot id), `message`. Index on `(owner_id, id)`.
2. Add `fleet-core::events` (`EventKind`, `NewEvent`, `SandboxEvent`) and an `EventLog` port. `FleetEngine` holds an `Arc<dyn EventLog>`; the SQLite and in-memory stores both implement it. No new I/O enters `fleet-core`.
3. Event kinds: `sandbox_created` (includes forks, with their source snapshot), `sandbox_started`, `sandbox_stopped`, `lease_updated`, `sandbox_reaped` (reason: `ttl expired` or `idle for Ns`), `sandbox_failed` (create/start/stop failures other than a missing image, dead VM, stuck transition), `sandbox_destroyed`, `snapshot_created`, `snapshot_deleted`.
4. **Best-effort recording.** A failing log write only logs a warning; it never fails or rolls back the operation it describes.
5. **No noise.** A heartbeat-only lease update (`touch`) and a stop of an already-stopped sandbox write nothing. The reaper uses an internal stop that does not log `sandbox_stopped`, and logs `sandbox_reaped` only when its own stop actually changed the state, so one stop is never described twice.
6. **No secrets in events.** Messages hold identifiers, lifecycle verbs, and short reasons; they never include environment values, secret names or values, egress rules, or file contents. Failure messages carry only a coarse, path-free class (`network setup failed`, `storage error`, `VM driver error`, ...). Full error text can embed host paths or shim-supplied strings and events are durable and visible to other owners, so the detail goes to `tracing` only. A create that fails with `image not found` logs nothing, since its record is removed and the caller fixes it by pulling. Messages are collapsed to a single plain line (control characters become spaces) and capped at 240 characters so an event cannot repaint a terminal.
7. **Bounded storage.** Each insert prunes to the most recent 5,000 events in the same transaction. The in-memory store keeps the same bound.
8. **Owner scoping** matches the rest of the engine: `list_events(owner, after_id, limit)` filters by owner when given. Events are read through `FleetEngine::list_events` (most recent `limit`, oldest first, optional `after_id` cursor), surfaced as `fleet events [--all] [--owner O] [--limit N] [--json]` and as the Events tab of `fleet top`.
9. Unknown `kind` values (rows written by a newer fleet) are skipped on read rather than failing the listing.

## Alternatives Considered

- **Log files written by each process:** Simple, but scattered across short-lived CLI processes and unbounded without a rotation story.
- **Event sourcing (derive state from events):** Far larger change to ADR 0005's model for no current need; events here are informational history, not the source of truth.
- **Record only in the reaper:** Cheaper, but loses the lifecycle context (who stopped it, when it was extended) that explains a reap.
- **HTTP and MCP endpoints now:** Deferred; the data is available through `FleetEngine::list_events` so adding them later is a thin transport change.

## Consequences

- `state.db` moves to schema v4; older fleet binaries open a v4 database without error but ignore the table.
- The log is operator history, not an audit trail: it is bounded, best-effort, and not tamper-evident.
- Guest console and process output are not covered; those need a separate decision about capture, rotation, and secret exposure.
