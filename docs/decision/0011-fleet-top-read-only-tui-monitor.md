# 0011: `fleet top` read-only terminal monitor

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0001: Layered Cargo workspace architecture](./0001-layered-cargo-workspace-architecture.md), [0002: Per-VM shim process](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0005: SQLite WAL state and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0010: Sandbox provider lifecycle primitives](./0010-sandbox-provider-lifecycle-primitives.md)

## Context

Operators running several sandboxes have only `fleet ls`, which prints a single static line per sandbox with no resource use or lease information. They want a `lazydocker`/`btop`-style live view. A dashboard is a new transport-adjacent surface and adds a TUI dependency, so it needs an explicit boundary: it must not become a second control plane or weaken the thin-adapter rule.

## Decision

1. Add a `fleet top` subcommand to the existing `fleet` binary (`bins/fleet-cli/src/top/`). No new binary, crate, or release asset is introduced, so the installer and release pipeline are unchanged.
2. **Read-only with respect to sandboxes.** The dashboard has no start, stop, kill, destroy, extend, or reap actions and no key that mutates state. It uses only `FleetEngine::list_overview`, `list_snapshots`, `list_events` (ADR 0012), and host process sampling. It never calls `reconcile`, so merely watching cannot reap a sandbox or count as activity. Mutation stays in the existing CLI/HTTP/MCP commands. Opening the store is shared with every other command, so the first `fleet top` after an upgrade can create the data directory and apply a pending schema migration (and fails on a read-only data directory); it never changes sandbox rows.
3. Add `FleetEngine::list_overview`, returning each `SandboxRecord` with the non-secret `ResourceLimits` persisted by ADR 0010. Secrets, environment values, and egress rules are not exposed to the dashboard.
4. **Resource metrics are host-side.** Each VM runs in or under its `fleet-shim` process, so the shim's process tree (summed resident memory, CPU time deltas) is the VM's cost to the host. Sampling shells out to `ps -A -o pid=,ppid=,rss=,time=`, which works on macOS and Linux without `unsafe` or platform FFI. CPU% is computed from cumulative CPU-time deltas between samples, not from `ps %cpu`, whose meaning differs between platforms. Counter resets yield "no data" rather than a wrong number. Because `top` does not reconcile, a crashed shim's recorded PID can be reused by an unrelated process, so a PID is only sampled while its executable is still `fleet-shim`.
5. **No guest-internal metrics in v1.** Memory/CPU used *inside* the guest would need a new `fleet-agent` RPC and a `fleet-proto` version bump, and would make polling wake guest processes. The dashboard shows host RSS against the configured memory limit instead, and labels it as host memory.
6. Scope is the local store, like the rest of the CLI: it reads the same `state.db` as `fleet ls`. Watching a remote `fleet-server` is out of scope.
7. A failed `ps` degrades to blank CPU/memory columns plus a footer warning; a failed store read keeps the last good frame and shows the error. The terminal is restored on every exit path, including panics (ratatui's hook). Non-interactive stdin/stdout is rejected with a pointer to `fleet ls --json`.
8. UI dependencies: `ratatui` with its `crossterm` backend only. Raw mode and alternate screen are handled by crossterm, so `fleet-cli` keeps `unsafe_code = "deny"` with the existing single exception in `terminal.rs`.

## Alternatives Considered

- **Separate `fleet-tui` binary:** Isolates TUI dependencies from the CLI, but adds a release asset and installer change for a feature that shares the same engine wiring.
- **Poll `fleet-server` over HTTP:** Would allow remote monitoring, but needs a running server, a URL, and a token, and the server has no resource metrics either.
- **Guest-side metrics via `fleet-agent`:** Accurate in-guest numbers, but a protocol change and guest wakeups on every poll; deferred.
- **Interactive controls (stop/destroy from the TUI):** Convenient, but turns a monitor into a control surface that bypasses the explicit, auditable CLI commands.

## Consequences

- `fleet-cli` gains `ratatui`/`crossterm` and the tokio `process` and `time` features.
- CPU/memory numbers are host-side approximations: for libkrun they track the whole VM including VMM overhead; they are not what a process inside the guest would report.
- Adding in-guest metrics later is a separate ADR that touches `fleet-proto`.
