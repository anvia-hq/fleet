# AGENTS.md

Guidance for coding agents and contributors working in `fleet`.

## Project Overview

`fleet` (`fleet`) is a fast, hardware-isolated microVM sandbox runtime built in Rust for **local and cloud coding agents** on **macOS (Apple Silicon) and Linux**.

- **Operating model:** Single workspace, multiple users, multiple concurrent ephemeral sandboxes on one host (no multi-tenant cluster orchestration).
- **Interface priority:** **CLI-first** (`fleet-cli` with `--json` / NDJSON output) over an embeddable `fleet-engine` library; **HTTP/streaming API** (`fleet-server` via Axum) layered over the same engine later.
- **Core priorities:** Sub-100ms cold boot, as-fast-as-possible copy-on-write snapshots & workspace forks, and zero-leak secret/egress mediation.

> **Current repo state:** The repository starts from a minimal single-crate Rust 2024 + Axum + Nix scaffold (`Cargo.toml`, `src/`, `flake.nix`). When beginning Phase 1 implementation, migrate cleanly into the Cargo workspace defined in [ADR 0001](./docs/decision/0001-layered-cargo-workspace-architecture.md).

---

## Documentation Map (Read Before Designing or Implementing)

Always consult the relevant docs before making changes:

- **Product Specs — [`docs/products/`](./docs/products/README.md)**
  - [Vision, scope, non-goals, and phased roadmap](./docs/products/vision-and-scope.md)
  - [Sandbox lifecycle, CoW workspace model, and CLI/API contract](./docs/products/sandbox-lifecycle-and-cli.md)
- **Architecture Decisions (ADRs) — [`docs/decision/`](./docs/decision/README.md)**
  - [0001: Layered Cargo workspace architecture](./docs/decision/0001-layered-cargo-workspace-architecture.md)
  - [0002: Per-VM shim process and `libkrun` default VMM](./docs/decision/0002-per-vm-shim-and-libkrun-default-vmm.md)
  - [0003: Versioned `virtio-vsock` control plane & `fleet-agent` PID 1](./docs/decision/0003-vsock-versioned-guest-control-plane.md)
  - [0004: CoW disk snapshots, workspace forks, and tiered fast restore](./docs/decision/0004-cow-disk-snapshots-and-tiered-restore.md)
  - [0005: SQLite WAL metadata store and crash-recovery reconciler](./docs/decision/0005-sqlite-wal-state-and-reconciler.md)
  - [0006: Host-mediated egress proxy and placeholder-based secret injection](./docs/decision/0006-host-mediated-egress-and-secret-injection.md)
  - [0008: MCP stdio server as a thin adapter over the in-process `fleet-server` router](./docs/decision/0008-mcp-stdio-server-over-in-process-router.md)
  - [0009: Opt-in unrestricted egress, long-lived tunnels, and operator internal allowlist](./docs/decision/0009-opt-in-egress-modes-and-operator-internal-allowlist.md)
  - [0010: Restartable sandboxes, lease updates, independent snapshots, and fail-closed images](./docs/decision/0010-sandbox-provider-lifecycle-primitives.md)
  - [0011: `fleet top` read-only terminal monitor](./docs/decision/0011-fleet-top-read-only-tui-monitor.md)
  - [0012: Append-only activity event log](./docs/decision/0012-activity-event-log.md)
  - [0013: Versioned compare-and-swap for sandbox row writes](./docs/decision/0013-versioned-compare-and-swap-for-sandbox-rows.md)
  - [0014: Shim self-registration and exclusive lock in the sandbox directory](./docs/decision/0014-shim-self-registration-and-sandbox-directory-lock.md)
- **Engineering Rules — [`docs/rules/`](./docs/rules/README.md)**
  - [Architecture boundaries & crate DAG](./docs/rules/architecture-boundaries.md)
  - [Rust 2024, error handling, testing & Nix standards](./docs/rules/rust-and-quality.md)
  - [Security & isolation invariants](./docs/rules/security-and-isolation.md)

---

## Target Workspace Architecture

```text
crates/
├── fleet-proto/    # Versioned vsock RPC protocol + shared DTOs (host & guest)
├── fleet-core/     # Pure domain models, lifecycle state machine, policies, driver traits (NO I/O)
├── fleet-storage/  # OCI puller, content-addressed store, APFS/Linux CoW snapshots & workspace forks
├── fleet-net/      # Host userspace egress proxy, DNS filter, SSRF guard, secret placeholder injection
├── fleet-vmm/      # Pluggable VmDriver backends (`libkrun`, `mock`, future `firecracker`/`vz`)
├── fleet-engine/   # Orchestrator wiring core + drivers + SQLite WAL metadata + reconciler/reaper
└── fleet-agent/    # Static musl Linux binary running as PID 1 inside guest microVMs

bins/
├── fleet-shim/     # Per-VM supervisor process spawned by fleet-engine
├── fleet-cli/      # Thin CLI adapter over fleet-engine (built first)
├── fleet-server/   # Thin Axum HTTP/SSE/WS adapter over fleet-engine (built later)
└── fleet-mcp/      # Thin MCP stdio adapter reusing the fleet-server router in-process

skills/fleet-sandbox/  # Agent skill + references for using fleet (keep in sync with CLI/MCP changes)
```

---

## Non-Negotiable Invariants

1. **Strict layer separation:** `fleet-core` must have zero I/O, zero FFI, and zero hypervisor/OS leakage. `fleet-cli`, `fleet-server`, and `fleet-mcp` must remain thin transport shells over `fleet-engine`.
2. **Per-VM shim isolation:** Never boot `libkrun` or another VMM directly inside `fleet-cli` or `fleet-server`; always spawn `fleet-shim`.
3. **Control plane over `virtio-vsock`:** Host ↔ guest RPC runs exclusively over versioned `vsock` streams (`fleet-proto`), never SSH or guest TCP.
4. **CoW workspace isolation & fast snapshots:** Concurrent sandboxes must get CoW workspace forks (`clonefile` on macOS APFS, `overlayfs`/reflink on Linux), never shared RW host mounts by default. Keep `Snapshot` capability-aware (`disk` + optional `memory`).
5. **Secrets never enter the VM:** Pass opaque placeholders to the guest and substitute real credentials strictly at the host proxy (`fleet-net`) for allowlisted destination hosts. Block loopback/RFC1918/metadata IPs after DNS resolution at connect time.
6. **`unsafe_code = "forbid"` by default:** Keep `unsafe_code = "forbid"` across the workspace; allow audited `unsafe` blocks only in narrow FFI/syscall adapter modules with `// SAFETY:` comments.
7. **No `.unwrap()` in non-test code:** Propagate typed errors cleanly.
8. **ADR discipline:** Before changing architecture, storage formats, protocols, VMM choices, or security boundaries, inspect `docs/decision/` and record a new numbered ADR (`NNNN-slug.md`), updating `docs/decision/README.md` and bidirectional links if superseding a prior ADR.

---

## Development & Verification Commands

Use Nix (`nix develop`) when available for a pinned toolchain, or your local Rust 2024 toolchain:

```sh
# Format check (must pass)
cargo fmt --all -- --check

# Lint check (zero warnings)
cargo clippy --all-targets -- -D warnings

# Run unit & mock-driver tests (runs anywhere without KVM/HVF)
cargo test
```

When modifying native dependencies, guest kernel/agent cross-compilation targets, or binary packaging, update `flake.nix` alongside Cargo files and verify with `nix build` where supported.
