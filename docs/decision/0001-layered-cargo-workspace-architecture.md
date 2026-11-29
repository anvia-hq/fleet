# 0001: Layered Cargo workspace architecture (CLI-first, API-later)

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0002: Per-VM shim and libkrun default VMM](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0003: Versioned vsock guest control plane](./0003-vsock-versioned-guest-control-plane.md)

## Context

`fleet` aims to provide a long-term, maintainable microVM sandbox runtime for local and cloud coding agents on macOS and Linux. It starts as a CLI-first tool and will later expose an HTTP/streaming API (building on the repository's existing Axum setup) without duplicating orchestration logic.

Historically, sandbox runtimes degrade when hypervisor FFI, OS-specific storage syscalls, guest IPC, and CLI/HTTP handlers are mixed into a single crate. Additionally, the repository enforces `unsafe_code = "forbid"` by default, which is valuable for memory safety across control-plane code but incompatible with C FFI inside virtualization drivers.

## Decision

Organize the repository as a layered Cargo workspace with a strict acyclic dependency graph:

```text
crates/
├── fleet-proto/    # Versioned wire protocol (vsock RPC + shared DTOs)
├── fleet-core/     # Pure domain types, lifecycle state machine, policies, driver traits (no I/O)
├── fleet-storage/  # OCI puller, content store, CoW snapshots & workspace forks
├── fleet-net/      # Userspace egress proxy, DNS filter, SSRF guard, secret injection
├── fleet-vmm/      # VmDriver implementations (libkrun, mock, future firecracker/vz)
├── fleet-engine/   # Orchestrator wiring core + drivers + SQLite state + reconciler
└── fleet-agent/    # Static Linux musl PID 1 guest agent

bins/
├── fleet-shim/     # Per-VM supervisor binary spawned by fleet-engine
├── fleet-cli/      # Thin CLI over fleet-engine (primary interface for v1)
└── fleet-server/   # Thin Axum HTTP/SSE/WS API over fleet-engine (added after CLI)
```

Key architectural rules:
- `fleet-core` contains zero I/O, zero FFI, and defines trait ports (`VmDriver`, `StorageDriver`, `NetworkDriver`, `SecretProvider`).
- Both `fleet-cli` and `fleet-server` are thin transport adapters over `fleet-engine`.
- `unsafe_code = "forbid"` remains enforced across the workspace; only narrow FFI adapters inside `fleet-vmm` (and OS syscall wrappers in `fleet-storage` where unavoidable) may explicitly allow audited `unsafe` blocks.

## Alternatives Considered

- **Single crate monolith:** Faster initial setup, but allows hypervisor/OS details to leak into business logic, slows incremental compilation, and makes enforcing `unsafe_code = "forbid"` harder.
- **Daemon-only client/server split from day one:** Adds daemon lifecycle management, auth/socket setup, and packaging friction before the core sandbox engine is proven. Keeping `fleet-engine` embeddable lets CLI work immediately and server wrap it cleanly later.
- **15+ micro-crates:** Adds excessive Cargo boilerplate and cross-crate refactoring friction for a focused team. Seven library crates plus three thin binaries hit the right balance.

## Consequences

- **Positive:** Compile-time enforcement of layer boundaries; 90%+ of orchestration logic is unit-testable with `fleet-vmm` mock drivers; zero business-logic duplication when adding the HTTP API or MCP server later.
- **Negative / Trade-offs:** Requires disciplined trait design up front and migrating the initial single-package `Cargo.toml` into a Cargo workspace when Phase 1 implementation begins.
