# Vision and Scope

## Mission

`fleet` (`fleet`) is a fast, hardware-isolated microVM sandbox runtime designed for **local and cloud coding agents**. It combines VM-grade isolation with container ergonomics, instant copy-on-write snapshots/forks, and safe secret/egress mediation on **macOS and Linux**.

## Target Environment & Operating Model

- **Platforms:** macOS (Apple Silicon via HVF) and Linux (KVM). No root/sudo required for normal operation.
- **Topology:** Single workspace, multiple users, multiple concurrent ephemeral sandboxes on one host.
- **Primary Operators:** Autonomous coding agents (local or cloud-driven) and human developers supervising or debugging agent runs.
- **Delivery Order:** **CLI-first** (human-friendly and `--json` / NDJSON machine-friendly) built over an embeddable Rust engine (`fleet-engine`); **HTTP/streaming API** (`fleet-server`) layered on top of the same engine later.

## Core Product Capabilities

1. **Hardware-Isolated Ephemeral Sandboxes:** Sub-100ms cold-boot microVMs with strict CPU, memory, disk, and execution-time limits.
2. **Safe Concurrent Workspace Forking:** Multiple users and agents can work on the same workspace concurrently via copy-on-write branches without clobbering each other's files, with explicit `diff` and `export` back to the host workspace.
3. **As-Fast-As-Possible Snapshots & Forks:**
   - Instant CoW disk snapshots (`clonefile` on macOS APFS, `overlayfs`/reflink on Linux).
   - Warm VM pools for <20ms sandbox checkout on hot base snapshots.
   - Capability-ready model for future live memory + vCPU snapshots.
4. **Agent-First Execution Primitives:** Structured `exec` (streaming stdout/stderr, exit code, cwd, env, timeout), interactive PTY, file read/write/sync over `virtio-vsock`, and deterministic `--json` CLI output.
5. **Zero-Leak Security Defaults:** Automatic TTL/idle reaping, host-mediated egress allowlists with SSRF blocking, and placeholder-based secret injection so raw API keys never enter the VM.

## Explicit Non-Goals (v1)

- **Multi-tenant cloud orchestration / cluster scheduling** across untrusted organizations.
- **Always-on system daemon requirement** for basic CLI usage.
- **Windows host support** in v1 (keep traits portable, but only macOS and Linux are supported targets).
- **Full Docker Compose / container networking parity** (focus on isolated agent workspaces, not container mesh orchestration).

## Phased Roadmap

| Phase | Milestone | Outcome |
| --- | --- | --- |
| **Phase 1** | Workspace skeleton & minimal VM boot | Cargo workspace, `fleet-core` state machine & traits, `fleet-proto`, `fleet-agent` (PID 1 over vsock), `fleet-vmm` (`mock` + `libkrun`), `fleet-shim`, and minimal `fleet-cli` (`run` / `exec` / `destroy`). |
| **Phase 2** | OCI images, CoW storage & SQLite state | OCI image pull/cache, CoW workspace branching & `diff`, SQLite WAL metadata, user scoping, TTL/idle reaper. |
| **Phase 3** | Fast snapshots, forking & agent ergonomics | Instant CoW disk snapshots (`snapshot` / `fork`), detached sessions, file sync, PTY, `--json` / NDJSON streaming, warm VM pool. |
| **Phase 4** | Network policy & secret proxy | `fleet-net` host egress allowlists, DNS filtering, post-DNS SSRF blocking, placeholder-based TLS/HTTP secret injection. |
| **Phase 5** | HTTP API, MCP & live memory backends | Thin `fleet-server` (Axum HTTP/SSE/WS), optional MCP server, optional Firecracker (Linux) / Virtualization.framework (macOS) backends for live RAM snapshots. |
