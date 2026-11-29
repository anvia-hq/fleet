# 0003: Versioned `virtio-vsock` control plane with static `fleet-agent` PID 1

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0001: Layered Cargo workspace architecture](./0001-layered-cargo-workspace-architecture.md), [0006: Host-mediated egress and secret injection](./0006-host-mediated-egress-and-secret-injection.md)

## Context

Coding agents need low-latency command execution with streaming `stdout`/`stderr`, exit codes, timeouts, interactive PTY sessions, file read/write/sync, filesystem flush (`sync`) before snapshots, and graceful shutdown.

Control traffic must work reliably even in **air-gapped sandboxes** with no guest IP network configured, and boot time must stay under ~100ms without waiting for systemd, DHCP, or `sshd`.

## Decision

1. **Run a lightweight static Rust binary (`fleet-agent`) as PID 1 (init) inside the guest microVM.**
   - Built statically against `musl` for `aarch64-unknown-linux-musl` and `x86_64-unknown-linux-musl` (pinned and reproducibly built via Nix).
   - Mounts essential pseudo-filesystems (`/proc`, `/sys`, `/dev`, `/tmp`), reaps zombie child processes, and immediately begins serving control requests.
2. **Transport all host ↔ guest control operations over `virtio-vsock`.**
   - Use a multiplexed framed stream protocol defined in `fleet-proto` (explicit protocol version handshake on connect).
   - Core RPC operations: `Health/Ready`, `Exec` (streaming stdout/stderr + signals + timeout), `Pty` (interactive terminal + resize), `FsRead`/`FsWrite`/`FsStat`/`FsList`, `SyncFs` (pre-snapshot flush), and `Shutdown`.

## Alternatives Considered

- **SSH (`sshd`) over guest TCP networking:** Slow boot, requires guest networking and key provisioning, breaks air-gapped sandboxes, and adds complex shell escaping / multiplexing overhead.
- **HTTP server inside guest over TCP:** Still depends on guest IP networking setup and firewall rules, creating coupling between control plane and untrusted workload networking.
- **Unversioned ad-hoc JSON over serial console:** Serial consoles mix kernel logs with control frames, perform poorly under high-throughput file/build output, and break forward compatibility with existing snapshots.

## Consequences

- **Positive:** Sub-100ms guest readiness; works with networking completely disabled; clean binary separation between control traffic and untrusted network traffic; protocol versioning protects old snapshots across host upgrades.
- **Negative / Trade-offs:** Requires maintaining a cross-compilation toolchain (`musl` targets via Nix) and keeping `fleet-agent` lean with minimal dependencies.
