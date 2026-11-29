# Architecture Boundaries

These rules enforce the layered architecture defined in [ADR 0001](../decision/0001-layered-cargo-workspace-architecture.md) so the codebase stays maintainable as backends and interfaces grow.

## Crate Dependency DAG

Dependencies MUST flow strictly downward—no upward or cyclic references:

```text
bins:    fleet-cli   fleet-server   fleet-shim
              \            /               |
engine:        fleet-engine          fleet-vmm
              /    |     |    \            |
drivers:  storage  net  vmm  (sqlite)      |
              \    |     |    /            |
core:             fleet-core              |
                       |                   |
proto:            fleet-proto  <---- fleet-agent (guest PID 1)
```

### Mandatory Layer Rules

1. **`fleet-core` is pure domain logic.**
   - NO filesystem I/O, NO network I/O, NO SQLite, NO child-process spawning, NO hypervisor FFI.
   - Owns domain types, resource/egress policy models, sandbox lifecycle state transitions, and async trait ports (`VmDriver`, `StorageDriver`, `NetworkDriver`, `SecretProvider`).
2. **`fleet-proto` is the single wire contract.**
   - All host ↔ guest `vsock` messages and shared API DTOs live here.
   - Keep dependencies minimal so `fleet-agent` stays tiny and fast to cross-compile to static `musl`.
   - Every protocol change must preserve explicit version negotiation; never silently break wire compatibility with existing snapshots.
3. **Hypervisor & OS details stay behind driver traits.**
   - `libkrun`, Firecracker, macOS `clonefile`, and Linux `overlayfs`/`FICLONE` details MUST NOT leak into `fleet-core`, `fleet-engine`, `fleet-cli`, or `fleet-server`.
   - Never boot a microVM directly inside `fleet-cli` or `fleet-server`; always launch via `fleet-shim` ([ADR 0002](../decision/0002-per-vm-shim-and-libkrun-default-vmm.md)).
4. **Thin transport binaries (`fleet-cli`, `fleet-server`).**
   - Binaries only parse arguments/HTTP requests, call `FleetEngine`, and format output (human, `--json`, NDJSON, SSE/WS).
   - Never duplicate lifecycle transitions, validation, or cleanup logic in CLI or HTTP handlers.
5. **Isolate `unsafe` strictly.**
   - Workspace default lint is `unsafe_code = "forbid"`.
   - Only dedicated low-level adapter modules inside `fleet-vmm` (FFI to `libkrun`/hypervisor) or narrow OS syscall wrappers in `fleet-storage` (e.g. `clonefile`/`ioctl`) may explicitly opt in with `#[allow(unsafe_code)]`, accompanied by a `// SAFETY:` invariant comment on every `unsafe` block.
6. **Record architectural changes as ADRs.**
   - Any change to crate boundaries, hypervisor choice, storage layout, protocol framing, or security model must be preceded or accompanied by an ADR in `docs/decision/`.
