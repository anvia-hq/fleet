# fleet

Fast, hardware-isolated microVM sandbox runtime built in Rust for local and cloud coding agents on macOS (Apple Silicon) and Linux.

## Workspace Layout

```text
crates/
├── fleet-proto/    # Versioned vsock/shim RPC protocol + validated IDs
├── fleet-core/     # Pure domain models, lifecycle state machine, policies, driver traits (no I/O)
├── fleet-storage/  # OCI Registry v2 puller, content-addressed store, APFS/Linux CoW forks & diff/export
├── fleet-vmm/      # Pluggable VmDriver impls (mock, shim client, optional `libkrun` FFI)
├── fleet-agent/    # Guest PID 1 agent serving fleet-proto RPC
└── fleet-engine/   # Orchestration engine, SQLite WAL state store, and crash/TTL reconciler

bins/
├── fleet-shim/     # Per-VM isolated supervisor process
└── fleet-cli/      # Thin CLI (`fleet`) over fleet-engine (`--json` ready)
```

See [AGENTS.md](./AGENTS.md), [docs/products/](./docs/products/README.md), [docs/decision/](./docs/decision/README.md), and [docs/rules/](./docs/rules/README.md) for the full architecture and phased roadmap.

## Quick Start

```sh
# Enter reproducible dev shell (optional)
nix develop

# Build workspace binaries (fleet, fleet-shim, fleet-agent)
cargo build --workspace

# Inspect active driver capabilities and data directory
cargo run -p fleet-cli -- info --json

# Pull an OCI image into the local content-addressed cache
cargo run -p fleet-cli -- image pull alpine:3.20 --json

# Stateful multi-command workflow (persisted in SQLite WAL)
cargo run -p fleet-cli -- create --id demo --workspace-dir . --json
cargo run -p fleet-cli -- ls --json
cargo run -p fleet-cli -- exec demo -- echo hello fleet
cargo run -p fleet-cli -- diff demo --json
cargo run -p fleet-cli -- stop demo --json
cargo run -p fleet-cli -- rm demo --json

# Reconcile dead shims and reap expired sandboxes
cargo run -p fleet-cli -- reap --json

# Single-shot ephemeral run (create -> exec -> destroy)
cargo run -p fleet-cli -- --driver mock run --json -- echo hello fleet
```

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
