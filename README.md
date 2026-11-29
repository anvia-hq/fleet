# fleet

Fast, hardware-isolated microVM sandbox runtime built in Rust for local and cloud coding agents on macOS (Apple Silicon) and Linux.

## Workspace Layout

```text
crates/
├── fleet-proto/    # Versioned vsock/shim RPC protocol + validated IDs
├── fleet-core/     # Pure domain models, lifecycle state machine, policies, driver traits (no I/O)
├── fleet-vmm/      # Pluggable VmDriver impls (mock, shim client, optional `libkrun` FFI)
├── fleet-agent/    # Guest PID 1 agent serving fleet-proto RPC
└── fleet-engine/   # Orchestration engine, state store seam, and crash/TTL reconciler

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

# Inspect active driver capabilities
cargo run -p fleet-cli -- info --json

# Run an ephemeral sandbox via the in-memory mock driver
cargo run -p fleet-cli -- run --json -- echo hello fleet

# Run an ephemeral sandbox via the isolated per-VM fleet-shim process
cargo run -p fleet-cli -- --driver shim run --json -- echo hello from shim
```

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --workspace
```
