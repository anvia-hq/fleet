# fleet

Fast, hardware-isolated microVM sandbox runtime built in Rust for local and cloud coding agents on macOS (Apple Silicon) and Linux.

## Workspace Layout

```text
crates/
├── fleet-proto/    # Versioned vsock/shim RPC protocol + validated IDs + NDJSON exec events
├── fleet-core/     # Pure domain models, lifecycle state machine, policies, driver traits (no I/O)
├── fleet-storage/  # OCI Registry v2 puller, content-addressed store, APFS/Linux CoW forks & snapshots
├── fleet-net/      # Host egress allowlist proxy, connect-time SSRF guard & placeholder secret injection
├── fleet-vmm/      # Pluggable VmDriver impls (mock, streaming shim client, optional `libkrun` FFI)
├── fleet-agent/    # Guest PID 1 agent serving fleet-proto RPC (exec, fs, sync, shutdown)
└── fleet-engine/   # Orchestration engine, SQLite WAL sandbox/snapshot store, WarmPool & reconciler

bins/
├── fleet-shim/     # Per-VM isolated supervisor process
├── fleet-cli/      # Thin CLI (`fleet`) over fleet-engine (`--json` & `--ndjson` ready)
└── fleet-server/   # Thin Axum HTTP/SSE API server over fleet-engine with background reaper
```

See [AGENTS.md](./AGENTS.md), [docs/products/](./docs/products/README.md), [docs/decision/](./docs/decision/README.md), and [docs/rules/](./docs/rules/README.md) for the full architecture and phased roadmap.

## Quick Start

```sh
# Enter reproducible dev shell (optional)
nix develop

# Build workspace binaries (fleet, fleet-shim, fleet-server, fleet-agent)
cargo build --workspace

# Inspect active driver capabilities and data directory (read-only)
cargo run -p fleet-cli -- info --json

# Pull an OCI image into the local content-addressed cache
cargo run -p fleet-cli -- image pull alpine:3.20 --json

# Ephemeral run with host-mediated egress allowlist & zero-leak secret placeholder injection
OPENAI_API_KEY="sk-host-only" cargo run -p fleet-cli -- run \
  --allow-host api.openai.com \
  --secret OPENAI_API_KEY=api.openai.com \
  -- env

# Stateful workflow with CoW workspace fork, snapshots, forking, fs sync, and NDJSON streaming
cargo run -p fleet-cli -- create --id demo --workspace-dir . --json
cargo run -p fleet-cli -- fs write demo notes.txt --data "hello" --json
cargo run -p fleet-cli -- exec demo --ndjson -- echo hello fleet
cargo run -p fleet-cli -- snapshot create demo --id snap1 --json
cargo run -p fleet-cli -- fork snap1 --id demo-fork --json
cargo run -p fleet-cli -- diff demo --json
cargo run -p fleet-cli -- stop demo --json && cargo run -p fleet-cli -- rm demo --json
cargo run -p fleet-cli -- stop demo-fork --json && cargo run -p fleet-cli -- rm demo-fork --json
cargo run -p fleet-cli -- snapshot rm snap1 --json
# Start the HTTP/SSE API server (local-first; non-loopback binds require --api-token)
FLEET_API_TOKEN="dev-token" cargo run -p fleet-server -- \
  --bind 127.0.0.1:7777 \
  --workspace-root . \
  --allow-secret-env OPENAI_API_KEY
```

## Real Hardware-Isolated MicroVMs (`libkrun` on Apple Silicon & Linux)

```sh
# 1. Install libkrun (macOS Apple Silicon via Homebrew)
brew install libkrun

# 2. Build the static Linux musl guest PID 1 agent (`target/guest/fleet-agent`)
./scripts/build-guest-agent.sh

# 3. Build & entitlement-sign `fleet-shim` with `libkrun` + `com.apple.security.hypervisor`
./scripts/build-libkrun-macos.sh debug

# 4. Pull an OCI image and boot a real air-gapped Linux microVM with CoW workspace + mediated egress
cargo run -p fleet-cli -- image pull alpine:3.20 --json
OPENAI_API_KEY="sk-host-only" cargo run -p fleet-cli -- \
  --driver libkrun \
  --shim-bin ./target/debug/fleet-shim \
  --agent-bin ./target/guest/fleet-agent \
  run \
  --image alpine:3.20 \
  --workspace-dir . \
  --allow-host example.com \
  --secret OPENAI_API_KEY=example.com \
  -- /bin/sh -c 'uname -a && ls -la /workspace && wget -qO- http://example.com | head -n 5'
```

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
