# fleet

Fast, hardware-isolated microVM sandbox runtime built in Rust for local and cloud coding agents on macOS (Apple Silicon) and Linux.

## Workspace Layout

```text
crates/
├── fleet-proto/    # Versioned vsock/shim RPC protocol + validated IDs + NDJSON exec & PTY frames
├── fleet-core/     # Pure domain models, lifecycle state machine, policies, driver traits (no I/O)
├── fleet-storage/  # OCI Registry v2 puller, content-addressed store, APFS/Linux CoW forks & snapshots
├── fleet-net/      # Host egress allowlist proxy, connect-time SSRF guard & placeholder secret injection
├── fleet-vmm/      # Pluggable VmDriver impls (mock, shim client, `libkrun` FFI, `firecracker` KVM)
├── fleet-agent/    # Guest PID 1 agent serving fleet-proto RPC (exec, pty, fs, sync, shutdown)
└── fleet-engine/   # Orchestration engine, SQLite WAL sandbox/snapshot store, WarmPool & reconciler

bins/
├── fleet-shim/     # Per-VM isolated supervisor process (`mock`, `libkrun`, `firecracker`)
├── fleet-cli/      # Thin CLI (`fleet`) over fleet-engine (`--json`, `--ndjson`, interactive `shell`)
└── fleet-server/   # Thin Axum HTTP/SSE/WebSocket API server over fleet-engine with background reaper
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
cargo run -p fleet-cli -- shell demo -- /bin/sh
cargo run -p fleet-cli -- snapshot create demo --id snap1 --json
cargo run -p fleet-cli -- fork snap1 --id demo-fork --json
cargo run -p fleet-cli -- diff demo --json
cargo run -p fleet-cli -- stop demo --json && cargo run -p fleet-cli -- rm demo --json
cargo run -p fleet-cli -- stop demo-fork --json && cargo run -p fleet-cli -- rm demo-fork --json
cargo run -p fleet-cli -- snapshot rm snap1 --json

# Start the HTTP/SSE/WebSocket API server (local-first; non-loopback binds require --api-token)
# Interactive Scalar API docs available at http://127.0.0.1:7777/docs (OpenAPI 3.1 at /openapi.json)
# Supports WebSocket interactive PTY on GET /v1/sandboxes/{id}/pty
FLEET_API_TOKEN="dev-token" cargo run -p fleet-server -- \
  --bind 127.0.0.1:7777 \
  --workspace-root . \
  --allow-secret-env OPENAI_API_KEY
```

## Real Hardware-Isolated MicroVMs

### macOS (Apple Silicon + `libkrun`)

```sh
# 1. Install libkrun via Homebrew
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

### Linux KVM + `libkrun`

```sh
# Requires libkrun + libkrunfw installed (set FLEET_LIBKRUN_LIB_DIR if in a custom path) and /dev/kvm access
./scripts/build-libkrun-linux.sh release
./target/release/fleet image pull alpine:3.20 --json
./target/release/fleet --driver libkrun run --image alpine:3.20 -- /bin/sh -c 'uname -a'
```

### Linux KVM + Firecracker (Tier 3 Live Memory-State Snapshots)

Firecracker (Apache-2.0, invoked as an external process via its Unix HTTP API) adds Tier 3 live memory-state snapshots (`vmstate` + `mem` + ext4 rootfs) on Linux KVM hosts.

```sh
# 1. Build static Linux musl guest agent
./scripts/build-guest-agent.sh

# 2. Build an ext4 rootfs image with /sbin/fleet-agent injected (no root or loop-mount needed; requires e2fsprogs)
./scripts/build-firecracker-rootfs.sh \
  --rootfs-dir /path/to/unpacked-alpine-rootfs \
  --output ./alpine-rootfs.ext4

# 3. Boot a Firecracker microVM, capture a live memory-state snapshot, and fork directly from RAM
./target/release/fleet --driver firecracker \
  --firecracker-bin /usr/local/bin/firecracker \
  --firecracker-kernel /path/to/vmlinux \
  --firecracker-rootfs ./alpine-rootfs.ext4 \
  create --id fc-base --json

./target/release/fleet --driver firecracker \
  --firecracker-bin /usr/local/bin/firecracker \
  --firecracker-kernel /path/to/vmlinux \
  --firecracker-rootfs ./alpine-rootfs.ext4 \
  snapshot create fc-base --id fc-mem-snap --include-memory --json

./target/release/fleet --driver firecracker \
  --firecracker-bin /usr/local/bin/firecracker \
  --firecracker-kernel /path/to/vmlinux \
  --firecracker-rootfs ./alpine-rootfs.ext4 \
  fork fc-mem-snap --id fc-clone --require-memory --json
```

## Release Packaging & Nix

```sh
# Package host binaries + static Linux fleet-agent into dist/fleet-<version>-<os>-<arch>.tar.gz (+ .sha256)
./scripts/package-release.sh release

# Build reproducible packages with Nix
nix build                      # Host workspace binaries
nix build .#fleet-agent-musl  # Static Linux musl guest agent (Linux hosts)
```

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
