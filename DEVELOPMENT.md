# Development

Guide for building, running, and contributing to `fleet`. For the product overview, see [README.md](./README.md).

Before changing architecture, protocols, storage formats, or security boundaries, read [AGENTS.md](./AGENTS.md), [docs/decision/](./docs/decision/README.md), and [docs/rules/](./docs/rules/README.md).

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
├── fleet-server/   # Thin Axum HTTP/SSE/WebSocket API server over fleet-engine with background reaper
└── fleet-mcp/      # Thin MCP stdio server; dispatches tool calls through the in-process fleet-server router

skills/fleet-sandbox/  # Agent skill (SKILL.md + references) teaching agents to use fleet
```

## Setup

```sh
# Reproducible dev shell (optional)
nix develop

# Build all workspace binaries (fleet, fleet-shim, fleet-server, fleet-agent)
cargo build --workspace
```

Requires Rust 1.85+ (edition 2024).

## Verification

All three must pass before sending a change:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Tests run anywhere using the `mock` driver; no KVM or Hypervisor.framework is needed.

## Running Without a Hypervisor (mock driver)

```sh
# Inspect active driver capabilities and data directory
cargo run -p fleet-cli -- info --json

# Pull an OCI image into the local content-addressed cache
cargo run -p fleet-cli -- image pull alpine:3.20 --json

# Ephemeral run with egress allowlist and secret placeholder injection
OPENAI_API_KEY="sk-host-only" cargo run -p fleet-cli -- run \
  --allow-host api.openai.com \
  --secret OPENAI_API_KEY=api.openai.com \
  -- env

# Stateful workflow: CoW workspace, files, exec, shell, snapshot, fork, diff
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
```

## HTTP API Server

```sh
# Non-loopback binds require --api-token
# Scalar API docs: http://127.0.0.1:7777/docs  (OpenAPI 3.1 at /openapi.json)
# Interactive PTY over WebSocket: GET /v1/sandboxes/{id}/pty
FLEET_API_TOKEN="dev-token" cargo run -p fleet-server -- \
  --bind 127.0.0.1:7777 \
  --workspace-root . \
  --allow-secret-env OPENAI_API_KEY
```

Operator flags that widen what API clients can ask for are all off by default (ADR 0009, ADR 0010):

| Flag | Env | Effect |
| --- | --- | --- |
| `--allow-unrestricted-egress` | `FLEET_ALLOW_UNRESTRICTED_EGRESS` | Clients may create sandboxes with `egress.mode = "unrestricted"`. |
| `--allow-egress-cidr <cidr>` | `FLEET_ALLOW_EGRESS_CIDRS` | Sandboxes may reach this otherwise blocked range (LAN, mesh, loopback). |
| `--allow-connect-port <port>` | `FLEET_ALLOW_CONNECT_PORTS` | Extra `CONNECT` port besides 443. |
| `--default-image <ref>` | `FLEET_DEFAULT_IMAGE` | Image when a create request omits `image` (`alpine:3.20`). |
| `--auto-pull-images` | `FLEET_AUTO_PULL_IMAGES` | Pull missing images on create instead of returning `image_not_found`. |
| `--default-owner <id>` | `FLEET_DEFAULT_OWNER` | Owner for authenticated requests without `X-Fleet-Owner` (needs `--api-token`). |

## MCP Server

`fleet-mcp` speaks MCP over stdio (see [ADR 0008](./docs/decision/0008-mcp-stdio-server-over-in-process-router.md)). It reuses the `fleet-server` router in-process, so path, secret, and owner policy live in one place.

```sh
# Smoke test with the mock driver: list tools over stdio
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | cargo run -q -p fleet-mcp -- --driver mock --data-dir "$(mktemp -d)"

# Register with Claude Code (real backend)
claude mcp add fleet -- ./target/debug/fleet-mcp --driver libkrun --workspace-root ~/projects
```

Never write to stdout from this binary except protocol messages; diagnostics go to stderr.

## Real MicroVM Backends

### macOS (Apple Silicon + `libkrun`)

```sh
# 1. Install libkrun
brew install libkrun

# 2. Build the static Linux musl guest agent (target/guest/fleet-agent)
./scripts/build-guest-agent.sh

# 3. Build and entitlement-sign fleet-shim (com.apple.security.hypervisor)
./scripts/build-libkrun-macos.sh debug

# 4. Boot a real microVM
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

Requires `libkrun` and `libkrunfw` (set `FLEET_LIBKRUN_LIB_DIR` for a custom path) and `/dev/kvm` access.

```sh
./scripts/build-libkrun-linux.sh release
./target/release/fleet image pull alpine:3.20 --json
./target/release/fleet --driver libkrun run --image alpine:3.20 -- /bin/sh -c 'uname -a'
```

### Linux KVM + Firecracker (live memory-state snapshots)

Firecracker (Apache-2.0) is invoked as an external process over its Unix HTTP API and enables Tier 3 snapshots (`vmstate` + `mem` + ext4 rootfs).

```sh
# 1. Static Linux musl guest agent
./scripts/build-guest-agent.sh

# 2. ext4 rootfs with /sbin/fleet-agent injected (no root or loop mount; needs e2fsprogs)
./scripts/build-firecracker-rootfs.sh \
  --rootfs-dir /path/to/unpacked-alpine-rootfs \
  --output ./alpine-rootfs.ext4

# 3. Boot, snapshot live memory, fork from RAM
FC="--driver firecracker --firecracker-bin /usr/local/bin/firecracker \
    --firecracker-kernel /path/to/vmlinux --firecracker-rootfs ./alpine-rootfs.ext4"

./target/release/fleet $FC create --id fc-base --json
./target/release/fleet $FC snapshot create fc-base --id fc-mem-snap --include-memory --json
./target/release/fleet $FC fork fc-mem-snap --id fc-clone --require-memory --json
```

## Release Packaging

```sh
# dist/fleet-<version>-<os>-<arch>.tar.gz (+ .sha256); bin/ holds fleet, fleet-shim, fleet-server, fleet-mcp, and the static Linux fleet-agent
./scripts/package-release.sh release

# Reproducible builds with Nix
nix build                      # Host workspace binaries
nix build .#fleet-agent-musl   # Static Linux musl guest agent (Linux hosts)
```

When changing native dependencies, guest cross-compilation targets, or packaging, update `flake.nix` alongside the Cargo files.

## Cutting a Release

The version has a single source of truth: `version` under `[workspace.package]` in `Cargo.toml`. Every crate inherits it (`version.workspace = true`), and `flake.nix` reads it from there.

```sh
# 1. Bump the version in Cargo.toml (and commit the resulting Cargo.lock change)
# 2. Verify locally
./scripts/check-release-version.sh v0.2.0
# 3. Merge to main, then tag and push the tag
git tag v0.2.0 && git push origin v0.2.0
```

Pushing a `v*` tag runs `.github/workflows/release.yml`, which fails fast if the tag does not equal `v<Cargo.toml version>`, then builds the Linux (x86_64, aarch64) and macOS (arm64) archives and publishes a GitHub Release with `SHA256SUMS` and generated notes. CI also runs `scripts/check-release-version.sh` on every push to catch a crate that stops inheriting the workspace version.

A manual `workflow_dispatch` run builds the archives as workflow artifacts without publishing; its `version` input is only an archive label and defaults to the Cargo.toml version.

## Conventions

- `unsafe_code = "forbid"` by default; `unsafe` is allowed only in narrow FFI/syscall adapters with `// SAFETY:` comments.
- No `.unwrap()` in non-test code.
- `fleet-core` stays free of I/O; `fleet-cli` and `fleet-server` stay thin over `fleet-engine`.
- Never boot a VMM inside the CLI, server, or MCP process; always spawn `fleet-shim`.
- Keep `skills/fleet-sandbox/` in sync when tool names, CLI flags, or limits change.
- Record architecture changes as a new numbered ADR in `docs/decision/`.

## License

Contributions are accepted under the [Apache License 2.0](./LICENSE).
