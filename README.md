# fleet

**Hardware-isolated sandboxes for coding agents. Boots in milliseconds, forks instantly, and never sees your secrets.**

`fleet` runs every agent task inside its own microVM on your Mac or Linux machine. You get the isolation of a virtual machine with the speed and ergonomics of a container. It needs no daemon, no root, and no cloud account.

## Why fleet

Coding agents run untrusted code and hold real credentials. Running them directly on your machine is risky. Running them in containers shares your kernel. Hosted sandboxes add latency, cost, and a place for your code to leak.

`fleet` gives each agent a disposable VM that you can create, snapshot, fork, and throw away.

- **VM-grade isolation.** Every sandbox is a real microVM (Apple Hypervisor.framework on macOS, KVM on Linux), not a shared-kernel container.
- **Fast.** Sub-100ms cold boot, with warm pools for near-instant checkout.
- **Safe parallel work.** Each sandbox gets a copy-on-write fork of your workspace, so many agents can edit the same project at once without touching each other or your files. Review with `diff` before anything lands back on the host.
- **Instant snapshots and forks.** Capture a sandbox, then branch it as many times as you like. On Linux with Firecracker, snapshots include live memory, so forks resume mid-process.
- **Secrets never enter the VM.** The guest only sees opaque placeholders. Real credentials are swapped in at a host-side proxy, and only for hosts you allowlist.
- **Locked-down networking.** Egress is deny-by-default with an allowlist. Requests to loopback, private ranges, and cloud metadata addresses are blocked after DNS resolution.
- **Built for agents.** Streaming exec, interactive PTY, file read/write/sync, and machine-readable `--json` / NDJSON output on every command.

## Install

### 1. Download a release

Releases ship one archive per platform:

| Platform | Archive | Backend in the archive |
| --- | --- | --- |
| macOS, Apple Silicon | `fleet-<version>-darwin-arm64.tar.gz` | `libkrun` (requires `brew install libkrun`) |
| Linux x86_64 (KVM) | `fleet-<version>-linux-x86_64.tar.gz` | Firecracker |
| Linux aarch64 (KVM) | `fleet-<version>-linux-aarch64.tar.gz` | Firecracker |

```sh
VERSION=0.1.0
PLATFORM=darwin-arm64   # or linux-x86_64, linux-aarch64
BASE="https://github.com/anvia-hq/fleet/releases/download/v${VERSION}"

curl -fsSLO "${BASE}/fleet-${VERSION}-${PLATFORM}.tar.gz"
curl -fsSLO "${BASE}/SHA256SUMS"

# Verify the checksum (use `sha256sum -c -` on Linux)
grep "fleet-${VERSION}-${PLATFORM}.tar.gz" SHA256SUMS | shasum -a 256 -c -

tar -xzf "fleet-${VERSION}-${PLATFORM}.tar.gz"
mkdir -p ~/.local/fleet && cp -R "fleet-${VERSION}-${PLATFORM}/bin" ~/.local/fleet/
export PATH="$HOME/.local/fleet/bin:$PATH"   # add this to your shell profile
```

Keep everything in `bin/` together. `fleet` looks for `fleet-shim` and the guest agent (`fleet-agent-linux-<arch>`) next to itself, so do not copy the `fleet` binary on its own. The archive contains `fleet` (CLI), `fleet-server` (HTTP API), `fleet-mcp` (MCP server), `fleet-shim`, and the guest agent.

On macOS, if you downloaded the archive with a browser instead of `curl`, clear the quarantine flag once: `xattr -dr com.apple.quarantine ~/.local/fleet`.

### 2. Pick the backend

`fleet` uses a mock backend by default, which is for tests and does not boot a VM. Select a real backend before you use it:

```sh
# macOS (Apple Silicon)
brew install libkrun
export FLEET_DRIVER=libkrun

# Linux: needs /dev/kvm access, a Firecracker binary, an uncompressed kernel, and an ext4 rootfs
export FLEET_DRIVER=firecracker
export FLEET_FIRECRACKER_BIN=/usr/local/bin/firecracker
export FLEET_FIRECRACKER_KERNEL=/path/to/vmlinux
export FLEET_FIRECRACKER_ROOTFS=/path/to/rootfs.ext4
```

On Linux the Firecracker kernel and rootfs are yours to supply; [DEVELOPMENT.md](./DEVELOPMENT.md#real-microvm-backends) shows how to build a rootfs with the guest agent injected. Linux with `libkrun` instead of Firecracker needs a source build (see below), because the release shim is built without it.

### 3. Check that it works

```sh
# macOS (libkrun)
fleet image pull alpine:3.20
fleet run --image alpine:3.20 -- uname -a

# Linux (Firecracker uses the rootfs you configured above)
fleet create --id check --json
fleet exec check -- uname -a
fleet stop check && fleet rm check
```

A real microVM prints a Linux kernel line. `fleet info --json` shows the active backend under `backend_abi.driver` (for example `shim:libkrun`); if it says `shim:mock`, `FLEET_DRIVER` is not set.

### Build from source

Requires Rust 1.85 or newer.

```sh
cargo build --release -p fleet-cli -p fleet-shim -p fleet-server -p fleet-mcp
./scripts/build-guest-agent.sh            # static Linux guest agent (uses Docker on macOS)
./scripts/build-libkrun-macos.sh release  # macOS: libkrun-enabled, entitlement-signed fleet-shim
./scripts/build-libkrun-linux.sh release  # Linux: libkrun-enabled fleet-shim
```

With Nix: `nix build` builds the workspace binaries, and `nix build .#fleet-agent-musl` builds the static guest agent on Linux. See [DEVELOPMENT.md](./DEVELOPMENT.md) for details.

## What it looks like

```sh
# Assumes the backend is set up as described in Install (FLEET_DRIVER=libkrun on macOS).
# Run a command in a fresh, isolated VM. The API key never enters the guest.
OPENAI_API_KEY="sk-..." fleet run \
  --image alpine:3.20 \
  --allow-host api.openai.com \
  --secret OPENAI_API_KEY=api.openai.com \
  -- /bin/sh -c 'curl https://api.openai.com/v1/models'

# Give an agent its own copy of your project
fleet create --id agent-1 --workspace-dir . --image alpine:3.20
fleet exec agent-1 -- make test
fleet shell agent-1

# Snapshot, branch, and compare
fleet snapshot create agent-1 --id before-refactor
fleet fork before-refactor --id agent-2
fleet diff agent-2

# Clean up
fleet stop agent-1 && fleet rm agent-1
```

## Interfaces

| Interface | Use it for |
| --- | --- |
| **`fleet` CLI** | Humans and scripts. Every command supports `--json`, and streaming commands support `--ndjson`. |
| **MCP server (`fleet-mcp`)** | Letting an AI agent create, run, snapshot, and review sandboxes as tools, over stdio with no daemon. |
| **HTTP / SSE / WebSocket API** | Driving sandboxes from your own services. Ships with an OpenAPI 3.1 spec and interactive docs at `/docs`. |
| **`fleet-engine` (Rust)** | Embedding the runtime directly in your own application. |

## Use it from an AI agent

Add the MCP server to any MCP client, for example Claude Code:

```sh
claude mcp add fleet -- fleet-mcp --workspace-root ~/projects
```

The agent gets tools such as `sandbox_create`, `sandbox_exec`, `fs_write`, `sandbox_diff`, and `snapshot_fork`. Host paths stay inside the workspace root, secrets must be allowlisted by you with `--allow-secret-env`, and the agent cannot pick its own owner identity.

Install the agent skill, which teaches any coding agent how to use fleet well:

```sh
npx skills add anvia-hq/fleet --skill fleet-sandbox
```

Its source lives in [`skills/fleet-sandbox/`](./skills/fleet-sandbox/SKILL.md).

## Platforms

| Host | Backend | Notes |
| --- | --- | --- |
| macOS (Apple Silicon) | `libkrun` on Hypervisor.framework | CoW via APFS `clonefile` |
| Linux (KVM) | `libkrun` | CoW via reflink / overlayfs |
| Linux (KVM) | Firecracker | Adds live memory-state snapshots and RAM forks |

Windows hosts are not supported.

## Scope

`fleet` is built for **one host, many users, many concurrent ephemeral sandboxes**. It is not a multi-tenant cluster scheduler, and it does not aim for Docker Compose parity.

## Status

Early and under active development (v0.1). Interfaces may change. See the [roadmap](./docs/products/vision-and-scope.md) for what is built and what is next.

## Learn more

- [Product vision and scope](./docs/products/vision-and-scope.md)
- [Sandbox lifecycle and CLI/API contract](./docs/products/sandbox-lifecycle-and-cli.md)
- [Architecture decisions](./docs/decision/README.md)
- [Security and isolation invariants](./docs/rules/security-and-isolation.md)

## Contributing

See [DEVELOPMENT.md](./DEVELOPMENT.md) for the workspace layout, building, testing, and how to cut a release.

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
