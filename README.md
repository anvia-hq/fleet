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

```sh
curl -fsSL https://raw.githubusercontent.com/anvia-hq/fleet/main/scripts/install.sh | sh
```

The installer detects your platform (macOS on Apple Silicon, Linux x86_64 or aarch64), downloads the latest release, verifies its SHA-256 checksum, and installs it to `~/.local/fleet/bin`. It prints the `PATH` line to add and any remaining setup. You can [read the script](./scripts/install.sh) first.

```sh
# Pin a version or choose a different install directory (a directory dedicated to fleet)
curl -fsSL https://raw.githubusercontent.com/anvia-hq/fleet/main/scripts/install.sh | FLEET_VERSION=0.1.0 FLEET_INSTALL_DIR="$HOME/fleet" sh
```

The installer only ever replaces a `bin/` it created itself, so re-running it upgrades in place and it will refuse a directory that already holds someone else's `bin/`. Linux release binaries need a glibc-based distribution (Ubuntu, Debian, Fedora, and similar); Alpine and other musl systems are not supported by the release builds.

### Set up a backend

`fleet` defaults to a mock backend that does not boot VMs, so select a real one:

**macOS (Apple Silicon)**

```sh
brew install libkrun
export FLEET_DRIVER=libkrun     # add to your shell profile
```

**Linux (KVM)** uses Firecracker. You need read/write access to `/dev/kvm` (for example, membership in the `kvm` group), a [Firecracker](https://github.com/firecracker-microvm/firecracker/releases) binary, an uncompressed Linux kernel (`vmlinux`), and an ext4 rootfs with the fleet guest agent inside. The installer ships the guest agent; build a rootfs from any unpacked Linux root filesystem with the script in this repo (needs `bash` and `e2fsprogs`):

```sh
git clone --depth 1 https://github.com/anvia-hq/fleet && cd fleet
./scripts/build-firecracker-rootfs.sh \
  --rootfs-dir /path/to/unpacked-alpine-rootfs \
  --agent-bin ~/.local/fleet/bin/fleet-agent-linux-x86_64 \
  --output ~/rootfs.ext4          # use fleet-agent-linux-arm64 on aarch64

export FLEET_DRIVER=firecracker
export FLEET_FIRECRACKER_BIN=/usr/local/bin/firecracker
export FLEET_FIRECRACKER_KERNEL=/path/to/vmlinux
export FLEET_FIRECRACKER_ROOTFS=~/rootfs.ext4
```

Linux with `libkrun` instead of Firecracker needs a [source build](#install-from-source), because the release builds for Linux do not include it.

### Check that it works

```sh
fleet info --json    # backend_abi.driver must not be "shim:mock"

# macOS (libkrun)
fleet image pull alpine:3.20
fleet run --image alpine:3.20 -- uname -a

# Linux (Firecracker uses the rootfs you configured)
fleet create --id check --json
fleet exec check -- uname -a
fleet stop check && fleet rm check
```

A real microVM prints a Linux kernel line.

### A ready-made dev image

Want git, `gh`, Node, pnpm, bun, Python, uv, PHP, ffmpeg, and Playwright with Chromium without
installing anything? Use the [starter image](./images/starter/README.md):

```sh
fleet image pull ghcr.io/anvia-hq/fleet-starter:latest
fleet create --id dev --image ghcr.io/anvia-hq/fleet-starter:latest --mem 2048
```

### Other ways to install

**Manual download.** Get `fleet-<version>-<platform>.tar.gz` (`darwin-arm64`, `linux-x86_64`, or `linux-aarch64`) and `SHA256SUMS` from the [Releases page](https://github.com/anvia-hq/fleet/releases), check the checksum (`shasum -a 256 -c` on macOS, `sha256sum -c` on Linux), extract it, and put its `bin/` directory on your `PATH`. Keep the files in `bin/` together: `fleet` finds `fleet-shim` next to itself, and with libkrun it finds the guest agent there too.

#### Install from source

Requires Rust 1.85 or newer.

```sh
cargo build --release -p fleet-cli -p fleet-shim -p fleet-server -p fleet-mcp
./scripts/build-guest-agent.sh            # static Linux guest agent (uses Docker on macOS)
./scripts/build-libkrun-macos.sh release  # macOS: libkrun-enabled, entitlement-signed fleet-shim
./scripts/build-libkrun-linux.sh release  # Linux: libkrun-enabled fleet-shim (needs libkrun, libkrunfw)
```

The binaries land in `target/release/` and run from there. With Nix, `nix build` builds the workspace binaries and `nix build .#fleet-agent-musl` builds the static guest agent on Linux. See [DEVELOPMENT.md](./DEVELOPMENT.md) for details.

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

# Watch everything live: states, leases, and per-VM host CPU and memory (read-only)
fleet top --all

# Clean up
fleet stop agent-1 && fleet rm agent-1
```

`fleet top` is a `btop`-style dashboard. It only reads state, so watching never changes or reaps a sandbox. Use `Tab` to switch between sandboxes, snapshots, and recent activity, `?` for keys, and `q` to quit. `fleet events` prints the same activity (creates, stops, lease changes, reaps with their reason, failures) for scripts and `--json`.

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
| Linux (KVM) | `libkrun` (build from source) | CoW via reflink / overlayfs |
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
