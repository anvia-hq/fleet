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

## What it looks like

```sh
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

## Building from source and contributing

See [DEVELOPMENT.md](./DEVELOPMENT.md).

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
