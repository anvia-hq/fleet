# CLI (`fleet`)

Add `--json` to any command for a structured result. Use `--ndjson` on `exec` for streaming output events. Global flags (`--driver`, `--data-dir`, `--shim-bin`, ...) also read `FLEET_*` environment variables; run `fleet --help` for the full list.

## Commands

| Command | Purpose |
| --- | --- |
| `fleet info` | Active driver, capabilities, data directory. Read-only; run it first to check the backend. |
| `fleet image pull <ref>` | Cache an OCI image. |
| `fleet run [opts] -- <cmd>...` | Ephemeral: create, run one command, destroy. |
| `fleet create [opts]` | Persistent sandbox. |
| `fleet exec <id> [opts] -- <cmd>...` | Run a command in a running sandbox. |
| `fleet shell <id> -- <cmd>` | Interactive PTY. Needs a terminal; not for non-interactive agents. |
| `fleet fs read <id> <path>` | Read a file. |
| `fleet fs write <id> <path> --data <text>` | Write inline text (`--from <file>` to upload a host file). |
| `fleet fs ls <id> [path]` | List a directory. |
| `fleet diff <id>` | Changes in the CoW workspace. |
| `fleet export <id> --out <dir>` | Copy reviewed changes to a host directory. |
| `fleet snapshot create <id> --id <snap> [--include-memory]` | Instant snapshot. |
| `fleet snapshot ls` / `snapshot rm <snap>` | List and remove snapshots. |
| `fleet fork <snap> --id <new>` | New sandbox from a snapshot (`--require-memory` to fail closed). |
| `fleet ls [--all]` | List sandboxes. |
| `fleet events [--all] [--owner O] [--limit N]` | Recent activity: creates, stops, lease edits, reaps (with reason), failures, snapshots. Shared across CLI, server, and MCP. |
| `fleet top [--all] [--owner O] [--interval-ms N]` | Live read-only dashboard (sandboxes, snapshots, per-VM host CPU/memory). Interactive terminals only; scripts should use `fleet ls --json`. |
| `fleet stop <id>` / `fleet start <id>` / `fleet rm <id>` | Stop; start a stopped sandbox again (not for sandboxes created with secrets); destroy. |
| `fleet extend <id> [--ttl-ms N] [--idle-timeout-ms N \| --no-idle-timeout] [--touch]` | Extend the lease: TTL measured from now, idle timeout, or heartbeat. |
| `fleet reap` | Reconcile dead VMs and expire TTL/idle sandboxes. |

## Options

Shared by `create` and `run`:

| Option | Meaning |
| --- | --- |
| `--image <ref>` | OCI image. |
| `--id <id>` | Sandbox ID (generated if omitted). |
| `--workspace-dir <dir>` | Host directory to fork copy-on-write into `/workspace`. |
| `--cpu <n>` / `--mem <mib>` | Resources (defaults 2 vCPU, 512 MiB). |
| `--owner <id>` | Owner identity (defaults to `$USER`). |

`create` only:

| Option | Meaning |
| --- | --- |
| `--mount-mode cow\|ro\|rw` | Workspace mount mode (default `cow`). |
| `--ttl-ms <n>` / `--idle-timeout-ms <n>` | Expiry controls. |

`run` only (one-shot sandboxes):

| Option | Meaning |
| --- | --- |
| `--allow-host <pattern>` | Allow egress to a host or `*.domain` (repeatable). Omit for no network. |
| `--allow-all-egress` | Any public host and port through the host proxy (SSRF blocking stays on). Cannot be combined with `--allow-host` or `--secret`. |
| `--secret ENV=host1,host2` | Bind a host env var as a placeholder, valid only for those hosts (repeatable). |
| `--env KEY=VALUE` | Guest env var (repeatable). |
| `--cwd <dir>` / `--timeout-ms <n>` | Working directory and command timeout. |

`fork` also accepts `--env`, `--allow-host`, `--allow-all-egress`, and `--secret`, with the same rules as `run`.

`exec` accepts `--cwd`, `--env`, `--timeout-ms`, and `--ndjson`.

Global options: `--auto-pull` (pull a missing image on create instead of failing), `--allow-egress-cidr <cidr>` (let sandboxes reach an otherwise blocked internal range such as a LAN control plane), and `--allow-connect-port <port>`. Without `--auto-pull`, an unpulled image fails with an `image_not_found` error; run `fleet image pull <ref>` first.

**Networking limits of the CLI:** a persistent sandbox made with `fleet create` has no network, and `exec` cannot add any. For a sandbox that needs egress or secrets, use `fleet run` for one-shot work, or create the sandbox through the MCP server or HTTP API, which accept `egress_hosts` / `egress` and `secrets` on creation.

## Reading results

`--json` prints one JSON object (or array). `exec --ndjson` prints one JSON event per line: output chunks, then a final event with the exit status. Check the process exit status of `fleet` itself as well as the exit code inside the JSON result: they mean different things (tool failure vs. command failure).

## Example

```sh
fleet create --id work --workspace-dir . --json
fleet exec work --ndjson -- /bin/sh -c 'cd /workspace && ./scripts/build.sh'
fleet diff work --json
fleet export work --out ./result --json
fleet stop work && fleet rm work
```

## Starter image

`ghcr.io/anvia-hq/fleet-starter:latest` is a prebuilt Ubuntu 24.04 image with git, gh, Node, npm, pnpm, bun, Python, pip, uv, PHP, composer, rg, jq, curl, ffmpeg, and Playwright with Chromium (no Docker). Pull it with `fleet image pull`, create with at least `--mem 2048` for the browser, launch Chromium with `--no-sandbox`, and allowlist egress hosts for package installs. Details: `images/starter/README.md`.
