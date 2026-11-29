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
| `fleet stop <id>` / `fleet rm <id>` | Stop; destroy. |
| `fleet reap` | Reconcile dead VMs and expire TTL/idle sandboxes. |

## Common options

`create` and `run` share these:

| Option | Meaning |
| --- | --- |
| `--image <ref>` | OCI image. |
| `--id <id>` | Sandbox ID (generated if omitted). |
| `--workspace-dir <dir>` | Host directory to fork copy-on-write into `/workspace`. |
| `--allow-host <pattern>` | Allow egress to a host or `*.domain` (repeatable). Omit for no network. |
| `--secret ENV=host1,host2` | Bind a host env var as a placeholder, valid only for those hosts (repeatable). |
| `--env KEY=VALUE` | Guest env var (repeatable). |
| `--cpu <n>` / `--mem <mib>` | Resources (defaults 2 vCPU, 512 MiB). |
| `--cwd <dir>` / `--timeout-ms <n>` | Working directory and command timeout. |
| `--owner <id>` | Owner identity (defaults to `$USER`). |

## Reading results

`--json` prints one JSON object (or array). `exec --ndjson` prints one JSON event per line: output chunks, then a final event with the exit status. Check the process exit status of `fleet` itself as well as the exit code inside the JSON result: they mean different things (tool failure vs. command failure).

## Example

```sh
fleet create --id work --workspace-dir . --allow-host registry.npmjs.org --json
fleet exec work --ndjson -- /bin/sh -c 'cd /workspace && npm ci && npm test'
fleet diff work --json
fleet export work --out ./result --json
fleet stop work && fleet rm work
```
