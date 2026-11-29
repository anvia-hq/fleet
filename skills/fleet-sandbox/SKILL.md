---
name: fleet-sandbox
description: Run untrusted or experimental code in hardware-isolated microVM sandboxes with the fleet runtime. Use when you need to execute commands, install packages, run tests or builds, try risky changes, work on a project in parallel with other agents, snapshot or branch a working state, or call APIs with credentials you must not expose. Works through the fleet MCP server (preferred), the `fleet` CLI with --json, or the fleet HTTP API.
---

# fleet sandboxes

`fleet` gives you a disposable microVM with its own kernel, a copy-on-write copy of the project, and mediated network access. Use it instead of running untrusted code on the host.

## Pick an interface

| Situation | Use | Reference |
| --- | --- | --- |
| MCP tools named `sandbox_*`, `fs_*`, `snapshot_*` are available | **MCP tools** | [references/mcp.md](references/mcp.md) |
| You have a shell and the `fleet` binary | **CLI with `--json`** | [references/cli.md](references/cli.md) |
| You are a remote service or need streaming/PTY over the network | **HTTP API** | [references/http-api.md](references/http-api.md) |

All three share the same lifecycle, limits, and security rules. Capabilities differ slightly: persistent sandboxes with network egress or secrets can be created through MCP or HTTP, while the CLI offers egress and secrets only on one-shot `fleet run`.

## Core workflow

1. **Create** a sandbox. Pass the project directory as `workspace_path` / `--workspace-dir` to get an isolated copy-on-write fork mounted at `/workspace`. Networking is off by default.
2. **Work** inside it: run commands, read and write files. Nothing you do touches the host project.
3. **Review** with `diff` to see exactly what changed versus the host workspace.
4. **Export** the reviewed changes to a directory, or discard them.
5. **Clean up**: stop and destroy the sandbox. Sandboxes also expire on their own (TTL and idle timeout).

For one-shot commands where you do not need state afterwards, use the CLI `fleet run`, which creates, runs, and destroys in one step.

## Rules that save you time

- **Keep the sandbox, not the host, as the place for side effects.** Install, build, and test inside; export only what you reviewed.
- **Reuse a sandbox across commands.** Booting is fast, but installed packages and build caches live in the sandbox, so create once and `exec` many times.
- **Snapshot before risky steps.** `snapshot create` is instant and copy-on-write; `fork` a snapshot to retry from a known-good state or to try two approaches in parallel.
- **Allow network access narrowly.** Pass only the hosts you need (`egress_hosts` in MCP/HTTP, `--allow-host` on `fleet run`), for example the package registry and git host. Everything else, including loopback, private ranges, and cloud metadata addresses, is blocked.
- **Never put credentials in commands, files, or env values.** Bind a host secret by environment variable name; the sandbox sees an opaque placeholder and the host substitutes the real value only for the listed hosts. See [references/security-and-limits.md](references/security-and-limits.md).
- **Do not try to bypass the boundaries.** Path-escape, owner, secret, and mount refusals are intentional. Change your approach instead of retrying the same call.
- **Always destroy sandboxes you created** when the task ends, including on failure.

## When something fails

Errors come back as `{"code": "...", "error": "..."}` (HTTP/CLI JSON) or as an MCP tool result with `isError: true` and the same text. Common causes and fixes are listed in [references/security-and-limits.md](references/security-and-limits.md#troubleshooting).

## More

- Step-by-step recipes (parallel agents, retry from snapshot, review and export, calling an API with a secret): [references/workflows.md](references/workflows.md)
