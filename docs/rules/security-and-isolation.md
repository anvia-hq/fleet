# Security and Isolation Rules

`fleet` executes untrusted code produced or triggered by autonomous coding agents. Every change must uphold these non-negotiable invariants.

## 1. Secrets Never Enter the MicroVM

- **NEVER** inject raw API keys, tokens, SSH private keys, or credentials into guest environment variables, guest files, command-line arguments, or VM snapshots ([ADR 0006](../decision/0006-host-mediated-egress-and-secret-injection.md)).
- Only inject opaque placeholder tokens into the guest and perform secret substitution on the host proxy strictly when the destination host matches the secret's explicit allowlist.
- Never log raw secret values in host logs, tracing spans, SQLite records, or `--json` error outputs.

## 2. Host-Enforced Egress & SSRF Protection

- Default to **no egress** or an **explicit domain allowlist**; never silently grant unrestricted host-network access. `EgressPolicy::Unrestricted` is allowed only as an explicit per-sandbox opt-in that API/MCP clients cannot use without an operator flag, never with secrets, and still behind the SSRF guard ([ADR 0009](../decision/0009-opt-in-egress-modes-and-operator-internal-allowlist.md)).
- Resolve DNS on the host inside `fleet-net` and reject connections whose resolved IPs fall inside loopback (`127.0.0.0/8`, `::1`), RFC1918 private networks (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local / cloud metadata (`169.254.0.0/16`, `fe80::/10`), or CGNAT (`100.64.0.0/10`) unless an explicit operator override is configured.
- Validate resolved IPs **at connection time** (not just DNS lookup time) to prevent DNS rebinding attacks.

## 3. Filesystem & Path-Traversal Defense

- Default workspace mounts are **CoW isolated forks**—never expose the live host workspace read-write unless the operator explicitly opts in.
- Every host-side file operation (`cp`, `diff`, `export`, OCI layer extraction, snapshot archive handling) MUST canonicalize and verify paths stay strictly inside the target sandbox/workspace root:
  - Reject `..` traversal components, absolute symlink targets escaping the root, and unsafe special device files (`mknod`/FIFOs/block/char devices) when unpacking OCI layers or exporting guest diffs.

## 4. Process Isolation & Multi-User Scoping

- Each microVM runs inside its own `fleet-shim` process with least privilege (no root required; apply OS confinement such as seccomp/Landlock on Linux where available).
- Respect `owner_id` scoping on user-initiated `list`, `stop`, `rm`, and `prune`/`reap` commands so one user or agent cannot accidentally terminate another user's active sandboxes without explicit admin/all flags.
- Enforce bounded resource limits (`cpu`, `memory`, `disk`, `exec timeout`, `ttl`) on every sandbox to prevent fork bombs, disk-fill DoS, or runaway agent loops from starving the shared host.
