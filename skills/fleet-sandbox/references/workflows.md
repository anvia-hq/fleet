# Workflows

Examples use CLI syntax. The same steps map one-to-one onto MCP tools and HTTP routes.

## Run tests for an untrusted change

One-shot, with only the hosts the install needs:

```sh
fleet run --workspace-dir . --allow-host registry.npmjs.org \
  -- /bin/sh -c 'cd /workspace && npm ci && npm test'
```

If it fails on a blocked host, add that specific host rather than opening everything. `fleet run` destroys the sandbox afterwards, so nothing persists. To keep a networked sandbox for several commands, create it through MCP (`sandbox_create` with `egress_hosts`) or the HTTP API, since `fleet create` does not accept egress flags.

## Make changes, review, then land them

```sh
fleet create --id work --workspace-dir . --json
fleet exec work -- /bin/sh -c 'cd /workspace && ./scripts/refactor.sh'   # offline: no network
fleet diff work --json              # inspect every changed path first
fleet export work --out ./agent-result --json
fleet stop work && fleet rm work
```

`export` writes to a new directory; compare it with your working tree and merge deliberately. Nothing reaches the host project without this step.

## Try two approaches in parallel

```sh
fleet snapshot create base --id before --json   # base is a prepared sandbox
fleet fork before --id attempt-a --json
fleet fork before --id attempt-b --json
# run each approach in its own sandbox, compare `fleet diff`, keep the winner
```

Forks are independent copy-on-write branches, so approaches never overwrite each other.

## Retry from a known-good state

Take a snapshot before a risky step. If the step goes wrong, fork the snapshot into a fresh sandbox instead of repairing the broken one, then destroy the broken one.

Memory snapshots (`--include-memory` / `include_memory`) resume running processes but need the Firecracker backend on Linux. Use `--require-memory` when a disk-only fork would be wrong; without it, check the capabilities from `fleet info`.

## Call an API that needs a key

```sh
OPENAI_API_KEY="$KEY" fleet run \
  --allow-host api.openai.com \
  --secret OPENAI_API_KEY=api.openai.com \
  -- /bin/sh -c 'curl -s https://api.openai.com/v1/models -H "Authorization: Bearer $OPENAI_API_KEY"'
```

Inside the sandbox `$OPENAI_API_KEY` is a placeholder; the host swaps in the real key only for requests to `api.openai.com`. With the MCP server or HTTP API the operator must have allowlisted the variable with `--allow-secret-env`.

## Long-running work

Set `ttl_ms` and `idle_timeout_ms` deliberately, run long commands with a large `timeout_ms`, and prefer streaming (`exec --ndjson`, or the HTTP stream route) so you see progress. If a sandbox is reported stopped or failed, run `fleet reap` to reconcile, then recreate from a snapshot.
