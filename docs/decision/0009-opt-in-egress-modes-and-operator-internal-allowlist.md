# 0009: Opt-in unrestricted egress, long-lived tunnels, and an operator internal-host allowlist

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0006: Host-mediated egress proxy and placeholder-based secret injection](./0006-host-mediated-egress-and-secret-injection.md), [0008: MCP stdio server over the in-process router](./0008-mcp-stdio-server-over-in-process-router.md)

## Context

External orchestrators and coding-agent runtimes need things the allowlist-only proxy of ADR 0006 cannot give them: packages and APIs on hosts nobody listed in advance, `CONNECT` tunnels to ports other than 443, WebSockets that stay open for hours, and a path to a control plane that lives on loopback, a LAN, or a private mesh (all of which the SSRF guard blocks on purpose). Self-hosted operators want those capabilities without turning the SSRF guard off for everyone.

## Decision

1. **`EgressPolicy::Unrestricted` is a third, opt-in mode.** The default stays `Disabled`. Unrestricted still routes every connection through the host proxy, so connect-time SSRF blocking and DNS-rebinding defense stay on; it only drops the hostname allowlist. It also permits `CONNECT` to any non-zero port.
2. **Secrets and `Unrestricted` never mix.** Placeholder substitution is only defined for explicitly allowlisted hosts (ADR 0006), so `SandboxConfig::validate`, `HostNetworkDriver::attach`, and the HTTP create route reject secret bindings unless the policy is `Allowlist`. A sandbox with bound secrets also stays on port 443 for `CONNECT` and cannot use WebSocket upgrades, because only the TLS-terminated 443 path substitutes placeholders.
3. **API and MCP clients cannot grant themselves `Unrestricted`.** `fleet-server` and `fleet-mcp` refuse it with `403` unless the operator starts them with `--allow-unrestricted-egress` (`FLEET_ALLOW_UNRESTRICTED_EGRESS`), the same pattern as `--allow-secret-env` and `--allow-explicit-rw-mounts`. The local CLI user is the operator, so `fleet run --allow-all-egress` needs no extra gate.
4. **Operator exceptions are explicit, narrow, and operator-only.** `--allow-egress-cidr` (`FLEET_ALLOW_EGRESS_CIDRS`) lists IPs or CIDRs that are reachable even though they fall in a normally blocked range; `--allow-connect-port` (`FLEET_ALLOW_CONNECT_PORTS`) lists extra `CONNECT` ports besides 443. The check runs on the resolved address at connect time, so a hostname that rebinds to an unlisted internal address is still blocked. A sandbox owner can never set either list. We chose CIDRs over hostnames deliberately: a hostname exception would trust DNS for a security decision.
5. **Tunnels live as long as they carry traffic.** The fixed 300 s cap on raw `CONNECT` tunnels is replaced by an idle timeout (default 15 minutes, `ProxyConfig::tunnel_idle_timeout`) reset by traffic in either direction. Plaintext `Upgrade: websocket` requests are relayed with the same idle timeout when no secrets are bound.

6. **Restart does not re-check the operator gate.** The egress policy stored with a sandbox is re-attached by `start`, so a sandbox created while `--allow-unrestricted-egress` was on stays restartable after the operator turns the flag off. The flag governs what clients may *request*; revoking existing grants means destroying those sandboxes.

## Alternatives Considered

- **A guest network interface (TAP, passt, or libkrun TSI) for full connectivity:** it would also carry UDP and raw TCP, but it needs root or per-platform plumbing, bypasses the proxy and SSRF guard, and cannot be enforced identically on macOS and Linux. Rejected for now; `Unrestricted` through the proxy covers HTTP, HTTPS, WebSocket, and arbitrary-port TCP via `CONNECT`.
- **A global switch that disables SSRF blocking:** simple, but one flag would expose cloud metadata and every internal service. Rejected in favour of per-range exceptions.
- **Hostname-based internal allowlist:** rejected as above.

## Consequences

- **Positive:** orchestrators can reach arbitrary public services and an operator-chosen internal control plane while loopback, metadata, and every unlisted private range stay blocked by default.
- **Negative / Trade-offs:** an `Unrestricted` sandbox can exfiltrate anything it can read to any public host, so it should hold no real credentials; that is why secrets are refused. Listing a CIDR such as `127.0.0.1` exposes every service on that address to every sandbox allowed to reach it, so operators should list the narrowest ranges possible. UDP and non-proxied protocols remain unsupported.
