# 0006: Host-mediated egress proxy and placeholder-based secret injection

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0001: Layered Cargo workspace architecture](./0001-layered-cargo-workspace-architecture.md), [0003: Versioned vsock guest control plane](./0003-vsock-versioned-guest-control-plane.md)

## Context

Autonomous coding agents regularly run untrusted third-party build scripts, package installers (`npm`, `cargo`, `pip`), and LLM-generated code inside sandboxes. These workloads often need outbound access to package registries, git hosts, or APIs requiring credentials—yet passing real API keys or tokens into guest environment variables or files exposes them to trivial exfiltration via prompt injection or malicious dependencies.

Additionally, workloads inside a microVM must not be able to pivot into the host's local network, loopback services, or cloud metadata endpoints (SSRF / DNS rebinding).

## Decision

1. **Mediate all guest outbound network traffic on the host (`fleet-net`)** without requiring host root privileges:
   - Default network policy is **deny-by-default** or explicit domain allowlist (configurable per workspace/sandbox profile).
   - Resolve DNS on the host and **block loopback, RFC1918 private ranges, link-local, and cloud metadata CIDRs (`169.254.169.254`, etc.) after DNS resolution** to defeat SSRF and DNS rebinding.
2. **Implement placeholder-based secret injection at the host proxy boundary:**
   - Never place raw secret values into guest environment variables, rootfs files, or VM memory.
   - Inject deterministic opaque placeholders (e.g. `__FLEET_SECRET_<id>__`) into the guest environment.
   - Mount an ephemeral per-sandbox CA certificate into the guest trust store so the host proxy can terminate HTTPS, verify the destination host matches the secret's explicit allowlist, and substitute the real secret into outbound headers/auth only on permitted requests.

## Alternatives Considered

- **Injecting raw secrets as guest environment variables:** Simple, but any command or compromised dependency inside the sandbox can run `env` or `curl` and immediately exfiltrate credentials.
- **Host kernel `iptables`/`nftables` + TAP bridges:** Requires root/CAP_NET_ADMIN on Linux and doesn't port cleanly to macOS.
- **Disabling networking completely for all sandboxes:** Safe (and still supported as an explicit `--net=none` mode), but impractical for coding agents that must fetch packages or interact with APIs.

## Consequences

- **Positive:** Strong protection against credential theft, prompt-injection exfiltration, and local/metadata SSRF; identical policy enforcement on macOS and Linux without root.
- **Negative / Trade-offs:** TLS interception requires injecting the ephemeral CA into standard trust locations (`SSL_CERT_FILE`, `NODE_EXTRA_CA_CERTS`, `CARGO_HTTP_CAINFO`, etc.) and won't work transparently for tools that strictly pin external certificates unless explicitly configured.
