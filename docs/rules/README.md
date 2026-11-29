# Engineering Rules

Mandatory repository conventions and invariants for human contributors and AI coding agents working in `fleet`.

## Documents

- [architecture-boundaries.md](./architecture-boundaries.md) — Crate dependency DAG, trait ports, CLI/API thinness, and `unsafe` isolation rules.
- [rust-and-quality.md](./rust-and-quality.md) — Rust 2024 coding standards, error handling, formatting, linting, testing tiers, and Nix reproducibility.
- [security-and-isolation.md](./security-and-isolation.md) — Non-negotiable security invariants for untrusted guest execution, egress filtering, secret injection, and filesystem isolation.
