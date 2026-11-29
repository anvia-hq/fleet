# Rust and Quality Standards

## Toolchain & Formatting

- **Edition / MSRV:** Rust `2024` edition, MSRV `1.85` (or newer pinned in `flake.nix` and `Cargo.toml`).
- **Formatting:** Respect `rustfmt.toml` (`max_width = 100`, `edition = "2024"`). Always verify with `cargo fmt --all -- --check`.
- **Linting:** `cargo clippy --all-targets -- -D warnings` must pass cleanly with zero warnings.
- **Reproducibility:** Keep `flake.nix` updated when adding native build inputs (`libkrun`, `sqlite`, `musl` cross targets, guest kernel assets) so `nix develop` remains the canonical reproducible environment on macOS and Linux.

## Error Handling & Panics

- **No `.unwrap()` or `.expect()` in production library/binary code** (matches `[lints.clippy] unwrap_used = "warn"`). Propagate typed errors cleanly; `.expect("...")` is acceptable only in tests or documented compile-time invariants.
- **Typed domain/library errors:** Use structured enums (e.g. `thiserror`) in `fleet-core`, `fleet-engine`, and driver crates so callers (CLI exit codes, future HTTP status mapping, and agent `--json` errors) can classify errors deterministically.
- **Context at boundaries:** Convert errors to user/agent-actionable messages (and structured error codes in `--json` mode) at the `fleet-cli` / `fleet-server` edge.

## Concurrency & State Safety

- Never block Tokio worker threads with long synchronous filesystem/FFI operations; use `tokio::task::spawn_blocking` for blocking syscalls (SQLite, `clonefile`, image extraction, FFI).
- All writes to the content-addressed store must be atomic (write to temporary path in the same filesystem → `fsync` → atomic `rename`).
- Database schema changes in `fleet-engine` / SQLite must use versioned, forward-only migrations.

## Testing Strategy

Maintain a fast, layered test pyramid so contributors can verify changes without needing root or nested virtualization:

1. **Unit tests (`cargo test --lib`):**
   - Cover `fleet-core` state transitions, policy validation, path sanitization, and `fleet-proto` framing/versioning. Must run in milliseconds on any host.
2. **Engine integration tests with `MockVmDriver`:**
   - Exercise full `FleetEngine` lifecycle (`create`, `exec`, `snapshot`, `fork`, `reap`, concurrent SQLite WAL access, TTL expiration) deterministically in CI without KVM/HVF.
3. **Hardware-virtualization integration tests (explicitly gated):**
   - Real `libkrun` / `fleet-shim` / `fleet-agent` boot, `vsock` exec, CoW snapshot timing, and egress proxy tests—run locally on macOS Apple Silicon / Linux KVM hosts and dedicated hardware-capable CI runners.
4. **Behavioral proof over brittle assertions:**
   - Assert real behavioral outcomes (exit codes, state transitions, filesystem isolation, SSRF blocks, secret non-leakage) rather than exact prose strings or internal struct layouts.
