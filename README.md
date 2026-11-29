# fleet

Basic Rust HTTP service, with a Nix flake for a reproducible dev shell and build.

## Layout

```
src/lib.rs        router + handlers (testable, no I/O)
src/main.rs       binary: binds a port, serves the router
tests/api.rs      integration tests over the router
flake.nix         devShell (rustc, cargo, clippy, rustfmt, rust-analyzer) + package
```

## Endpoints

| Path      | Response                            |
| --------- | ----------------------------------- |
| `GET /`   | `{"name":"fleet","version":"0.1.0"}` |
| `GET /health` | `{"status":"ok"}`               |

## Run

With Nix (recommended, no toolchain setup):

```sh
nix develop                 # or: direnv allow, then cd in
cargo run                   # http://0.0.0.0:8080
PORT=9000 cargo run          # override the port
```

With an existing Rust toolchain:

```sh
cargo run
```

## Check

```sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## Build

```sh
nix build          # ./result/bin/fleet
nix run            # build + run
```

The dev shell pins rust from `nixos-unstable`; the flake's `packages.default` builds the
same sources with `buildRustPackage` against the committed `Cargo.lock`.
