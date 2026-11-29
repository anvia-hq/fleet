#!/usr/bin/env bash
set -euo pipefail

# Builds a static Linux musl `fleet-agent` binary for injection into libkrun microVM rootfs.
# Uses Docker on macOS (or native cargo on Linux) and writes `target/guest/fleet-agent`.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${REPO_ROOT}/target/guest"
ARCH="${FLEET_GUEST_ARCH:-$(uname -m)}"

case "${ARCH}" in
  arm64|aarch64)
    RUST_TARGET="aarch64-unknown-linux-musl"
    DOCKER_PLATFORM="linux/arm64"
    ;;
  x86_64|amd64)
    RUST_TARGET="x86_64-unknown-linux-musl"
    DOCKER_PLATFORM="linux/amd64"
    ;;
  *)
    echo "Unsupported guest architecture: ${ARCH}" >&2
    exit 1
    ;;
esac

mkdir -p "${OUT_DIR}"

if [[ "$(uname -s)" == "Linux" ]]; then
  cd "${REPO_ROOT}"
  rustup target add "${RUST_TARGET}" >/dev/null 2>&1 || true
  cargo build --release --target "${RUST_TARGET}" -p fleet-agent --bin fleet-agent
  cp "${REPO_ROOT}/target/${RUST_TARGET}/release/fleet-agent" "${OUT_DIR}/fleet-agent"
else
  docker run --rm --platform "${DOCKER_PLATFORM}" \
    -v "${REPO_ROOT}:/work" \
    -v "fleet-cargo-cache:/usr/local/cargo/registry" \
    -v "fleet-guest-target:/work/target-guest" \
    -w /work \
    rust:1.86-alpine \
    sh -eu -c "
      apk add --no-cache musl-dev >/dev/null
      CARGO_TARGET_DIR=/work/target-guest cargo build --release --target ${RUST_TARGET} -p fleet-agent --bin fleet-agent
      cp /work/target-guest/${RUST_TARGET}/release/fleet-agent /work/target/guest/fleet-agent
      chmod 0755 /work/target/guest/fleet-agent
    "
fi

ls -lh "${OUT_DIR}/fleet-agent"
