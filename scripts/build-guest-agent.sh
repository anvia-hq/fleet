#!/usr/bin/env bash
set -euo pipefail

# Builds a static Linux musl `fleet-agent` binary for injection into microVM rootfs.
# Uses native cargo on Linux (or Docker on macOS) and writes `<target>/guest/fleet-agent`
# (or `FLEET_GUEST_OUT` if set).

REPO_ROOT="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/target}"
DEFAULT_OUT="${TARGET_DIR}/guest/fleet-agent"
OUT_PATH="${FLEET_GUEST_OUT:-${DEFAULT_OUT}}"
OUT_DIR="$(dirname -- "${OUT_PATH}")"
OUT_NAME="$(basename -- "${OUT_PATH}")"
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

mkdir -p -- "${OUT_DIR}"
OUT_DIR="$(cd -- "${OUT_DIR}" && pwd -P)"
OUT_PATH="${OUT_DIR}/${OUT_NAME}"

if [[ "$(uname -s)" == "Linux" ]]; then
  cd "${REPO_ROOT}"
  if command -v rustup >/dev/null 2>&1; then
    rustup target add "${RUST_TARGET}" >/dev/null 2>&1 || true
  fi
  cargo build --release --target "${RUST_TARGET}" -p fleet-agent --bin fleet-agent
  install -m 0755 -- "${TARGET_DIR}/${RUST_TARGET}/release/fleet-agent" "${OUT_PATH}"
else
  DOCKER_OUT_DIR="${REPO_ROOT}/target/guest"
  mkdir -p -- "${DOCKER_OUT_DIR}"
  DOCKER_OUT_DIR="$(cd -- "${DOCKER_OUT_DIR}" && pwd -P)"
  DOCKER_OUT="${DOCKER_OUT_DIR}/fleet-agent"
  docker run --rm --platform "${DOCKER_PLATFORM}" \
    -v "${REPO_ROOT}:/work" \
    -v "fleet-cargo-cache:/usr/local/cargo/registry" \
    -v "fleet-guest-target:/work/target-guest" \
    -w /work \
    -e "RUST_TARGET=${RUST_TARGET}" \
    rust:1.86-alpine \
    sh -eu -c '
      apk add --no-cache musl-dev >/dev/null
      CARGO_TARGET_DIR=/work/target-guest cargo build --release --target "${RUST_TARGET}" -p fleet-agent --bin fleet-agent
      cp "/work/target-guest/${RUST_TARGET}/release/fleet-agent" /work/target/guest/fleet-agent
      chmod 0755 /work/target/guest/fleet-agent
    '
  if [[ "${OUT_PATH}" != "${DOCKER_OUT}" ]]; then
    install -m 0755 -- "${DOCKER_OUT}" "${OUT_PATH}"
  fi
fi

if command -v file >/dev/null 2>&1; then
  FILE_DESC="$(file -- "${OUT_PATH}")"
  echo "${FILE_DESC}"
  if [[ "${FILE_DESC}" != *"statically linked"* && "${FILE_DESC}" != *"static-pie linked"* ]]; then
    echo "ERROR: expected statically linked Linux ELF binary at ${OUT_PATH}" >&2
    exit 1
  fi
fi

ls -lh -- "${OUT_PATH}"
