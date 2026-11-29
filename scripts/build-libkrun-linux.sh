#!/usr/bin/env bash
set -euo pipefail

# Builds `fleet`, `fleet-server`, `fleet-mcp`, `fleet-shim` (with `libkrun`), and the static Linux musl
# `fleet-agent` on Linux hosts with `libkrun` + `libkrunfw` installed.
#
# Usage: ./scripts/build-libkrun-linux.sh [debug|release]

REPO_ROOT="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/target}"
PROFILE="${1:-debug}"

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "ERROR: build-libkrun-linux.sh is for Linux hosts. On macOS, use ./scripts/build-libkrun-macos.sh." >&2
  exit 1
fi

case "${PROFILE}" in
  debug|release) ;;
  *)
    echo "Usage: $0 [debug|release]" >&2
    exit 1
    ;;
esac

ARCH="$(uname -m)"
case "${ARCH}" in
  aarch64|arm64)
    GUEST_ARCH="arm64"
    MULTIARCH_LIB_DIR="/usr/lib/aarch64-linux-gnu"
    ;;
  x86_64|amd64)
    GUEST_ARCH="x86_64"
    MULTIARCH_LIB_DIR="/usr/lib/x86_64-linux-gnu"
    ;;
  *)
    echo "ERROR: unsupported Linux architecture: ${ARCH}" >&2
    exit 1
    ;;
esac

LIBKRUN_FOUND=""
SEARCH_DIRS=()
if [[ -n "${FLEET_LIBKRUN_LIB_DIR:-}" ]]; then
  SEARCH_DIRS+=("${FLEET_LIBKRUN_LIB_DIR}")
fi
SEARCH_DIRS+=(
  /usr/local/lib64
  /usr/local/lib
  /usr/lib64
  "${MULTIARCH_LIB_DIR}"
  /usr/lib
)

for dir in "${SEARCH_DIRS[@]}"; do
  if [[ -f "${dir}/libkrun.so" ]]; then
    LIBKRUN_FOUND="${dir}"
    break
  fi
done

if [[ -z "${LIBKRUN_FOUND}" ]]; then
  echo "ERROR: libkrun.so not found in standard library paths." >&2
  echo "Install libkrun + libkrunfw (or set FLEET_LIBKRUN_LIB_DIR=/path/to/lib) and retry." >&2
  exit 1
fi

echo "Found libkrun.so in ${LIBKRUN_FOUND}"
export FLEET_LIBKRUN_LIB_DIR="${LIBKRUN_FOUND}"

cd "${REPO_ROOT}"

if [[ "${PROFILE}" == "release" ]]; then
  cargo build --release -p fleet-cli -p fleet-server -p fleet-mcp
  cargo build --release -p fleet-shim --features libkrun
  BIN_DIR="${TARGET_DIR}/release"
else
  cargo build -p fleet-cli -p fleet-server -p fleet-mcp
  cargo build -p fleet-shim --features libkrun
  BIN_DIR="${TARGET_DIR}/debug"
fi

AGENT_OUT="${TARGET_DIR}/guest/fleet-agent"
FLEET_GUEST_ARCH="${GUEST_ARCH}" FLEET_GUEST_OUT="${AGENT_OUT}" "${REPO_ROOT}/scripts/build-guest-agent.sh"

install -m 0755 -- "${AGENT_OUT}" "${BIN_DIR}/fleet-agent-linux-${GUEST_ARCH}"

if [[ ! -r /dev/kvm || ! -w /dev/kvm ]]; then
  echo "WARNING: /dev/kvm is missing or not readable/writable by the current user." >&2
  echo "         MicroVM boot on Linux requires KVM access (e.g. membership in the 'kvm' group)." >&2
fi

echo "Built Linux libkrun binaries in ${BIN_DIR}:"
ls -lh -- \
  "${BIN_DIR}/fleet" \
  "${BIN_DIR}/fleet-shim" \
  "${BIN_DIR}/fleet-server" \
  "${BIN_DIR}/fleet-mcp" \
  "${BIN_DIR}/fleet-agent-linux-${GUEST_ARCH}"
