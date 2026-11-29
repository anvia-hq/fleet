#!/usr/bin/env bash
set -euo pipefail

# Packages compiled `fleet` host binaries + static Linux `fleet-agent` into a
# versioned tarball and matching `.sha256` checksum under `dist/`.
#
# Usage: ./scripts/package-release.sh [debug|release]
# Env:
#   FLEET_VERSION     Version label (default: version from Cargo.toml)
#   FLEET_GUEST_ARCH  Guest agent arch label override (arm64|x86_64)
#   FLEET_DIST_DIR    Output directory (default: <repo>/dist)

REPO_ROOT="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/target}"
PROFILE="${1:-release}"

case "${PROFILE}" in
  debug|release) ;;
  *)
    echo "Usage: $0 [debug|release]" >&2
    exit 1
    ;;
esac

RAW_VERSION="${FLEET_VERSION:-}"
if [[ -z "${RAW_VERSION}" ]]; then
  RAW_VERSION="$(awk -F'"' '/^version = / { print $2; exit }' "${REPO_ROOT}/Cargo.toml")"
fi
VERSION="${RAW_VERSION#v}"
if [[ -z "${VERSION}" || ! "${VERSION}" =~ ^[0-9A-Za-z._-]+$ || "${VERSION}" == *".."* ]]; then
  echo "ERROR: invalid FLEET_VERSION '${RAW_VERSION}'" >&2
  exit 1
fi

UNAME_S="$(uname -s)"
case "${UNAME_S}" in
  Linux)  OS_LABEL="linux" ;;
  Darwin) OS_LABEL="darwin" ;;
  *)
    echo "ERROR: unsupported OS '${UNAME_S}'" >&2
    exit 1
    ;;
esac

UNAME_M="$(uname -m)"
case "${UNAME_M}" in
  aarch64|arm64)
    if [[ "${OS_LABEL}" == "darwin" ]]; then
      ARCH_LABEL="arm64"
    else
      ARCH_LABEL="aarch64"
    fi
    DEFAULT_GUEST_ARCH="arm64"
    ;;
  x86_64|amd64)
    ARCH_LABEL="x86_64"
    DEFAULT_GUEST_ARCH="x86_64"
    ;;
  *)
    echo "ERROR: unsupported architecture '${UNAME_M}'" >&2
    exit 1
    ;;
esac

RAW_GUEST_ARCH="${FLEET_GUEST_ARCH:-${DEFAULT_GUEST_ARCH}}"
case "${RAW_GUEST_ARCH}" in
  arm64|aarch64) GUEST_ARCH="arm64" ;;
  x86_64|amd64)  GUEST_ARCH="x86_64" ;;
  *)
    echo "ERROR: unsupported FLEET_GUEST_ARCH '${RAW_GUEST_ARCH}'" >&2
    exit 1
    ;;
esac

BIN_DIR="${TARGET_DIR}/${PROFILE}"
AGENT_BIN="${TARGET_DIR}/guest/fleet-agent"
DIST_DIR="${FLEET_DIST_DIR:-${REPO_ROOT}/dist}"

for bin in fleet fleet-shim fleet-server fleet-mcp; do
  if [[ ! -x "${BIN_DIR}/${bin}" ]]; then
    echo "ERROR: missing built binary: ${BIN_DIR}/${bin}" >&2
    if [[ "${PROFILE}" == "release" ]]; then
      echo "Build the workspace first: cargo build --release -p fleet-cli -p fleet-shim -p fleet-server -p fleet-mcp" >&2
    else
      echo "Build the workspace first: cargo build -p fleet-cli -p fleet-shim -p fleet-server -p fleet-mcp" >&2
    fi
    exit 1
  fi
done

if [[ ! -f "${AGENT_BIN}" ]]; then
  echo "ERROR: missing static Linux guest agent: ${AGENT_BIN}" >&2
  echo "Run ./scripts/build-guest-agent.sh first." >&2
  exit 1
fi

mkdir -p -- "${DIST_DIR}"
DIST_DIR="$(cd -- "${DIST_DIR}" && pwd -P)"

STAGE_DIR="$(mktemp -d "${TMPDIR:-/tmp}/fleet-pkg.XXXXXX")"
cleanup() {
  rm -rf -- "${STAGE_DIR}"
}
trap cleanup EXIT

PKG_NAME="fleet-${VERSION}-${OS_LABEL}-${ARCH_LABEL}"
PKG_ROOT="${STAGE_DIR}/${PKG_NAME}"
mkdir -p -- "${PKG_ROOT}/bin"

install -m 0755 -- "${BIN_DIR}/fleet" "${PKG_ROOT}/bin/fleet"
install -m 0755 -- "${BIN_DIR}/fleet-shim" "${PKG_ROOT}/bin/fleet-shim"
install -m 0755 -- "${BIN_DIR}/fleet-server" "${PKG_ROOT}/bin/fleet-server"
install -m 0755 -- "${BIN_DIR}/fleet-mcp" "${PKG_ROOT}/bin/fleet-mcp"
install -m 0755 -- "${AGENT_BIN}" "${PKG_ROOT}/bin/fleet-agent-linux-${GUEST_ARCH}"
install -m 0644 -- "${REPO_ROOT}/README.md" "${PKG_ROOT}/README.md"

if [[ "${OS_LABEL}" == "darwin" && -f "${REPO_ROOT}/entitlements/hypervisor.plist" ]]; then
  mkdir -p -- "${PKG_ROOT}/entitlements"
  install -m 0644 -- "${REPO_ROOT}/entitlements/hypervisor.plist" "${PKG_ROOT}/entitlements/hypervisor.plist"
fi

ARCHIVE_NAME="${PKG_NAME}.tar.gz"
ARCHIVE_PATH="${DIST_DIR}/${ARCHIVE_NAME}"
CHECKSUM_PATH="${DIST_DIR}/${ARCHIVE_NAME}.sha256"

COPYFILE_DISABLE=1 tar -C "${STAGE_DIR}" -czf "${ARCHIVE_PATH}" "${PKG_NAME}"

(
  cd -- "${DIST_DIR}"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${ARCHIVE_NAME}" > "${ARCHIVE_NAME}.sha256"
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "${ARCHIVE_NAME}" > "${ARCHIVE_NAME}.sha256"
  else
    echo "ERROR: neither sha256sum nor shasum found." >&2
    exit 1
  fi
)

echo "Packaged release archive: ${ARCHIVE_PATH}"
cat -- "${CHECKSUM_PATH}"
