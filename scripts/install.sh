#!/bin/sh
# Installs the latest fleet release for this machine.
#
#   curl -fsSL https://raw.githubusercontent.com/anvia-hq/fleet/main/scripts/install.sh | sh
#
# Environment:
#   FLEET_VERSION       Release to install, e.g. 0.1.0 or v0.1.0 (default: latest release)
#   FLEET_INSTALL_DIR   Install prefix (default: $HOME/.local/fleet); binaries go in <prefix>/bin
#   FLEET_DOWNLOAD_BASE Override the download base URL (for mirrors and testing)
#
# The archive's bin/ directory is installed as a unit: `fleet` finds `fleet-shim` and the
# guest agent next to itself, so the files must stay together.

set -eu

REPO="anvia-hq/fleet"

say() { printf '%s\n' "$*"; }
fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

need() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

detect_platform() {
  os="$(uname -s)"
  arch="$(uname -m)"
  case "${os}:${arch}" in
    Darwin:arm64) echo "darwin-arm64" ;;
    Linux:x86_64 | Linux:amd64) echo "linux-x86_64" ;;
    Linux:aarch64 | Linux:arm64) echo "linux-aarch64" ;;
    Darwin:*) fail "unsupported Mac: fleet requires Apple Silicon (arm64), found ${arch}" ;;
    *) fail "unsupported platform ${os}/${arch}; fleet supports macOS (Apple Silicon) and Linux (x86_64, aarch64)" ;;
  esac
}

latest_version() {
  final_url="$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")" ||
    fail "could not reach GitHub to find the latest release"
  tag="${final_url##*/}"
  case "${tag}" in
    v[0-9]*) echo "${tag#v}" ;;
    *) fail "no published release found at https://github.com/${REPO}/releases" ;;
  esac
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d ' ' -f 1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | cut -d ' ' -f 1
  else
    fail "need sha256sum or shasum to verify the download"
  fi
}

need curl
need tar
need uname

PLATFORM="$(detect_platform)"

VERSION="${FLEET_VERSION:-}"
if [ -z "${VERSION}" ]; then
  VERSION="$(latest_version)"
fi
VERSION="${VERSION#v}"
case "${VERSION}" in
  *[!0-9A-Za-z._-]* | "" | *..*) fail "invalid version: ${VERSION}" ;;
esac

INSTALL_DIR="${FLEET_INSTALL_DIR:-${HOME}/.local/fleet}"
while [ "${INSTALL_DIR%/}" != "${INSTALL_DIR}" ]; do
  INSTALL_DIR="${INSTALL_DIR%/}"
done
case "${INSTALL_DIR}" in
  "" | "." | "..") fail "refusing to install into '${FLEET_INSTALL_DIR:-}'; set FLEET_INSTALL_DIR to a dedicated directory" ;;
esac
BASE_URL="${FLEET_DOWNLOAD_BASE:-https://github.com/${REPO}/releases/download/v${VERSION}}"
ARCHIVE="fleet-${VERSION}-${PLATFORM}.tar.gz"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/fleet-install.XXXXXX")"
cleanup() { rm -rf "${WORK_DIR}"; }
trap cleanup EXIT INT TERM

say "Installing fleet ${VERSION} (${PLATFORM}) to ${INSTALL_DIR}"

curl -fsSL -o "${WORK_DIR}/${ARCHIVE}" "${BASE_URL}/${ARCHIVE}" ||
  fail "download failed: ${BASE_URL}/${ARCHIVE}"
curl -fsSL -o "${WORK_DIR}/SHA256SUMS" "${BASE_URL}/SHA256SUMS" ||
  fail "download failed: ${BASE_URL}/SHA256SUMS"

expected="$(awk -v name="${ARCHIVE}" '$2 == name { print $1; exit }' "${WORK_DIR}/SHA256SUMS")"
[ -n "${expected}" ] || fail "${ARCHIVE} is not listed in SHA256SUMS"
actual="$(sha256_of "${WORK_DIR}/${ARCHIVE}")"
[ "${expected}" = "${actual}" ] || fail "checksum mismatch for ${ARCHIVE} (expected ${expected}, got ${actual})"
say "Checksum verified."

tar -xzf "${WORK_DIR}/${ARCHIVE}" -C "${WORK_DIR}"
SRC_BIN="${WORK_DIR}/fleet-${VERSION}-${PLATFORM}/bin"
[ -x "${SRC_BIN}/fleet" ] || fail "archive is missing bin/fleet"

mkdir -p "${INSTALL_DIR}"
rm -rf "${INSTALL_DIR:?}/bin"
cp -R "${SRC_BIN}" "${INSTALL_DIR}/bin"

say ""
say "Installed: ${INSTALL_DIR}/bin"
say ""

case ":${PATH}:" in
  *":${INSTALL_DIR}/bin:"*) ;;
  *)
    say "Add fleet to your PATH (put this in your shell profile):"
    say "  export PATH=\"${INSTALL_DIR}/bin:\$PATH\""
    say ""
    ;;
esac

case "${PLATFORM}" in
  darwin-*)
    if command -v brew >/dev/null 2>&1; then
      if ! brew list libkrun >/dev/null 2>&1; then
        say "fleet needs libkrun on macOS. Install it with:"
        say "  brew install libkrun"
        say ""
      fi
    else
      say "fleet needs libkrun on macOS. Install Homebrew (https://brew.sh), then run:"
      say "  brew install libkrun"
      say ""
    fi
    say "Then select the real VM backend (fleet defaults to a mock backend that does not boot VMs):"
    say "  export FLEET_DRIVER=libkrun"
    ;;
  *)
    say "On Linux, fleet uses Firecracker. You supply the Firecracker binary, an uncompressed"
    say "kernel, and an ext4 rootfs; see the Install section of the README for the variables:"
    say "  export FLEET_DRIVER=firecracker"
    ;;
esac
say ""
say "Check the install with: fleet info --json"
