#!/bin/sh
# Installs the latest fleet release for this machine.
#
#   curl -fsSL https://raw.githubusercontent.com/anvia-hq/fleet/main/scripts/install.sh | sh
#
# Environment:
#   FLEET_VERSION        Release to install, e.g. 0.1.0 or v0.1.0 (default: latest release)
#   FLEET_INSTALL_DIR    Directory dedicated to fleet (default: $HOME/.local/fleet); relative
#                        paths resolve against the current directory. Binaries are installed to
#                        <dir>/bin. The installer only replaces a <dir>/bin that it created and
#                        that still holds only the files it installed; anything else is refused.
#   FLEET_DOWNLOAD_BASE  Override the download base URL (mirrors and testing; relaxes HTTPS-only)
#
# All logic lives in main(), invoked on the last line, so a truncated `curl | sh` is a parse
# error and never runs a partial script. The `bin/` directory is installed as a unit: `fleet`
# finds `fleet-shim` and the guest agent next to itself.

set -eu

REPO="anvia-hq/fleet"
MARKER=".fleet-install"
WORK_DIR=""
STAGE_DIR=""

say() { printf '%s\n' "$*"; }
fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

cleanup() {
  if [ -n "${WORK_DIR}" ]; then rm -rf "${WORK_DIR}"; fi
  if [ -n "${STAGE_DIR}" ]; then rm -rf "${STAGE_DIR}"; fi
}

need() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

# HTTPS-only with TLS 1.2+, unless the operator explicitly overrides the download base.
fetch() {
  if [ -n "${FLEET_DOWNLOAD_BASE:-}" ]; then
    curl -fsSL "$@"
  else
    curl -fsSL --proto '=https' --proto-redir '=https' --tlsv1.2 "$@"
  fi
}

detect_platform() {
  os="$(uname -s)"
  arch="$(uname -m)"
  case "${os}:${arch}" in
    Darwin:arm64) echo "darwin-arm64" ;;
    Darwin:x86_64)
      # A Rosetta terminal on Apple Silicon reports x86_64; arm64 binaries still run natively.
      if [ "$(sysctl -n hw.optional.arm64 2>/dev/null || echo 0)" = "1" ]; then
        echo "darwin-arm64"
      else
        fail "unsupported Mac: fleet requires Apple Silicon (arm64); this is an Intel Mac"
      fi
      ;;
    Linux:x86_64 | Linux:amd64) echo "linux-x86_64" ;;
    Linux:aarch64 | Linux:arm64) echo "linux-aarch64" ;;
    *) fail "unsupported platform ${os}/${arch}; fleet supports macOS (Apple Silicon) and Linux (x86_64, aarch64)" ;;
  esac
}

latest_version() {
  final_url="$(fetch -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")" ||
    fail "could not reach GitHub to find the latest release"
  tag="${final_url##*/}"
  case "${tag}" in
    v[0-9]*) echo "${tag#v}" ;;
    *) fail "no published release found at https://github.com/${REPO}/releases" ;;
  esac
}

resolve_install_dir() {
  dir="${FLEET_INSTALL_DIR:-}"
  if [ -z "${dir}" ]; then
    [ -n "${HOME:-}" ] || fail "HOME is not set; set FLEET_INSTALL_DIR to an absolute path"
    dir="${HOME}/.local/fleet"
  fi
  case "${dir}" in
    "~"*) fail "FLEET_INSTALL_DIR must be an absolute path; write \$HOME instead of ~" ;;
    /*) ;;
    *) dir="${PWD}/${dir}" ;;
  esac
  while [ "${dir%/}" != "${dir}" ]; do
    dir="${dir%/}"
  done
  [ -n "${dir}" ] || fail "refusing to install into /; set FLEET_INSTALL_DIR to a dedicated directory"
  echo "${dir}"
}

# True when every entry in $1 is the marker or a file the installer recorded in the marker.
bin_is_ours() {
  dir="$1"
  [ ! -L "${dir}" ] || return 1
  [ -f "${dir}/${MARKER}" ] || return 1
  for entry in "${dir}"/* "${dir}"/.[!.]*; do
    if [ ! -e "${entry}" ] && [ ! -L "${entry}" ]; then continue; fi
    name="${entry##*/}"
    if [ "${name}" = "${MARKER}" ]; then continue; fi
    grep -qxF -- "${name}" "${dir}/${MARKER}" || return 1
  done
  return 0
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{ print $1 }'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{ print $1 }'
  else
    fail "need sha256sum or shasum to verify the download"
  fi
}

print_next_steps() {
  platform="$1"
  bin_dir="$2"

  case ":${PATH}:" in
    *":${bin_dir}:"*) ;;
    *)
      say "Add fleet to your PATH (put this in your shell profile):"
      case "$(basename "${SHELL:-sh}")" in
        fish) say "  fish_add_path \"${bin_dir}\"" ;;
        *) say "  export PATH=\"${bin_dir}:\$PATH\"" ;;
      esac
      say ""
      ;;
  esac

  case "${platform}" in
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
}

main() {
  need curl
  need tar
  need uname
  need mktemp

  PLATFORM="$(detect_platform)" || exit 1

  if [ "$(uname -s)" = "Linux" ] && command -v ldd >/dev/null 2>&1 &&
    ldd --version 2>&1 | grep -qi musl; then
    fail "this system uses musl libc (for example Alpine); fleet release binaries require glibc"
  fi

  VERSION="${FLEET_VERSION:-}"
  if [ -z "${VERSION}" ]; then
    VERSION="$(latest_version)" || exit 1
  fi
  VERSION="${VERSION#v}"
  case "${VERSION}" in
    *[!0-9A-Za-z._-]* | "" | *..*) fail "invalid version: ${VERSION}" ;;
  esac

  INSTALL_DIR="$(resolve_install_dir)" || exit 1
  BIN_DIR="${INSTALL_DIR}/bin"

  # Validate the destination before downloading anything.
  mkdir -p -- "${INSTALL_DIR}" 2>/dev/null || fail "cannot create ${INSTALL_DIR}"
  if [ ! -d "${INSTALL_DIR}" ] || [ ! -w "${INSTALL_DIR}" ]; then
    fail "${INSTALL_DIR} is not a writable directory"
  fi
  if [ -e "${BIN_DIR}" ] || [ -L "${BIN_DIR}" ]; then
    if [ -f "${BIN_DIR}/${MARKER}" ]; then
      bin_is_ours "${BIN_DIR}" ||
        fail "${BIN_DIR} contains files that this installer did not put there; set FLEET_INSTALL_DIR to a dedicated directory (default: \$HOME/.local/fleet)"
    elif [ -d "${BIN_DIR}" ] && [ ! -L "${BIN_DIR}" ] && [ -z "$(ls -A "${BIN_DIR}")" ]; then
      : # an empty bin/ is safe to adopt
    else
      fail "${BIN_DIR} exists and was not created by this installer; set FLEET_INSTALL_DIR to a dedicated directory (default: \$HOME/.local/fleet)"
    fi
  fi

  base_url="${FLEET_DOWNLOAD_BASE:-https://github.com/${REPO}/releases/download/v${VERSION}}"
  archive="fleet-${VERSION}-${PLATFORM}.tar.gz"

  WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/fleet-install.XXXXXX")" || fail "could not create a temporary directory"
  trap cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM

  say "Installing fleet ${VERSION} (${PLATFORM}) to ${INSTALL_DIR}"

  fetch -o "${WORK_DIR}/${archive}" "${base_url}/${archive}" || fail "download failed: ${base_url}/${archive}"
  fetch -o "${WORK_DIR}/SHA256SUMS" "${base_url}/SHA256SUMS" || fail "download failed: ${base_url}/SHA256SUMS"

  expected="$(awk -v name="${archive}" '$2 == name { print tolower($1); exit }' "${WORK_DIR}/SHA256SUMS")"
  [ -n "${expected}" ] || fail "${archive} is not listed in SHA256SUMS"
  actual="$(sha256_of "${WORK_DIR}/${archive}")" || exit 1
  [ "${expected}" = "${actual}" ] || fail "checksum mismatch for ${archive} (expected ${expected}, got ${actual})"
  say "Checksum verified."

  tar -xzf "${WORK_DIR}/${archive}" -C "${WORK_DIR}" || fail "could not extract ${archive}"
  src_bin="${WORK_DIR}/fleet-${VERSION}-${PLATFORM}/bin"
  [ -x "${src_bin}/fleet" ] || fail "archive is missing bin/fleet"

  # Stage next to the destination (same filesystem), prove it runs, then swap it in.
  STAGE_DIR="${INSTALL_DIR}/.bin.new.$$"
  rm -rf -- "${STAGE_DIR}"
  cp -R "${src_bin}" "${STAGE_DIR}" || fail "could not copy files into ${INSTALL_DIR}"
  {
    printf '# fleet %s\n' "${VERSION}"
    for entry in "${STAGE_DIR}"/*; do printf '%s\n' "${entry##*/}"; done
  } >"${STAGE_DIR}/${MARKER}"
  if ! smoke_output="$("${STAGE_DIR}/fleet" --version 2>&1)"; then
    fail "the downloaded fleet binary does not run on this system; nothing was installed. Output: ${smoke_output} (on Linux an older glibc is a common cause; a noexec mount is another)"
  fi

  old_dir="${INSTALL_DIR}/.bin.old.$$"
  if [ -e "${BIN_DIR}" ] || [ -L "${BIN_DIR}" ]; then
    if [ -f "${BIN_DIR}/${MARKER}" ]; then
      # Re-check right before the swap: bin/ may have changed during the download.
      bin_is_ours "${BIN_DIR}" ||
        fail "${BIN_DIR} changed during the download and now holds files this installer did not put there; nothing was replaced"
      mv -- "${BIN_DIR}" "${old_dir}" || fail "could not replace the existing install in ${BIN_DIR}"
    else
      rmdir -- "${BIN_DIR}" || fail "could not replace the empty directory ${BIN_DIR}"
    fi
  fi
  if ! mv -- "${STAGE_DIR}" "${BIN_DIR}"; then
    if [ -e "${old_dir}" ]; then
      mv -- "${old_dir}" "${BIN_DIR}" ||
        fail "could not move the new install into place, and the previous install is saved at ${old_dir}"
    fi
    fail "could not move the new install into place"
  fi
  STAGE_DIR=""
  rm -rf -- "${old_dir}" || say "warning: could not remove ${old_dir}; you can delete it manually"

  say ""
  say "Installed: ${BIN_DIR}"
  say ""
  print_next_steps "${PLATFORM}" "${BIN_DIR}"
}

main "$@"
