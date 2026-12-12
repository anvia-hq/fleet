#!/usr/bin/env bash
set -euo pipefail

# Builds an ext4 rootfs image for the Firecracker VMM backend without requiring root
# or loop mounts (uses `mke2fs -d`). Injects the static Linux musl `fleet-agent` at
# `/sbin/fleet-agent` and ensures `/etc/fleet` exists for ephemeral CA injection.
#
# Usage:
#   ./scripts/build-firecracker-rootfs.sh \
#     --rootfs-dir <dir> \
#     --output <path.ext4> \
#     [--agent-bin <path>] \
#     [--size-mb <mb>] \
#     [--label <volume-label>]

REPO_ROOT="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${CARGO_TARGET_DIR:-${REPO_ROOT}/target}"
ROOTFS_DIR=""
OUTPUT=""
AGENT_BIN="${TARGET_DIR}/guest/fleet-agent"
SIZE_MB="512"
LABEL="fleet-rootfs"

usage() {
  cat <<'EOF'
Usage: build-firecracker-rootfs.sh --rootfs-dir <dir> --output <path.ext4> [options]

Options:
  --rootfs-dir <dir>      Source unpacked Linux rootfs directory (required)
  --output <path.ext4>    Destination ext4 image file path (required)
  --agent-bin <path>      Static Linux fleet-agent binary (default: target/guest/fleet-agent)
  --size-mb <mb>          Image size in MiB, integer >= 32 (default: 512)
  --label <label>         ext4 volume label, 1-16 chars [A-Za-z0-9._-] (default: fleet-rootfs)
  -h, --help              Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --rootfs-dir)
      [[ $# -ge 2 ]] || { echo "ERROR: --rootfs-dir requires a value" >&2; exit 1; }
      ROOTFS_DIR="$2"
      shift 2
      ;;
    --output)
      [[ $# -ge 2 ]] || { echo "ERROR: --output requires a value" >&2; exit 1; }
      OUTPUT="$2"
      shift 2
      ;;
    --agent-bin)
      [[ $# -ge 2 ]] || { echo "ERROR: --agent-bin requires a value" >&2; exit 1; }
      AGENT_BIN="$2"
      shift 2
      ;;
    --size-mb)
      [[ $# -ge 2 ]] || { echo "ERROR: --size-mb requires a value" >&2; exit 1; }
      SIZE_MB="$2"
      shift 2
      ;;
    --label)
      [[ $# -ge 2 ]] || { echo "ERROR: --label requires a value" >&2; exit 1; }
      LABEL="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "${ROOTFS_DIR}" || -z "${OUTPUT}" ]]; then
  echo "ERROR: --rootfs-dir and --output are required." >&2
  usage >&2
  exit 1
fi

if [[ ! -d "${ROOTFS_DIR}" ]]; then
  echo "ERROR: rootfs directory does not exist: ${ROOTFS_DIR}" >&2
  exit 1
fi

if [[ -d "${OUTPUT}" ]]; then
  echo "ERROR: --output must be a file path, not a directory: ${OUTPUT}" >&2
  exit 1
fi

if [[ ! -f "${AGENT_BIN}" ]]; then
  echo "ERROR: static fleet-agent binary not found: ${AGENT_BIN}" >&2
  echo "Run ./scripts/build-guest-agent.sh first or pass --agent-bin." >&2
  exit 1
fi

if [[ ! "${SIZE_MB}" =~ ^[1-9][0-9]*$ ]] || (( 10#${SIZE_MB} < 32 )); then
  echo "ERROR: --size-mb must be a positive base-10 integer >= 32 (got '${SIZE_MB}')." >&2
  exit 1
fi

if [[ ! "${LABEL}" =~ ^[A-Za-z0-9._-]{1,16}$ ]]; then
  echo "ERROR: --label must be 1-16 characters matching [A-Za-z0-9._-] (got '${LABEL}')." >&2
  exit 1
fi

MKE2FS_BIN=""
for candidate in \
  "$(command -v mke2fs 2>/dev/null || true)" \
  /sbin/mke2fs \
  /usr/sbin/mke2fs \
  /opt/homebrew/opt/e2fsprogs/sbin/mke2fs \
  /usr/local/opt/e2fsprogs/sbin/mke2fs; do
  if [[ -n "${candidate}" && -x "${candidate}" ]]; then
    MKE2FS_BIN="${candidate}"
    break
  fi
done

if [[ -z "${MKE2FS_BIN}" ]]; then
  echo "ERROR: mke2fs not found. Install e2fsprogs (apt install e2fsprogs / brew install e2fsprogs)." >&2
  exit 1
fi

OUT_DIR="$(dirname -- "${OUTPUT}")"
OUT_NAME="$(basename -- "${OUTPUT}")"
mkdir -p -- "${OUT_DIR}"
OUT_DIR="$(cd -- "${OUT_DIR}" && pwd -P)"
OUTPUT="${OUT_DIR}/${OUT_NAME}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/fleet-fc-rootfs.XXXXXX")"
TMP_IMG=""
cleanup_all() {
  if [[ -n "${TMP_IMG}" ]]; then
    rm -f -- "${TMP_IMG}"
  fi
  chmod -R u+w -- "${WORK_DIR}" 2>/dev/null || true
  rm -rf -- "${WORK_DIR}"
}
trap cleanup_all EXIT

STAGE_DIR="${WORK_DIR}/rootfs"
mkdir -p -- "${STAGE_DIR}"
cp -a -- "${ROOTFS_DIR}/." "${STAGE_DIR}/"
chmod u+w -- "${STAGE_DIR}"
STAGE_REAL="$(cd -- "${STAGE_DIR}" && pwd -P)"

assert_safe_dir_component() {
  local path="$1"
  local display="$2"
  if [[ -L "${path}" ]]; then
    echo "ERROR: refusing to follow symlink at ${display} inside rootfs." >&2
    exit 1
  fi
  if [[ -e "${path}" && ! -d "${path}" ]]; then
    echo "ERROR: expected directory at ${display} inside rootfs." >&2
    exit 1
  fi
}

# Resolve merged-usr /sbin symlink safely within STAGE_DIR without escaping staging root.
SBIN_DIR="${STAGE_DIR}/sbin"
if [[ -L "${SBIN_DIR}" ]]; then
  LINK_TARGET="$(readlink -- "${SBIN_DIR}")"
  case "${LINK_TARGET}" in
    usr/sbin|/usr/sbin)
      assert_safe_dir_component "${STAGE_DIR}/usr" "/usr"
      assert_safe_dir_component "${STAGE_DIR}/usr/sbin" "/usr/sbin"
      if [[ -d "${STAGE_DIR}/usr" ]]; then
        chmod u+w -- "${STAGE_DIR}/usr"
      fi
      SBIN_DIR="${STAGE_DIR}/usr/sbin"
      ;;
    *)
      echo "ERROR: unsupported /sbin symlink target in rootfs: ${LINK_TARGET}" >&2
      exit 1
      ;;
  esac
else
  assert_safe_dir_component "${SBIN_DIR}" "/sbin"
fi

mkdir -p -- "${SBIN_DIR}"
chmod u+w -- "${SBIN_DIR}"

SBIN_REAL="$(cd -- "${SBIN_DIR}" && pwd -P)"
if [[ "${SBIN_REAL}" != "${STAGE_REAL}/"* ]]; then
  echo "ERROR: resolved sbin directory escapes staging root: ${SBIN_REAL}" >&2
  exit 1
fi

AGENT_DEST="${SBIN_DIR}/fleet-agent"
if [[ -L "${AGENT_DEST}" ]]; then
  rm -f -- "${AGENT_DEST}"
elif [[ -d "${AGENT_DEST}" ]]; then
  echo "ERROR: /sbin/fleet-agent inside rootfs is a directory." >&2
  exit 1
fi
install -m 0755 -- "${AGENT_BIN}" "${AGENT_DEST}"

# Ensure /etc/fleet and /workspace mount points exist cleanly without following symlinks.
assert_safe_dir_component "${STAGE_DIR}/etc" "/etc"
assert_safe_dir_component "${STAGE_DIR}/etc/fleet" "/etc/fleet"
assert_safe_dir_component "${STAGE_DIR}/workspace" "/workspace"
if [[ -d "${STAGE_DIR}/etc" ]]; then
  chmod u+w -- "${STAGE_DIR}/etc"
fi
mkdir -p -- "${STAGE_DIR}/etc/fleet" "${STAGE_DIR}/workspace"

# Ensure /etc/hosts maps localhost to loopback (OCI images often ship a 0-byte /etc/hosts).
HOSTS_FILE="${STAGE_DIR}/etc/hosts"
if [[ -L "${HOSTS_FILE}" ]]; then
  echo "ERROR: refusing to follow symlink at /etc/hosts inside rootfs." >&2
  exit 1
fi
if [[ -d "${HOSTS_FILE}" ]]; then
  echo "ERROR: expected regular file at /etc/hosts inside rootfs." >&2
  exit 1
fi
if [[ -f "${HOSTS_FILE}" ]]; then
  chmod u+w -- "${HOSTS_FILE}"
fi
if ! grep -Eq '^[[:space:]]*127\.0\.0\.1[[:space:]].*\blocalhost\b' "${HOSTS_FILE}" 2>/dev/null; then
  printf '127.0.0.1 localhost\n' >> "${HOSTS_FILE}"
fi
if ! grep -Eq '^[[:space:]]*::1[[:space:]].*\blocalhost\b' "${HOSTS_FILE}" 2>/dev/null; then
  printf '::1 localhost ip6-localhost ip6-loopback\n' >> "${HOSTS_FILE}"
fi
chmod 0644 -- "${HOSTS_FILE}"

TMP_IMG="$(mktemp "${OUT_DIR}/.${OUT_NAME}.XXXXXX")"
dd if=/dev/zero of="${TMP_IMG}" bs=1048576 count=0 seek="${SIZE_MB}" status=none
"${MKE2FS_BIN}" -t ext4 -q -F -L "${LABEL}" -d "${STAGE_DIR}" "${TMP_IMG}"
chmod 0644 -- "${TMP_IMG}"
mv -f -- "${TMP_IMG}" "${OUTPUT}"
TMP_IMG=""

echo "Built Firecracker ext4 rootfs image: ${OUTPUT} (${SIZE_MB} MiB)"
ls -lh -- "${OUTPUT}"
