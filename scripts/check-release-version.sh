#!/usr/bin/env bash
set -euo pipefail

# Verifies release version consistency.
#
# 1. Every workspace member inherits the single workspace version
#    (`version.workspace = true`), so all binaries report the same version.
# 2. When a tag is given, it must be `v<version>` and match the workspace version
#    in Cargo.toml, so release archives never disagree with what the binaries report.
#
# Usage: ./scripts/check-release-version.sh [vX.Y.Z]
#   No argument: only checks member inheritance and prints the workspace version.

REPO_ROOT="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="${1:-}"

CARGO_VERSION="$(awk -F'"' '/^version = / { print $2; exit }' "${REPO_ROOT}/Cargo.toml")"
if [[ -z "${CARGO_VERSION}" ]]; then
  echo "ERROR: could not read workspace version from Cargo.toml" >&2
  exit 1
fi

shopt -s nullglob
manifests=("${REPO_ROOT}"/crates/*/Cargo.toml "${REPO_ROOT}"/bins/*/Cargo.toml)
if [[ "${#manifests[@]}" -eq 0 ]]; then
  echo "ERROR: no workspace member manifests found under crates/ or bins/" >&2
  exit 1
fi

mismatched=()
for manifest in "${manifests[@]}"; do
  if ! grep -q '^version\.workspace = true' "${manifest}"; then
    mismatched+=("${manifest#"${REPO_ROOT}"/}")
  fi
done
if [[ "${#mismatched[@]}" -gt 0 ]]; then
  echo "ERROR: these crates do not inherit the workspace version (use 'version.workspace = true'):" >&2
  printf '  %s\n' "${mismatched[@]}" >&2
  exit 1
fi

if [[ -z "${TAG}" ]]; then
  echo "OK: all workspace crates inherit version ${CARGO_VERSION}"
  exit 0
fi

if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: tag '${TAG}' must look like vX.Y.Z or vX.Y.Z-prerelease" >&2
  exit 1
fi

if [[ "${TAG#v}" != "${CARGO_VERSION}" ]]; then
  echo "ERROR: tag '${TAG}' does not match Cargo.toml workspace version '${CARGO_VERSION}'." >&2
  echo "       Bump 'version' under [workspace.package] in Cargo.toml, commit, then re-tag." >&2
  exit 1
fi

echo "OK: tag ${TAG} matches workspace version ${CARGO_VERSION}"
