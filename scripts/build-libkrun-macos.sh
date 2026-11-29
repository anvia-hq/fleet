#!/usr/bin/env bash
set -euo pipefail

# Builds `fleet-shim` with real `libkrun` support and applies the macOS Hypervisor.framework
# entitlement (`com.apple.security.hypervisor`) required on Apple Silicon.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROFILE="${1:-debug}"

cd "${REPO_ROOT}"
if [[ "${PROFILE}" == "release" ]]; then
  cargo build --release -p fleet-shim --features libkrun
  SHIM_BIN="${REPO_ROOT}/target/release/fleet-shim"
else
  cargo build -p fleet-shim --features libkrun
  SHIM_BIN="${REPO_ROOT}/target/debug/fleet-shim"
fi

if [[ "$(uname -s)" == "Darwin" ]]; then
  codesign --entitlements "${REPO_ROOT}/entitlements/hypervisor.plist" --force -s - "${SHIM_BIN}"
  codesign -d --entitlements :- "${SHIM_BIN}" >/dev/null
  echo "Signed ${SHIM_BIN} with com.apple.security.hypervisor"
fi
